using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using StackExchange.Redis;

namespace UiPath.Caching.Tests.Redis;

// The refresh of a frame-aware node. Frames are written raw. Redis counts a TTL on real time while the node judges
// on its ManualTimeProvider. Tests move that clock and cut the key's TTL to exercise expiration.
public sealed partial class EntryFrameKeyCommandIntegrationTests
{
    private static readonly TimeSpan RefreshLife = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan RefreshWindow = FrameWriteRig.Window;
    private static readonly byte[] RefreshJson = "\"v\""u8.ToArray();
    private static readonly DateTimeOffset RefreshStamp = DateTimeOffset.UnixEpoch.AddDays(1000);

    public enum RefreshValue
    {
        Plain,
        LooksLikeAFrame,
        ValidatorsOnly,
        Fresh,
        ExpiredByFrame,
        ExpiredByTtl,
        Bit0WithLastModified,
        Bit0WithETag,
        Bit0WithBoth,
        Tombstone,
        Missing,
        OtherType,
    }

    public enum RefreshTo
    {
        Later,
        Earlier,
        Never,
    }

    public enum RefreshGate
    {
        Open,
        ClosedAtTheCall,
        ClosedBetweenAttempts,
    }

    public enum RefreshChange
    {
        HoldPastTheFrameEnd,
        CutTheTtlIntoTheWindow,
        WriteTheSameBytesInTheWindow,
    }

    public enum RefreshBound
    {
        TheFrameExpiration,
        TheTtl,
    }

    public enum RefreshCall
    {
        Keep,
        Drop,
        Unwrap,
        Never,
    }

    public enum RefreshDeny
    {
        PExpire,
        Persist,
        Set,
    }

    public enum RefreshRefusal
    {
        NoEval,
        NoWrite,
    }

    public enum RefreshReplacement
    {
        Plain,
        ValidatorsOnly,
        Fresh,
        ExpiredByFrame,
        Removed,
        Tombstone,
    }

    public static TheoryData<RefreshValue, RefreshTo, bool, bool, bool, bool> RefreshWindowedRows
    {
        get
        {
            var data = new TheoryData<RefreshValue, RefreshTo, bool, bool, bool, bool>();
            RefreshValue[] frames = [RefreshValue.Fresh, RefreshValue.ExpiredByFrame, RefreshValue.ExpiredByTtl, RefreshValue.Bit0WithLastModified, RefreshValue.Bit0WithETag, RefreshValue.Bit0WithBoth];
            foreach (var frame in frames)
            {
                foreach (var to in Enum.GetValues<RefreshTo>())
                {
                    foreach (var option in new[] { true, false })
                    {
                        foreach (var closed in new[] { false, true })
                        {
                            foreach (var scripts in new[] { false, true })
                            {
                                foreach (var awaited in new[] { true, false })
                                {
                                    data.Add(frame, to, option, closed, scripts, awaited);
                                }
                            }
                        }
                    }
                }
            }

            return data;
        }
    }

    public static TheoryData<int, bool, RefreshGate, RefreshTo, bool> RefreshUnwrapRows
    {
        get
        {
            var data = new TheoryData<int, bool, RefreshGate, RefreshTo, bool>();
            foreach (var validators in new[] { 1, 2, 3 })
            {
                foreach (var windowed in new[] { false, true })
                {
                    foreach (var gate in new[] { RefreshGate.ClosedAtTheCall, RefreshGate.ClosedBetweenAttempts })
                    {
                        foreach (var to in new[] { RefreshTo.Later, RefreshTo.Never })
                        {
                            foreach (var scripts in new[] { false, true })
                            {
                                data.Add(validators, windowed, gate, to, scripts);
                            }
                        }
                    }
                }
            }

            return data;
        }
    }

    public static TheoryData<RefreshValue, RefreshGate, RefreshTo> RefreshOneWriteRows
    {
        get
        {
            var data = new TheoryData<RefreshValue, RefreshGate, RefreshTo>();
            RefreshValue[] values = [RefreshValue.Plain, RefreshValue.LooksLikeAFrame, RefreshValue.ValidatorsOnly, RefreshValue.Fresh, RefreshValue.ExpiredByFrame, RefreshValue.Tombstone, RefreshValue.Missing, RefreshValue.OtherType];
            foreach (var value in values)
            {
                foreach (var gate in new[] { RefreshGate.Open, RefreshGate.ClosedAtTheCall })
                {
                    foreach (var to in new[] { RefreshTo.Later, RefreshTo.Never })
                    {
                        data.Add(value, gate, to);
                    }
                }
            }

            return data;
        }
    }

    public static TheoryData<RefreshDeny, RefreshValue, RefreshGate, RefreshTo, bool> RefreshFailedWriteRows
    {
        get
        {
            var data = new TheoryData<RefreshDeny, RefreshValue, RefreshGate, RefreshTo, bool>();
            foreach (var deny in Enum.GetValues<RefreshDeny>())
            {
                foreach (var (value, gate) in new[] { (RefreshValue.Plain, RefreshGate.Open), (RefreshValue.ValidatorsOnly, RefreshGate.Open), (RefreshValue.ValidatorsOnly, RefreshGate.ClosedAtTheCall), (RefreshValue.ExpiredByFrame, RefreshGate.Open) })
                {
                    foreach (var to in new[] { RefreshTo.Later, RefreshTo.Never })
                    {
                        foreach (var awaited in new[] { true, false })
                        {
                            if (RefreshDenied(deny, value, gate, to) || value == RefreshValue.ExpiredByFrame)
                            {
                                data.Add(deny, value, gate, to, awaited);
                            }
                        }
                    }
                }
            }

            return data;
        }
    }

    public static TheoryData<RefreshValue, RefreshReplacement, bool, bool> RefreshRaceRows
    {
        get
        {
            var data = new TheoryData<RefreshValue, RefreshReplacement, bool, bool>();
            foreach (var caller in new[] { RefreshValue.Plain, RefreshValue.ValidatorsOnly, RefreshValue.Fresh })
            {
                foreach (var replacement in Enum.GetValues<RefreshReplacement>())
                {
                    foreach (var closed in new[] { false, true })
                    {
                        foreach (var mode in new[] { false, true })
                        {
                            data.Add(caller, replacement, closed, mode);
                        }
                    }
                }
            }

            return data;
        }
    }

    public static TheoryData<RefreshRefusal, RefreshValue, bool, bool, int> RefreshRefusedRows
    {
        get
        {
            var data = new TheoryData<RefreshRefusal, RefreshValue, bool, bool, int>();
            var variant = 0;
            foreach (var refusal in Enum.GetValues<RefreshRefusal>())
            {
                RefreshValue[] values = refusal == RefreshRefusal.NoEval
                    ? [RefreshValue.Plain, RefreshValue.ValidatorsOnly, RefreshValue.Fresh, RefreshValue.ExpiredByFrame, RefreshValue.Tombstone]
                    : [RefreshValue.Plain, RefreshValue.ValidatorsOnly];
                foreach (var value in values)
                {
                    foreach (var scripts in new[] { false, true })
                    {
                        foreach (var awaited in new[] { true, false })
                        {
                            data.Add(refusal, value, scripts, awaited, variant++ % 8);
                        }
                    }
                }
            }

            return data;
        }
    }

    public static TheoryData<RefreshChange, RefreshBound, RefreshCall, bool, bool> RefreshEndedRows
    {
        get
        {
            var data = new TheoryData<RefreshChange, RefreshBound, RefreshCall, bool, bool>();
            foreach (var change in Enum.GetValues<RefreshChange>())
            {
                foreach (var bound in Enum.GetValues<RefreshBound>())
                {
                    foreach (var call in Enum.GetValues<RefreshCall>())
                    {
                        foreach (var scripts in new[] { false, true })
                        {
                            foreach (var awaited in new[] { true, false })
                            {
                                data.Add(change, bound, call, scripts, awaited);
                            }
                        }
                    }
                }
            }

            return data;
        }
    }

    public static TheoryData<string, byte[]> RefreshVectors
    {
        get
        {
            var data = new TheoryData<string, byte[]>();
            foreach (var row in EntryFrameVectors.GrammarCases)
            {
                var (name, bytes, _) = row.Data;
                data.Add(name, bytes);
                if (bytes.Length >= EntryFrame.HeadLength && bytes[0] == EntryFrame.Header && bytes[1] == EntryFrame.Version && bytes[2] != 0 && (bytes[2] & 1) != 0)
                {
                    // The same bytes with bit 0 cleared and the expiration and window cut out: a frame without a window where the grammar still holds.
                    data.Add(name + ", no window", [.. bytes[..2], (byte)(bytes[2] & ~1), .. bytes[EntryFrame.HeadLength..]]);
                }
            }

            return data;
        }
    }

    public static TheoryData<string, byte[]> MalformedDeadlineFrames
    {
        get
        {
            var frame = EntryFrameVectors.DeadlineFrame;
            var data = new TheoryData<string, byte[]>
            {
                { "deadline with a window", [.. frame[..2], 0x17, .. frame[3..]] },
                { "deadline with precise", [.. frame[..2], 0x1E, .. frame[3..]] },
                { "unknown flag", [.. frame[..2], 0x36, .. frame[3..]] },
                { "ETag past end", frame[..^1] },
                { "nested frame", [.. frame, 0x0E] },
                { "nested tombstone", [.. frame, 0x0F] },
            };
            foreach (var length in new[] { 3, 10, 15 })
            {
                data.Add($"truncated at {length}", frame[..length]);
            }

            return data;
        }
    }

    private static CancellationToken RefreshCt => TestContext.Current.CancellationToken;

    [Theory]
    [MemberData(nameof(RefreshWindowedRows))]
    public async Task RefreshAsync_never_changes_a_windowed_frame(RefreshValue frame, RefreshTo to, bool withOption, bool gateClosed, bool scripts, bool awaited)
    {
        await using var c = await RefreshBeginAsync(scripts, awaited);
        await RefreshStoreAsync(c, frame);
        if (gateClosed)
        {
            c.Rig.WriteGate.Close();
        }

        var before = await RefreshRawAsync(c);

        var refreshed = await RefreshCallAsync(c, to, withOption ? FrameWriteRig.Windowed() : new CachePolicy());
        await RefreshSettleAsync(c);

        refreshed.Should().BeFalse();
        RefreshUnchanged(before, await RefreshRawAsync(c));
        var fresh = frame is RefreshValue.Fresh or RefreshValue.Bit0WithLastModified or RefreshValue.Bit0WithETag or RefreshValue.Bit0WithBoth;
        (await c.Node.Cache.GetAsync<string>(c.Key, null, RefreshCt)).Should().Be(fresh ? "v" : null);
        c.Rig.Manual.Advance(RefreshLife + TimeSpan.FromSeconds(1));
        (await c.Node.Cache.GetAsync<string>(c.Key, null, RefreshCt)).Should().BeNull("a fresh frame ends at its old logical expiration");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RefreshAsync_with_read_scripts_off_sends_the_same_script(bool scripts)
    {
        await using var c = await RefreshBeginAsync(scripts);
        (await RefreshCallAsync(c, RefreshTo.Later)).Should().BeTrue("the first refresh loads the script");

        var (refreshed, server, client) = await RefreshObservedAsync(c, async () => await RefreshCallAsync(c, RefreshTo.Earlier));

        refreshed.Should().BeTrue();
        client.Select(static call => call.Command).Should().Equal("EVAL");
        server.Where(static call => call.Source == "client").Select(static call => call.Command).Should().Equal(["evalsha"], "the client sends the loaded script by its hash, and the script reads the key on the server");
        RefreshWrites(server).Should().Equal("pexpire");
        AssertRefreshTtl((await RefreshRawAsync(c)).Ttl, TimeSpan.FromSeconds(5));
    }

    [Theory]
    [MemberData(nameof(RefreshUnwrapRows))]
    public async Task A_refresh_behind_a_closed_gate_unwraps_a_frame_without_a_window(int validators, bool windowed, RefreshGate gate, RefreshTo to, bool scripts)
    {
        await using var c = await RefreshBeginAsync(scripts);
        var now = c.Rig.Manual.GetUtcNow();
        var bytes = windowed ? RefreshFrame(now + TimeSpan.FromHours(1), RefreshWindow, validators) : RefreshFrame(DateTimeOffset.MaxValue, TimeSpan.Zero, validators);
        (await c.Rig.Db.StringSetAsync(c.Raw, bytes, windowed ? RefreshWindow + RefreshLife : TimeSpan.FromMinutes(5))).Should().BeTrue();
        var before = await RefreshRawAsync(c);
        RefreshGateFor(c, gate);

        var refreshed = await RefreshCallAsync(c, to);
        await RefreshSettleAsync(c);

        var after = await RefreshRawAsync(c);
        if (windowed)
        {
            refreshed.Should().BeFalse("a frame with bit 0 is never changed");
            RefreshUnchanged(before, after);
            return;
        }

        refreshed.Should().BeTrue();
        after.Bytes.Should().Equal(RefreshJson, "the inner value alone, with no 0E 01 head");
        if (to == RefreshTo.Never)
        {
            after.Ttl.Should().BeNull();
        }
        else
        {
            AssertRefreshTtl(after.Ttl, TimeSpan.FromHours(1));
        }
    }

    [Theory]
    [MemberData(nameof(RefreshOneWriteRows))]
    public async Task The_refresh_ends_in_one_write_or_none(RefreshValue value, RefreshGate gate, RefreshTo to)
    {
        await using var c = await RefreshBeginAsync();
        await RefreshStoreAsync(c, value);
        RefreshGateFor(c, gate);

        var (_, server, client) = await RefreshObservedAsync(c, async () => await RefreshCallAsync(c, to));

        var writes = RefreshWrites(server);
        writes.Length.Should().BeLessThanOrEqualTo(1);
        writes.Should().NotContain(["setrange", "pexpireat", "del", "unlink"]);
        if (writes.Length == 1)
        {
            server.Where(static call => call.Source == "lua").Select(static call => call.Command).Last().Should().Be(writes[0], "nothing runs after the write");
        }

        client.Select(static call => call.Command).Should().Equal("EVAL");
    }

    [Theory]
    [MemberData(nameof(RefreshFailedWriteRows))]
    public async Task A_refresh_script_that_fails_on_its_write_has_changed_nothing(RefreshDeny deny, RefreshValue value, RefreshGate gate, RefreshTo to, bool awaited)
    {
        string? name = null;
        await using var c = await RefreshBeginAsync(awaited: awaited, user: n =>
        {
            name = n;
            return "-" + deny.ToString().ToLowerInvariant();
        });
        await RefreshStoreAsync(c, value);
        RefreshGateFor(c, gate);
        var before = await RefreshRawAsync(c);
        var denied = RefreshDenied(deny, value, gate, to);

        var refreshed = await RefreshCallAsync(c, to);
        await RefreshSettleAsync(c);

        refreshed.Should().BeFalse();
        RefreshUnchanged(before, await RefreshRawAsync(c));
        c.Rig.Log.Take();
        (await RefreshCallAsync(c, to)).Should().BeFalse();
        var second = c.Rig.Log.Take().Select(static call => call.Command);
        if (denied)
        {
            second.Should().NotContain("EVAL", "the pause after a refused script started");
        }
        else
        {
            second.Should().Contain("EVAL");
        }

        name.Should().NotBeNull();
        (await c.Node.Cache.GetAsync<string>(c.Key, null, RefreshCt)).Should().Be(value == RefreshValue.ExpiredByFrame ? null : "v", "the old life stands, and the frame that ended at second 1 is a miss");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_refresh_of_a_frame_without_a_window_keeps_its_bytes_while_the_gate_is_open(bool scripts)
    {
        await using var c = await RefreshBeginAsync(scripts);
        await RefreshStoreAsync(c, RefreshValue.ValidatorsOnly);
        var (before, _) = await RefreshRawAsync(c);

        var (refreshed, server, client) = await RefreshObservedAsync(c, async () => await RefreshCallAsync(c, RefreshTo.Later));

        refreshed.Should().BeTrue();
        client.Select(static call => call.Command).Should().Equal("EVAL");
        RefreshWrites(server).Should().Equal("pexpire");
        var (bytes, ttl) = await RefreshRawAsync(c);
        bytes.Should().Equal(before);
        AssertRefreshTtl(ttl, TimeSpan.FromHours(1));
    }

    [Theory]
    [MemberData(nameof(RefreshRaceRows))]
    public async Task A_refresh_meets_the_value_that_is_there_when_the_script_runs(RefreshValue caller, RefreshReplacement replacement, bool closed, bool mode)
    {
        // mode: scripts on, no await, a tombstone grace; or scripts off, awaited, none.
        await using var c = await RefreshBeginAsync(scripts: mode, awaited: !mode, tombstone: mode);
        await RefreshStoreAsync(c, caller);
        if (closed)
        {
            c.Rig.WriteGate.Close();
        }

        (byte[]? Bytes, TimeSpan? Ttl) stored = default;
        c.Redis.BeforeRefreshSend = async () =>
        {
            c.Redis.BeforeRefreshSend = null;
            await RefreshStoreAsync(c, replacement switch
            {
                RefreshReplacement.Plain => RefreshValue.Plain,
                RefreshReplacement.ValidatorsOnly => RefreshValue.ValidatorsOnly,
                RefreshReplacement.Fresh => RefreshValue.Fresh,
                RefreshReplacement.ExpiredByFrame => RefreshValue.ExpiredByFrame,
                RefreshReplacement.Tombstone => RefreshValue.Tombstone,
                _ => RefreshValue.Missing,
            });
            stored = await RefreshRawAsync(c);
        };

        var (refreshed, server, client) = await RefreshObservedAsync(c, async () => await RefreshCallAsync(c, RefreshTo.Later));
        await RefreshSettleAsync(c);

        client.Select(static call => call.Command).Should().Equal("EVAL");
        RefreshWrites(server).Length.Should().BeLessThanOrEqualTo(1);
        var after = await RefreshRawAsync(c);
        switch (replacement)
        {
            case RefreshReplacement.Plain:
                after.Bytes.Should().Equal(stored.Bytes);
                AssertRefreshTtl(after.Ttl, TimeSpan.FromHours(1));
                refreshed.Should().Be(!mode);
                break;
            case RefreshReplacement.ValidatorsOnly:
                after.Bytes.Should().Equal(closed ? RefreshJson : stored.Bytes);
                AssertRefreshTtl(after.Ttl, TimeSpan.FromHours(1));
                refreshed.Should().Be(!mode);
                break;
            default:
                RefreshUnchanged(stored, after);
                refreshed.Should().BeFalse();
                break;
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task A_refresh_that_lost_the_race_to_a_windowed_frame_does_not_revive_it(bool awaited, bool scripts)
    {
        await using var c = await RefreshBeginAsync(scripts, awaited);
        await RefreshStoreAsync(c, RefreshValue.Plain);
        (byte[]? Bytes, TimeSpan? Ttl) stored = default;
        c.Redis.BeforeRefreshSend = async () =>
        {
            c.Redis.BeforeRefreshSend = null;
            // A node whose clock is one hour ahead wrote it: the frame expiration is far ahead and the key's TTL is inside the window.
            var bytes = RefreshFrame(c.Rig.Manual.GetUtcNow() + TimeSpan.FromHours(1) + RefreshLife, RefreshWindow, 0);
            (await c.Rig.Db.StringSetAsync(c.Raw, bytes, TimeSpan.FromSeconds(30))).Should().BeTrue();
            stored = await RefreshRawAsync(c);
        };

        var refreshed = await RefreshCallAsync(c, RefreshTo.Later);
        await RefreshSettleAsync(c);

        refreshed.Should().BeFalse();
        RefreshUnchanged(stored, await RefreshRawAsync(c));
        (await c.Node.Cache.GetAsync<string>(c.Key, null, RefreshCt)).Should().BeNull();
    }

    [Fact]
    public async Task With_AwaitRefresh_off_a_node_awaits_its_refresh_script_until_one_has_answered()
    {
        await using var c = await RefreshBeginAsync(awaited: false);
        await RefreshStoreAsync(c, RefreshValue.Plain);

        c.Rig.Log.Take();
        (await RefreshCallAsync(c, RefreshTo.Later)).Should().BeFalse("the call that primes the script masks its Boolean reply");
        var first = c.Rig.Log.Take();
        (await RefreshCallAsync(c, RefreshTo.Earlier)).Should().BeFalse();
        var second = c.Rig.Log.Take();
        (await RefreshCallAsync(c, RefreshTo.Later)).Should().BeFalse();
        var third = c.Rig.Log.Take();
        await RefreshSettleAsync(c);

        first.Should().ContainSingle().Which.Should().Match<(string Command, CommandFlags Flags)>(static call => call.Command == "EVAL" && (call.Flags & CommandFlags.FireAndForget) == 0);
        second.Should().ContainSingle().Which.Should().Match<(string Command, CommandFlags Flags)>(static call => call.Command == "EVAL" && (call.Flags & CommandFlags.FireAndForget) != 0);
        third.Should().ContainSingle().Which.Should().Match<(string Command, CommandFlags Flags)>(static call => call.Command == "EVAL" && (call.Flags & CommandFlags.FireAndForget) != 0);
        AssertRefreshTtl((await RefreshRawAsync(c)).Ttl, TimeSpan.FromHours(1));
    }

    [Theory]
    [InlineData(true, false, false, 16)]
    [InlineData(true, true, true, 16)]
    [InlineData(true, false, true, 1_048_576)]
    [InlineData(true, true, false, 1_048_576)]
    [InlineData(false, false, false, 16)]
    [InlineData(false, true, true, 16)]
    [InlineData(false, false, true, 1_048_576)]
    [InlineData(false, true, false, 1_048_576)]
    public async Task A_refresh_of_a_plain_value_costs_one_script_and_reads_two_bytes(bool metadata, bool tombstone, bool awaited, int size)
    {
        await using var c = await RefreshBeginAsync(awaited: awaited, tombstone: tombstone, metadata: metadata);
        var value = new byte[size];
        Array.Fill(value, (byte)'x');
        value[0] = (byte)'"';
        value[^1] = (byte)'"';
        (await c.Rig.Db.StringSetAsync(c.Raw, value, TimeSpan.FromMinutes(5))).Should().BeTrue();
        (await RefreshCallAsync(c, RefreshTo.Later)).Should().Be(awaited, "this refresh loads the script");

        var (_, server, client) = await RefreshObservedAsync(c, async () =>
        {
            var refreshed = await RefreshCallAsync(c, RefreshTo.Earlier);
            await RefreshSettleAsync(c);
            return refreshed;
        });

        var commands = client.Select(static call => call.Command).Where(static command => command != "PingAsync").ToArray();
        if (metadata)
        {
            commands.Should().Equal("EVAL");
            var names = server.Select(static call => call.Command).ToArray();
            names.Count(static name => name == "getrange").Should().Be(1);
            names.Count(static name => name == "pexpire").Should().Be(1);
            names.Should().NotContain("get");
        }
        else if (tombstone)
        {
            commands.Should().Contain("StringGetRangeAsync").And.NotContain("EVAL");
        }
        else
        {
            commands.Should().Equal("KeyExpireAsync");
        }
    }

    [Theory]
    [InlineData(true, 0, false)]
    [InlineData(true, 3, true)]
    [InlineData(false, 1, false)]
    [InlineData(false, 3, false)]
    [InlineData(false, 1, true)]
    [InlineData(false, 3, true)]
    public async Task A_refresh_of_a_large_frame_reads_its_header_and_never_the_whole_value(bool windowed, int validators, bool gateClosed)
    {
        await using var c = await RefreshBeginAsync();
        var inner = new byte[1_048_576];
        Array.Fill(inner, (byte)'x');
        inner[0] = (byte)'"';
        inner[^1] = (byte)'"';
        var stamps = EntryValidators.From((validators & 2) != 0 ? "tag" : null, (validators & 1) != 0 ? RefreshStamp : null);
        var bytes = windowed
            ? EntryFrame.Write(inner, c.Rig.Manual.GetUtcNow() + TimeSpan.FromHours(1), RefreshWindow, stamps)
            : EntryFrame.Write(inner, DateTimeOffset.MaxValue, TimeSpan.Zero, stamps);
        (await c.Rig.Db.StringSetAsync(c.Raw, bytes, TimeSpan.FromMinutes(5))).Should().BeTrue();
        (await RefreshCallAsync(c, RefreshTo.Later)).Should().Be(!windowed, "this refresh loads the script and leaves the frame as it is");

        if (gateClosed)
        {
            c.Rig.WriteGate.Close();
        }

        var (refreshed, server, _) = await RefreshObservedAsync(c, async () => await RefreshCallAsync(c, RefreshTo.Later));

        refreshed.Should().Be(!windowed);
        server.Where(static call => call.Source == "lua").Select(static call => call.Command).Should().NotContain("get", "the script reads the frame header with GETRANGE");
        var (stored, _) = await RefreshRawAsync(c);
        stored.Should().Equal(!windowed && gateClosed ? inner : bytes);
    }

    [Theory]
    [MemberData(nameof(RefreshRefusedRows))]
    public async Task A_server_that_refuses_the_refresh_script_gets_no_other_refresh_command(RefreshRefusal refusal, RefreshValue value, bool scripts, bool awaited, int variant)
    {
        var closed = (variant & 1) != 0;
        var to = (variant & 2) != 0 ? RefreshTo.Never : RefreshTo.Later;
        var tombstone = (variant & 4) != 0;
        string? name = null;
        await using var c = await RefreshBeginAsync(scripts, awaited, tombstone, n =>
        {
            name = n;
            return refusal == RefreshRefusal.NoEval ? "-@scripting" : "-@write";
        });
        await RefreshStoreAsync(c, value);
        if (closed)
        {
            c.Rig.WriteGate.Close();
        }

        var before = await RefreshRawAsync(c);
        c.Rig.Log.Take();

        (await RefreshCallAsync(c, to)).Should().BeFalse();
        var first = c.Rig.Log.Take().Select(static call => call.Command).ToArray();
        RefreshUnchanged(before, await RefreshRawAsync(c));
        first.Should().Equal("EVAL");

        // A write that the user may not make still raises inside the script, which is a refusal too.
        (await RefreshCallAsync(c, to)).Should().BeFalse();
        c.Rig.Log.Take().Should().BeEmpty("the pause sends nothing");
        c.Rig.Manual.Advance(TimeSpan.FromMinutes(4));
        (await RefreshCallAsync(c, to)).Should().BeFalse();
        c.Rig.Log.Take().Should().BeEmpty("the pause lasts five minutes");
        c.Rig.Manual.Advance(TimeSpan.FromMinutes(1) + TimeSpan.FromSeconds(1));
        (await RefreshCallAsync(c, to)).Should().BeFalse();
        c.Rig.Log.Take().Select(static call => call.Command).Should().Equal("EVAL");

        await RedisTestKeys.OnPrimariesAsync(c.Rig.Db.Multiplexer, "ACL", "SETUSER", name!, "+@all");
        c.Rig.Manual.Advance(TimeSpan.FromMinutes(5) + TimeSpan.FromSeconds(1));
        var landed = await RefreshCallAsync(c, to);
        landed.Should().Be(awaited && value is RefreshValue.Plain or RefreshValue.ValidatorsOnly, "the script lands once the user may run it");
        c.Rig.Log.Take();
        (await RefreshCallAsync(c, RefreshTo.Later)).Should().Be(landed, "the refresh after the first answer is fire-and-forget, or awaited and true for a value that takes it");
        var flags = c.Rig.Log.Take().Single().Flags;
        (flags & CommandFlags.FireAndForget).Should().Be(awaited ? CommandFlags.None : CommandFlags.FireAndForget);
    }

    [Theory]
    [MemberData(nameof(RefreshEndedRows))]
    public async Task A_refresh_never_revives_a_frame_that_ended_before_the_command(RefreshChange change, RefreshBound bound, RefreshCall call, bool scripts, bool awaited)
    {
        await using var c = await RefreshBeginAsync(scripts, awaited);
        var now = c.Rig.Manual.GetUtcNow();
        var (expiration, ttl) = bound == RefreshBound.TheFrameExpiration ? (now + RefreshLife, TimeSpan.FromSeconds(120)) : (now + TimeSpan.FromHours(1), RefreshLife + RefreshWindow);
        var original = RefreshFrame(expiration, RefreshWindow, 0);
        (await c.Rig.Db.StringSetAsync(c.Raw, original, ttl)).Should().BeTrue();
        if (call == RefreshCall.Unwrap)
        {
            c.Rig.WriteGate.Close();
        }

        (byte[]? Bytes, TimeSpan? Ttl) stored = default;
        c.Redis.BeforeRefreshSend = async () =>
        {
            c.Redis.BeforeRefreshSend = null;
            switch (change)
            {
                case RefreshChange.HoldPastTheFrameEnd:
                    c.Rig.Manual.Advance(RefreshLife + TimeSpan.FromSeconds(1));
                    break;
                case RefreshChange.CutTheTtlIntoTheWindow:
                    (await c.Rig.Db.KeyExpireAsync(c.Raw, TimeSpan.FromSeconds(30))).Should().BeTrue();
                    break;
                default:
                    (await c.Rig.Db.StringSetAsync(c.Raw, original, TimeSpan.FromSeconds(30))).Should().BeTrue();
                    break;
            }

            stored = await RefreshRawAsync(c);
        };

        var refreshed = await (call switch
        {
            RefreshCall.Keep => RefreshCallAsync(c, RefreshTo.Later, FrameWriteRig.Windowed()),
            RefreshCall.Drop => RefreshCallAsync(c, RefreshTo.Later, new CachePolicy()),
            RefreshCall.Unwrap => RefreshCallAsync(c, RefreshTo.Later),
            _ => RefreshCallAsync(c, RefreshTo.Never),
        });
        await RefreshSettleAsync(c);

        refreshed.Should().BeFalse();
        RefreshUnchanged(stored, await RefreshRawAsync(c));
        var ended = !(change == RefreshChange.HoldPastTheFrameEnd && bound == RefreshBound.TheTtl);
        if (ended)
        {
            (await c.Node.Cache.GetAsync<string>(c.Key, null, RefreshCt)).Should().BeNull();
            c.Rig.Manual.Advance(TimeSpan.FromHours(2));
            (await c.Node.Cache.GetAsync<string>(c.Key, null, RefreshCt)).Should().BeNull();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_refresh_of_a_key_of_another_type(bool scripts)
    {
        await using var c = await RefreshBeginAsync(scripts);
        await RefreshStoreAsync(c, RefreshValue.OtherType);

        (await RefreshCallAsync(c, RefreshTo.Later)).Should().BeTrue();

        AssertRefreshTtl(await c.Rig.Db.KeyTimeToLiveAsync(c.Raw), TimeSpan.FromHours(1));
        (await c.Rig.Db.KeyTypeAsync(c.Raw)).Should().Be(RedisType.Hash);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_script_flush_costs_at_most_one_refresh(bool awaited)
    {
        await using var c = await RefreshBeginAsync(awaited: awaited);
        await RefreshStoreAsync(c, RefreshValue.Plain);
        await RefreshCallAsync(c, RefreshTo.Later);
        c.Rig.Log.Take();
        foreach (var server in RedisTestKeys.Primaries(c.Rig.Db.Multiplexer))
        {
            await server.ScriptFlushAsync();
        }

        var now = c.Rig.Manual.GetUtcNow();
        (await c.Node.Cache.RefreshAsync<string>(c.Key, now + TimeSpan.FromHours(2), null, RefreshCt)).Should().Be(awaited);
        await RefreshSettleAsync(c);
        if (awaited)
        {
            AssertRefreshTtl((await RefreshRawAsync(c)).Ttl, TimeSpan.FromHours(2));
        }

        await c.Node.Cache.RefreshAsync<string>(c.Key, now + TimeSpan.FromHours(3), null, RefreshCt);
        await RefreshSettleAsync(c);

        AssertRefreshTtl((await RefreshRawAsync(c)).Ttl, TimeSpan.FromHours(3));
        c.Rig.Log.Take().Select(static call => call.Command).Where(static command => command != "PingAsync").Should().OnlyContain(static command => command == "EVAL");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_unwrap_sets_the_instant_that_todays_refresh_sets(bool scripts)
    {
        await using var c = await RefreshBeginAsync(scripts);
        await c.Rig.Db.StringSetAsync(c.Raw, RefreshFrame(DateTimeOffset.MaxValue, TimeSpan.Zero, 3), TimeSpan.FromMinutes(5));
        c.Rig.WriteGate.Close();
        c.Rig.Manual.Advance(TimeSpan.FromSeconds(10));
        var instant = c.Rig.Manual.GetUtcNow() + TimeSpan.FromSeconds(5);

        (await c.Node.Cache.RefreshAsync<string>(c.Key, instant, null, RefreshCt)).Should().BeTrue();

        var (bytes, ttl) = await RefreshRawAsync(c);
        bytes.Should().Equal(RefreshJson);
        // The node's clock runs 10 seconds ahead of the server, and the key gets the 5 seconds left on the node's clock.
        AssertRefreshTtl(ttl, TimeSpan.FromSeconds(5));
        // The plain value that the same call refreshes gets the same life left.
        await c.Rig.Db.StringSetAsync(c.Raw, RefreshJson, TimeSpan.FromMinutes(5));
        (await c.Node.Cache.RefreshAsync<string>(c.Key, instant, null, RefreshCt)).Should().BeTrue();
        AssertRefreshTtl((await RefreshRawAsync(c)).Ttl, TimeSpan.FromSeconds(5));
    }

    [Theory]
    [InlineData(RefreshCall.Keep, false)]
    [InlineData(RefreshCall.Keep, true)]
    [InlineData(RefreshCall.Drop, false)]
    [InlineData(RefreshCall.Drop, true)]
    [InlineData(RefreshCall.Never, false)]
    [InlineData(RefreshCall.Never, true)]
    public async Task A_delayed_unwrap_never_passes_the_requested_instant(RefreshCall row, bool scripts)
    {
        // Keep: 10 seconds ahead of the node. Drop: 1 second behind the server and 5 seconds ahead of the node, whose clock decides. Never: no TTL.
        await using var c = await RefreshBeginAsync(scripts);
        await c.Rig.Db.StringSetAsync(c.Raw, RefreshFrame(DateTimeOffset.MaxValue, TimeSpan.Zero, 3), TimeSpan.FromSeconds(60));
        c.Rig.WriteGate.Close();
        var server = Millisecond(await RefreshServerNowAsync(c));
        var instant = row switch
        {
            RefreshCall.Keep => Millisecond(c.Rig.Manual.GetUtcNow()) + TimeSpan.FromSeconds(10),
            RefreshCall.Drop => server - TimeSpan.FromSeconds(1),
            _ => DateTimeOffset.MaxValue,
        };
        if (row == RefreshCall.Drop)
        {
            c.Rig.Manual.StepUtc(instant - TimeSpan.FromSeconds(5) - c.Rig.Manual.GetUtcNow());
        }

        var sent = new List<RedisValue>();
        c.Rig.OnSend = (command, args) =>
        {
            if (command == "EVAL" && args?.OfType<RedisValue[]>().FirstOrDefault() is [var at, ..])
            {
                sent.Add(at);
            }
        };

        var refreshed = await c.Node.Cache.RefreshAsync<string>(c.Key, instant, null, RefreshCt);

        c.Rig.OnSend = null;
        sent.Select(static at => at.ToString()).Should().Equal(row == RefreshCall.Never ? FrameScripts.Never : instant.ToUnixTimeMilliseconds().ToString(System.Globalization.CultureInfo.InvariantCulture));
        var (stored, ttl) = await RefreshRawAsync(c);
        refreshed.Should().BeTrue();
        switch (row)
        {
            case RefreshCall.Keep:
                stored.Should().Equal(RefreshJson);
                ttl.Should().NotBeNull();
                ttl!.Value.Should().BeLessThanOrEqualTo(TimeSpan.FromSeconds(10)).And.BeGreaterThan(TimeSpan.Zero);
                break;
            case RefreshCall.Drop:
                stored.Should().Equal(RefreshJson, "the instant had passed on the server's clock, not on the node's");
                ttl.Should().NotBeNull();
                ttl!.Value.Should().BeLessThanOrEqualTo(TimeSpan.FromSeconds(5)).And.BeGreaterThan(TimeSpan.Zero);
                break;
            default:
                stored.Should().Equal(RefreshJson);
                ttl.Should().BeNull();
                break;
        }
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(true, false)]
    public async Task A_server_that_rejects_the_unwrap_option_refuses_the_unwrap(bool scripts, bool awaited)
    {
        await using var c = await RefreshBeginAsync(scripts, awaited);
        await c.Rig.Db.StringSetAsync(c.Raw, RefreshFrame(DateTimeOffset.MaxValue, TimeSpan.Zero, 3), TimeSpan.FromMinutes(5));
        c.Rig.WriteGate.Close();
        c.Redis.RefreshScript = FrameScripts.BuildRefresh("PXX");
        var before = await RefreshRawAsync(c);

        var (refreshed, server, client) = await RefreshObservedAsync(c, async () => await RefreshCallAsync(c, RefreshTo.Later));

        refreshed.Should().BeFalse();
        RefreshUnchanged(before, await RefreshRawAsync(c));
        client.Select(static call => call.Command).Should().Equal("EVAL");
        RefreshWrites(server).Should().BeEquivalentTo(["set"], "the SET that the server rejected for its option wrote nothing");
        c.Rig.Log.Take();
        (await RefreshCallAsync(c, RefreshTo.Later)).Should().BeFalse();
        var second = c.Rig.Log.Take();
        second.Select(static call => call.Command).Should().Equal(["EVAL"], "the refusal of the option does not start the pause after a refused script");
        (second[0].Flags & CommandFlags.FireAndForget).Should().Be(awaited ? CommandFlags.None : CommandFlags.FireAndForget, "the script answered 0, so it is primed and no error was raised");

        (await RefreshCallAsync(c, RefreshTo.Never)).Should().Be(awaited, "a SET with no option is known to every server");
        await RefreshSettleAsync(c);
        var (bytes, ttl) = await RefreshRawAsync(c);
        bytes.Should().Equal(RefreshJson);
        ttl.Should().BeNull();
    }

    [Fact]
    public async Task RefreshAsync_never_changes_a_tombstone()
    {
        await using var c = await RefreshBeginAsync(tombstone: true);
        await RefreshStoreAsync(c, RefreshValue.Tombstone);
        var before = await RefreshRawAsync(c);

        foreach (var to in Enum.GetValues<RefreshTo>())
        {
            (await RefreshCallAsync(c, to)).Should().BeFalse();
            RefreshUnchanged(before, await RefreshRawAsync(c));
        }
    }

    [Theory]
    [InlineData(23, 3)]
    [InlineData(23, 0)]
    [InlineData(-1, 0x0F)]
    public async Task RefreshAsync_leaves_a_value_that_only_starts_like_a_frame_byte_for_byte(int index, byte value)
    {
        await using var c = await RefreshBeginAsync();
        var bytes = index < 0 ? EntryFrameVectors.WithInner(value) : EntryFrameVectors.WithByte(index, value);
        await c.Rig.Db.StringSetAsync(c.Raw, bytes, TimeSpan.FromMinutes(5));

        (await RefreshCallAsync(c, RefreshTo.Later)).Should().BeTrue();

        var (stored, ttl) = await RefreshRawAsync(c);
        stored.Should().Equal(bytes);
        AssertRefreshTtl(ttl, TimeSpan.FromHours(1));
    }

    [Theory]
    [MemberData(nameof(RefreshVectors))]
    public async Task The_script_and_the_codec_agree_on_every_vector(string name, byte[] bytes)
    {
        await using var c = await RefreshBeginAsync();
        await c.Rig.Db.StringSetAsync(c.Raw, bytes, TimeSpan.FromMinutes(5));
        c.Rig.WriteGate.Close();
        var isFrame = EntryFrame.TryRead(bytes, out var frame);

        var refreshed = await RefreshCallAsync(c, RefreshTo.Later);

        var (stored, ttl) = await RefreshRawAsync(c);
        if (isFrame && frame.HasWindow)
        {
            refreshed.Should().BeFalse(name);
            stored.Should().Equal(bytes);
            AssertRefreshTtl(ttl, TimeSpan.FromMinutes(5));
        }
        else if (isFrame)
        {
            refreshed.Should().BeTrue(name);
            stored.Should().Equal(frame.Inner.ToArray(), name);
            AssertRefreshTtl(ttl, TimeSpan.FromHours(1));
        }
        else
        {
            refreshed.Should().BeTrue(name);
            stored.Should().Equal(bytes);
            AssertRefreshTtl(ttl, TimeSpan.FromHours(1));
        }
    }

    [Theory]
    [InlineData(RefreshTo.Later)]
    [InlineData(RefreshTo.Earlier)]
    [InlineData(RefreshTo.Never)]
    public async Task Refreshing_a_deadline_frame_moves_its_embedded_deadline(RefreshTo to)
    {
        await using var c = await RefreshBeginAsync(clientClock: true);
        var (seeded, _) = await RefreshRawAsync(c);
        EntryFrame.TryRead(seeded!, out var before).Should().BeTrue();
        before.HasDeadline.Should().BeTrue();

        var (refreshed, server, _) = await RefreshObservedAsync(c, async () => await RefreshCallAsync(c, to));

        refreshed.Should().BeTrue();
        RefreshWrites(server).Should().Equal("setrange", to == RefreshTo.Never ? "persist" : "pexpire");
        var (bytes, ttl) = await RefreshRawAsync(c);
        EntryFrame.TryRead(bytes!, out var after).Should().BeTrue();
        after.HasDeadline.Should().BeTrue();
        after.Inner.ToArray().Should().Equal(before.Inner.ToArray());
        after.Expiration.Should().Be(RefreshDeadline(c, to));
        AssertDeadlineTtl(ttl, to);
    }

    [Fact]
    public async Task Refreshing_a_deadline_frame_to_a_far_date_writes_every_byte_of_it()
    {
        await using var c = await RefreshBeginAsync(clientClock: true);
        // Year 2200: six of the eight bytes are set, four of them at 128 or above.
        var deadline = new DateTimeOffset(2200, 7, 19, 13, 37, 42, 123, TimeSpan.Zero);
        var expected = new byte[sizeof(long)];
        BinaryPrimitives.WriteInt64LittleEndian(expected, deadline.ToUnixTimeMilliseconds());

        (await c.Node.Cache.RefreshAsync<string>(c.Key, deadline, null, RefreshCt)).Should().BeTrue();

        var (bytes, ttl) = await RefreshRawAsync(c);
        bytes![3..11].Should().Equal(expected);
        EntryFrame.TryRead(bytes, out var frame).Should().BeTrue();
        frame.Expiration.Should().Be(deadline);
        ttl.Should().BeGreaterThan(TimeSpan.FromDays(365 * 100));
    }

    [Fact]
    public async Task A_refresh_that_races_a_write_leaves_the_new_value_alone()
    {
        await using var c = await RefreshBeginAsync(clientClock: true);
        var written = EntryFrame.WriteDeadline(RefreshJson, c.Rig.Manual.GetUtcNow() + TimeSpan.FromMinutes(5), EntryValidators.From("tag", RefreshStamp), EntryFrame.MeasureETag("tag", out _));
        c.Redis.BeforeRefreshSend = async () =>
        {
            c.Redis.BeforeRefreshSend = null;
            (await c.Rig.Db.StringSetAsync(c.Raw, written, TimeSpan.FromMinutes(5))).Should().BeTrue();
        };

        (await RefreshCallAsync(c, RefreshTo.Later)).Should().BeTrue();

        var (bytes, ttl) = await RefreshRawAsync(c);
        EntryFrame.TryRead(bytes!, out var frame).Should().BeTrue();
        frame.HasDeadline.Should().BeTrue();
        frame.Inner.ToArray().Should().Equal(RefreshJson);
        frame.ETag.Should().Be("tag");
        frame.LastModified.Should().Be(RefreshStamp);
        bytes![EntryFrame.DeadlineHeadLength..].Should().Equal(written[EntryFrame.DeadlineHeadLength..], "only the deadline of the new value changes");
        frame.Expiration.Should().Be(RefreshDeadline(c, RefreshTo.Later));
        AssertRefreshTtl(ttl, TimeSpan.FromHours(1));
    }

    [Fact]
    public async Task Refreshing_a_plain_value_on_a_client_clock_cache_changes_only_the_ttl()
    {
        await using var c = await RefreshBeginAsync(clientClock: true);
        await RefreshStoreAsync(c, RefreshValue.Plain);

        var (refreshed, server, _) = await RefreshObservedAsync(c, async () => await RefreshCallAsync(c, RefreshTo.Later));

        refreshed.Should().BeTrue();
        RefreshWrites(server).Should().Equal("pexpire");
        var (bytes, ttl) = await RefreshRawAsync(c);
        bytes.Should().Equal(RefreshJson);
        AssertRefreshTtl(ttl, TimeSpan.FromHours(1));
    }

    [Theory]
    [MemberData(nameof(MalformedDeadlineFrames))]
    public async Task Refreshing_a_malformed_deadline_frame_changes_only_the_ttl(string name, byte[] bytes)
    {
        EntryFrame.TryRead(bytes, out _).Should().BeFalse(name);
        await using var c = await RefreshBeginAsync(clientClock: true);
        await c.Rig.Db.StringSetAsync(c.Raw, bytes, TimeSpan.FromMinutes(5));

        (await RefreshCallAsync(c, RefreshTo.Later)).Should().BeTrue(name);

        var (stored, ttl) = await RefreshRawAsync(c);
        stored.Should().Equal(bytes, name);
        AssertRefreshTtl(ttl, TimeSpan.FromHours(1));
    }

    [Theory]
    [InlineData(RefreshTo.Later)]
    [InlineData(RefreshTo.Never)]
    public async Task A_refresh_without_the_SETRANGE_grant_still_moves_the_ttl_and_keeps_the_old_deadline(RefreshTo to)
    {
        string? name = null;
        await using var c = await RefreshBeginAsync(clientClock: true, user: n =>
        {
            name = n;
            return "-setrange";
        });
        var (seeded, _) = await RefreshRawAsync(c);
        EntryFrame.TryRead(seeded!, out var before).Should().BeTrue();
        before.HasDeadline.Should().BeTrue();
        c.Rig.Log.Take();

        (await RefreshCallAsync(c, to)).Should().BeTrue();

        c.Rig.Log.Take().Select(static call => call.Command).Should().Equal("EVAL");
        var (bytes, ttl) = await RefreshRawAsync(c);
        bytes.Should().Equal(seeded, "the refused SETRANGE leaves the old deadline");
        AssertDeadlineTtl(ttl, to);
        (await c.Node.Cache.GetAsync<string>(c.Key, null, RefreshCt)).Should().Be("seed");

        // A refused SETRANGE is not a refused script, so the next refresh still runs.
        await RefreshStoreAsync(c, RefreshValue.Plain);
        c.Rig.Log.Take();
        (await RefreshCallAsync(c, RefreshTo.Later)).Should().BeTrue();
        c.Rig.Log.Take().Select(static call => call.Command).Should().Equal("EVAL");
        var (plain, plainTtl) = await RefreshRawAsync(c);
        plain.Should().Equal(RefreshJson);
        AssertRefreshTtl(plainTtl, TimeSpan.FromHours(1));
        name.Should().NotBeNull();
    }

    [Theory]
    [InlineData(16, RefreshTo.Later)]
    [InlineData(18, RefreshTo.Later)]
    [InlineData(20, RefreshTo.Later)]
    [InlineData(22, RefreshTo.Later)]
    [InlineData(16, RefreshTo.Never)]
    [InlineData(18, RefreshTo.Never)]
    [InlineData(20, RefreshTo.Never)]
    [InlineData(22, RefreshTo.Never)]
    public async Task An_open_gate_refresh_rewrites_only_the_deadline_for_every_deadline_flag(int flags, RefreshTo to)
    {
        await using var c = await RefreshBeginAsync(clientClock: true);
        var etag = (flags & 4) != 0 ? "tag" : null;
        var written = EntryFrame.WriteDeadline(RefreshJson, c.Rig.Manual.GetUtcNow() + TimeSpan.FromMinutes(5), EntryValidators.From(etag, (flags & 2) != 0 ? RefreshStamp : null), etag is null ? 0 : EntryFrame.MeasureETag(etag, out _));
        written[2].Should().Be((byte)flags);
        (await c.Rig.Db.StringSetAsync(c.Raw, written, TimeSpan.FromMinutes(5))).Should().BeTrue();

        (await RefreshCallAsync(c, to)).Should().BeTrue();

        var (bytes, ttl) = await RefreshRawAsync(c);
        var deadline = RefreshDeadline(c, to);
        var expected = new byte[sizeof(long)];
        BinaryPrimitives.WriteInt64LittleEndian(expected, deadline == DateTimeOffset.MaxValue ? long.MaxValue : deadline.ToUnixTimeMilliseconds());
        bytes!.Length.Should().Be(written.Length);
        bytes[3..EntryFrame.DeadlineHeadLength].Should().Equal(expected);
        bytes[..3].Should().Equal(written[..3]);
        bytes[EntryFrame.DeadlineHeadLength..].Should().Equal(written[EntryFrame.DeadlineHeadLength..]);
        EntryFrame.TryRead(bytes, out var frame).Should().BeTrue();
        frame.Expiration.Should().Be(deadline);
        AssertDeadlineTtl(ttl, to);
    }

    /// <summary>The deadline a refresh to <paramref name="to"/> asks for, at the millisecond that a frame holds.</summary>
    private static DateTimeOffset RefreshDeadline(RefreshCase c, RefreshTo to)
    {
        var now = c.Rig.Manual.GetUtcNow();
        return to switch
        {
            RefreshTo.Later => DateTimeOffset.FromUnixTimeMilliseconds((now + TimeSpan.FromHours(1)).ToUnixTimeMilliseconds()),
            RefreshTo.Earlier => DateTimeOffset.FromUnixTimeMilliseconds((now + TimeSpan.FromSeconds(5)).ToUnixTimeMilliseconds()),
            _ => DateTimeOffset.MaxValue,
        };
    }

    private static void AssertDeadlineTtl(TimeSpan? ttl, RefreshTo to)
    {
        if (to == RefreshTo.Never)
        {
            ttl.Should().BeNull();
            return;
        }

        AssertRefreshTtl(ttl, to == RefreshTo.Later ? TimeSpan.FromHours(1) : TimeSpan.FromSeconds(5));
    }

    /// <summary>The server's clock, which counts the TTL; the node's clock is the fake one.</summary>
    private static async Task<DateTimeOffset> RefreshServerNowAsync(RefreshCase c)
    {
        var time = (RedisResult[])(await c.Rig.Db.ExecuteAsync("TIME"))!;
        return DateTimeOffset.FromUnixTimeMilliseconds(((long)time[0] * 1000) + ((long)time[1] / 1000));
    }

    private static byte[] RefreshFrame(DateTimeOffset expiration, TimeSpan window, int validators) =>
        EntryFrame.Write(RefreshJson, expiration, window, EntryValidators.From((validators & 2) != 0 ? "tag" : null, (validators & 1) != 0 ? RefreshStamp : null));

    private static void AssertRefreshTtl(TimeSpan? ttl, TimeSpan expected)
    {
        ttl.Should().NotBeNull();
        ttl!.Value.Should().BeLessThanOrEqualTo(expected + TimeSpan.FromSeconds(1)).And.BeGreaterThan(TimeSpan.Zero);
    }

    private static void RefreshUnchanged((byte[]? Bytes, TimeSpan? Ttl) before, (byte[]? Bytes, TimeSpan? Ttl) after)
    {
        after.Bytes.Should().Equal(before.Bytes);
        if (before.Ttl is null)
        {
            after.Ttl.Should().BeNull();
            return;
        }

        after.Ttl.Should().NotBeNull();
        after.Ttl!.Value.Should().BeLessThanOrEqualTo(before.Ttl.Value + TimeSpan.FromMilliseconds(50)).And.BeGreaterThan(TimeSpan.Zero);
    }

    /// <summary>Whether the write that the script ends in is the one command that the user may not run.</summary>
    private static bool RefreshDenied(RefreshDeny deny, RefreshValue value, RefreshGate gate, RefreshTo to) =>
        value switch
        {
            RefreshValue.ExpiredByFrame => false,
            _ when gate == RefreshGate.Open || value == RefreshValue.Plain => deny == (to == RefreshTo.Never ? RefreshDeny.Persist : RefreshDeny.PExpire),
            _ => deny == RefreshDeny.Set,
        };

    private static string[] RefreshWrites(IEnumerable<(string Source, string Command)> server) =>
        [.. server.Where(static call => call.Source == "lua").Select(static call => call.Command).Where(static command => command is "pexpireat" or "persist" or "set" or "setrange" or "pexpire" or "del" or "unlink" or "expire" or "expireat")];

    /// <summary>A command on the connection of the node comes after a fire-and-forget refresh of it, so its reply says that the refresh has run.</summary>
    private static Task<TimeSpan> RefreshSettleAsync(RefreshCase c) => c.Node.Connector.Database.PingAsync(CommandFlags.DemandMaster);

    private static void RefreshGateFor(RefreshCase c, RefreshGate gate)
    {
        switch (gate)
        {
            case RefreshGate.ClosedAtTheCall:
                c.Rig.WriteGate.Close();
                break;
            case RefreshGate.ClosedBetweenAttempts:
                c.Rig.Pipelines.FailFirst = () =>
                {
                    c.Rig.WriteGate.Close();
                    return Task.CompletedTask;
                };
                break;
        }
    }

    private static async Task<(byte[]? Bytes, TimeSpan? Ttl)> RefreshRawAsync(RefreshCase c) => await c.Rig.ReadRawAsync(c.Id);

    private static async Task RefreshStoreAsync(RefreshCase c, RefreshValue kind)
    {
        var now = c.Rig.Manual.GetUtcNow();
        var db = c.Rig.Db;
        switch (kind)
        {
            case RefreshValue.Missing:
                await db.KeyDeleteAsync(c.Raw);
                return;
            case RefreshValue.OtherType:
                await db.KeyDeleteAsync(c.Raw);
                await db.HashSetAsync(c.Raw, "f", "v");
                await db.KeyExpireAsync(c.Raw, TimeSpan.FromMinutes(5));
                return;
        }

        var (bytes, ttl) = kind switch
        {
            RefreshValue.Plain => (RefreshJson, TimeSpan.FromMinutes(5)),
            RefreshValue.LooksLikeAFrame => (EntryFrameVectors.WithByte(23, 3), TimeSpan.FromMinutes(5)),
            RefreshValue.ValidatorsOnly => (RefreshFrame(DateTimeOffset.MaxValue, TimeSpan.Zero, 3), TimeSpan.FromMinutes(5)),
            RefreshValue.Fresh => (RefreshFrame(now + RefreshLife, RefreshWindow, 0), RefreshLife + RefreshWindow),
            RefreshValue.ExpiredByFrame => (RefreshFrame(now - TimeSpan.FromSeconds(5), RefreshWindow, 0), TimeSpan.FromSeconds(120)),
            RefreshValue.ExpiredByTtl => (RefreshFrame(now + TimeSpan.FromHours(1), RefreshWindow, 0), TimeSpan.FromSeconds(30)),
            RefreshValue.Bit0WithLastModified => (RefreshFrame(now + RefreshLife, RefreshWindow, 1), RefreshLife + RefreshWindow),
            RefreshValue.Bit0WithETag => (RefreshFrame(now + RefreshLife, RefreshWindow, 2), RefreshLife + RefreshWindow),
            RefreshValue.Bit0WithBoth => (RefreshFrame(now + RefreshLife, RefreshWindow, 3), RefreshLife + RefreshWindow),
            RefreshValue.Tombstone => (TombstoneValue.Create(60_000), TimeSpan.FromSeconds(60)),
            _ => throw new ArgumentOutOfRangeException(nameof(kind)),
        };
        (await db.StringSetAsync(c.Raw, bytes, ttl)).Should().BeTrue();
    }

    private static ValueTask<bool> RefreshCallAsync(RefreshCase c, RefreshTo to, CachePolicy? policy = null)
    {
        var now = c.Rig.Manual.GetUtcNow();
        return to switch
        {
            RefreshTo.Later => c.Node.Cache.RefreshAsync<string>(c.Key, now + TimeSpan.FromHours(1), policy, RefreshCt),
            RefreshTo.Earlier => c.Node.Cache.RefreshAsync<string>(c.Key, now + TimeSpan.FromSeconds(5), policy, RefreshCt),
            _ => c.Node.Cache.RefreshAsync<string>(c.Key, DateTimeOffset.MaxValue, policy, RefreshCt),
        };
    }


    private async Task<RefreshCase> RefreshBeginAsync(bool scripts = false, bool awaited = true, bool tombstone = false, Func<string, string>? user = null, bool metadata = true, bool clientClock = false)
    {
        var rig = new FrameWriteRig(fixture);
        try
        {
            void Configure(RedisCacheOptions o)
            {
                o.ReadScriptsEnabled = scripts;
                o.AwaitRefresh = awaited;
                o.RemoveTombstone = tombstone ? TimeSpan.FromMinutes(1) : null;
                o.FrameClock = clientClock ? FrameClock.Client : FrameClock.Server;
            }

            // A user that may not write cannot seed the key, so a node of the default user does.
            var seeder = user is null ? null : await rig.NodeAsync(Configure, metadata: metadata);
            var node = await rig.NodeAsync(Configure, metadata: metadata, user: user);
            var id = Guid.NewGuid().ToString("N");
            CacheKey key = $"r:{id}";
            (await (seeder ?? node).Cache.SetAsync(key, "seed", TimeSpan.FromMinutes(5), RefreshCt)).Should().BeTrue();
            return new RefreshCase(rig, node, id, key, rig.Raw(id));
        }
        catch
        {
            await rig.DisposeAsync();
            throw;
        }
    }

    /// <summary>Runs <paramref name="act"/> with the server's MONITOR open and answers the commands the server ran on the key, the ones inside a script included.</summary>
    private async Task<(T Result, List<(string Source, string Command)> Server, List<(string Command, CommandFlags Flags)> Client)> RefreshObservedAsync<T>(RefreshCase c, Func<Task<T>> act)
    {
        Assert.SkipWhen(fixture.IsCluster, "MONITOR sees one node.");
        await using var monitor = await RefreshMonitor.StartAsync(fixture.ConnectionString);
        c.Rig.Log.Take();
        var result = await act();
        var client = c.Rig.Log.Take();
        var server = await monitor.SettleAsync(c.Node.Connector.Database, c.Id);
        return (result, server, client);
    }

    private sealed class RefreshCase(FrameWriteRig rig, FrameWriteRig.Node node, string id, CacheKey key, RedisKey raw) : IAsyncDisposable
    {
        public FrameWriteRig Rig => rig;

        public FrameWriteRig.Node Node => node;

        public string Id => id;

        public CacheKey Key => key;

        public RedisKey Raw => raw;

        public RedisCache Redis => node.Redis;

        public ValueTask DisposeAsync() => rig.DisposeAsync();
    }

    /// <summary>A MONITOR connection of its own: the server shows each command with the name of its client, which is lua for the ones a script runs.</summary>
    private sealed class RefreshMonitor : IAsyncDisposable
    {
        private readonly TcpClient _tcp = new();
        private readonly List<string> _lines = [];
        private readonly TaskCompletionSource _ready = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _seen = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private Task _reading = Task.CompletedTask;
        private volatile string? _marker;

        public static async Task<RefreshMonitor> StartAsync(string connectionString)
        {
            var options = ConfigurationOptions.Parse(connectionString);
            var (host, port) = options.EndPoints[0] switch
            {
                DnsEndPoint dns => (dns.Host, dns.Port),
                IPEndPoint ip => (ip.Address.ToString(), ip.Port),
                var other => throw new NotSupportedException(other.ToString()),
            };
            var monitor = new RefreshMonitor();
            await monitor._tcp.ConnectAsync(host, port, RefreshCt);
            var stream = monitor._tcp.GetStream();
            var expected = 1;
            var greeting = string.Empty;
            if (!string.IsNullOrEmpty(options.Password))
            {
                greeting = options.User is { Length: > 0 } user ? $"AUTH {user} {options.Password}\r\n" : $"AUTH {options.Password}\r\n";
                expected++;
            }

            await stream.WriteAsync(System.Text.Encoding.ASCII.GetBytes(greeting + "MONITOR\r\n"), RefreshCt);
            monitor._reading = Task.Run(() => monitor.ReadAsync(new StreamReader(stream), expected));
            await monitor._ready.Task.WaitAsync(TimeSpan.FromSeconds(30), RefreshCt);
            return monitor;
        }

        /// <summary>Sends a command of <paramref name="db"/> that names nothing of the key and waits until the server shows it, then answers what it showed for <paramref name="key"/>.</summary>
        public async Task<List<(string Source, string Command)>> SettleAsync(IDatabase db, string key)
        {
            var marker = "settled-" + Guid.NewGuid().ToString("N");
            _marker = marker;
            await db.StringSetAsync(marker, "1", TimeSpan.FromSeconds(30), flags: CommandFlags.DemandMaster);
            await _seen.Task.WaitAsync(TimeSpan.FromSeconds(30), RefreshCt);
            lock (_lines)
            {
                return [.. _lines.Where(line => line.Contains(key, StringComparison.Ordinal) && !line.Contains(marker, StringComparison.Ordinal)).Select(Parse)];
            }
        }

        public async ValueTask DisposeAsync()
        {
            _tcp.Dispose();
            try
            {
                await _reading;
            }
            catch (Exception ex) when (ex is IOException or ObjectDisposedException or SocketException)
            {
                // Expected: the connection is closed under the reader.
            }
        }

        private static (string Source, string Command) Parse(string line)
        {
            var open = line.IndexOf('[', StringComparison.Ordinal);
            var close = line.IndexOf(']', StringComparison.Ordinal);
            var source = line[(open + 1)..close].Contains("lua", StringComparison.Ordinal) ? "lua" : "client";
            var first = line.IndexOf('"', close);
            var end = line.IndexOf('"', first + 1);
            return (source, line[(first + 1)..end].ToLowerInvariant());
        }

        private async Task ReadAsync(StreamReader reader, int expected)
        {
            try
            {
                while (await reader.ReadLineAsync() is { } line)
                {
                    if (expected > 0)
                    {
                        if (--expected == 0)
                        {
                            _ready.TrySetResult();
                        }

                        continue;
                    }

                    lock (_lines)
                    {
                        _lines.Add(line);
                    }

                    if (_marker is { } marker && line.Contains(marker, StringComparison.Ordinal))
                    {
                        _seen.TrySetResult();
                    }
                }
            }
            catch (Exception ex) when (ex is IOException or ObjectDisposedException or SocketException)
            {
                _ready.TrySetException(ex);
                _seen.TrySetException(ex);
            }
        }
    }
}
