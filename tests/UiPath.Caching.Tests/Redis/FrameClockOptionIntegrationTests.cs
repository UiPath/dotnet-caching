using StackExchange.Redis;
using static UiPath.Caching.Tests.Redis.EntryFrameReadIntegrationTests;

namespace UiPath.Caching.Tests.Redis;

// The FrameClock option: Server keeps the anchored read (a read script or a GET and PTTL transaction), Client reads with one GET and
// judges a frame by its own expiration on this node's clock. Frames are written raw and only the fake clock moves, so the key's TTL
// on the server stays long in every test; a test that needs the key to be near its end cuts the TTL by hand.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class FrameClockOptionIntegrationTests(RedisContainerFixture fixture)
{
    private const string Stored = "A";
    private const string Generated = "generated";
    private static readonly CachePolicy Windowed = FrameWriteRig.Windowed();
    private static readonly Scripts[] ScriptModes = [Scripts.Off, Scripts.On];
    private static readonly bool[] PolicyChoices = [true, false];
    private static readonly TimeSpan KeyTtl = FrameHarness.Window + FrameHarness.Long;
    private static readonly TimeSpan ReplicaGuard = TimeSpan.FromSeconds(2);
    private static readonly TimeSpan FencedGrace = TimeSpan.FromSeconds(30);

    public enum Probe
    {
        Get,
        GetOrAdd,
        GetOrAddWithExpiration,
        FencedGetOrAdd,
    }

    public enum Held
    {
        Missing,
        PlainValue,
        FrameWithoutWindow,
        Tombstone,
        NeverEndingWindowedFrame,
    }

    public static TheoryData<Scripts, Probe, bool> ServerReads => [.. from s in ScriptModes from p in Enum.GetValues<Probe>() from w in PolicyChoices select (s, p, w)];

    public static TheoryData<Scripts, Probe, bool> ClientReads => ServerReads;

    public static TheoryData<Scripts, Probe> ReplicaReads => [.. from s in ScriptModes from p in Enum.GetValues<Probe>() select (s, p)];

    public static TheoryData<Scripts, Probe, Held> HeldValues => [.. from s in ScriptModes from p in Enum.GetValues<Probe>() from k in Enum.GetValues<Held>() select (s, p, k)];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public void The_default_is_the_server_clock() => new RedisCacheOptions().FrameClock.Should().Be(FrameClock.Server);

    [Theory]
    [MemberData(nameof(ClientReads))]
    public async Task Client_reads_a_framed_value_with_one_GET(Scripts scripts, Probe probe, bool windowedPolicy)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts, o => Configure(o, FrameClock.Client, probe));
        var (key, raw) = await h.KeyAsync();
        await h.StoreFrameAsync(raw, Stored, FrameHarness.Life, KeyTtl);
        h.ClearLog();

        var got = await ReadAsync(h, probe, key, windowedPolicy);
        var sent = h.Log.Take();

        got.Should().Be(Stored);
        sent.Select(c => c.Command).Should().Equal("GET");
        sent.Should().OnlyContain(c => c.Flags.HasFlag(CommandFlags.DemandMaster), "a Client read is the primary's alone");
    }

    [Theory]
    [MemberData(nameof(ClientReads))]
    public async Task Client_reads_a_frame_past_its_own_expiration_on_the_client_clock_as_a_miss(Scripts scripts, Probe probe, bool windowedPolicy)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts, o => Configure(o, FrameClock.Client, probe));
        var (key, raw) = await h.KeyAsync();
        await h.StoreFrameAsync(raw, Stored, FrameHarness.Life, KeyTtl);
        (await ReadAsync(h, probe, key, windowedPolicy)).Should().Be(Stored);

        h.Time.Advance(FrameHarness.Passed);
        h.ClearLog();
        var got = await ReadAsync(h, probe, key, windowedPolicy);

        got.Should().Be(Missed(probe));
        h.TakeLog().Should().Equal(ReadLog(probe, true, scripts, windowedPolicy));
    }

    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task Client_does_not_see_the_TTL_the_key_was_cut_to(Scripts scripts)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts, o => Configure(o, FrameClock.Client));
        var (key, raw) = await h.KeyAsync();
        await h.StoreFrameAsync(raw, Stored, FrameHarness.Life, KeyTtl);
        await h.LeaveServerAsync(raw, FrameHarness.Left);
        h.ClearLog();

        var got = await h.Redis.GetAsync<string>(key, Windowed, Ct);

        got.Should().Be(Stored, "inside the window the server would end the frame, but the client judges by the frame alone");
        h.TakeLog().Should().Equal("GET");
    }

    [Theory]
    [MemberData(nameof(HeldValues))]
    public async Task Client_answers_each_kind_of_stored_value_with_one_GET(Scripts scripts, Probe probe, Held held)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts, o => Configure(o, FrameClock.Client, probe));
        var (key, raw) = await h.KeyAsync();
        await StoreHeldAsync(h, raw, held);
        h.ClearLog();

        var got = await ReadAsync(h, probe, key, true);

        got.Should().Be(Expected(probe, held));
        h.TakeLog().Should().Equal(ReadLog(probe, held is Held.Tombstone or Held.NeverEndingWindowedFrame, scripts, windowedPolicy: true));
    }

    [Fact]
    public async Task Client_serves_a_finite_frame_on_a_key_without_a_TTL_until_the_frame_ends()
    {
        await using var h = await FrameHarness.StartAsync(fixture, Scripts.Off, o => Configure(o, FrameClock.Client));
        var (key, raw) = await h.KeyAsync();
        await h.StoreFrameAsync(raw, Stored, FrameHarness.Life, KeyTtl);
        (await h.Db.KeyPersistAsync(raw)).Should().BeTrue();

        var before = await h.Redis.GetAsync<string>(key, Windowed, Ct);
        h.Time.Advance(FrameHarness.Passed);
        var after = await h.Redis.GetAsync<string>(key, Windowed, Ct);

        before.Should().Be(Stored, "the server would miss a windowed frame on a key without a TTL, the client judges by the frame alone");
        after.Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(ReplicaReads))]
    public async Task Client_with_replica_reads_asks_the_primary_for_the_TTL_of_a_windowed_frame(Scripts scripts, Probe probe)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts, o =>
        {
            Configure(o, FrameClock.Client, probe);
            o.ReadFrom = RedisReadFrom.Replica;
        });
        var (key, raw) = await h.KeyAsync();
        await h.StoreFrameAsync(raw, Stored, FrameHarness.Life, KeyTtl);
        await h.LeaveServerAsync(raw, FrameHarness.Left);
        h.Time.Advance(ReplicaGuard);
        h.ClearLog();

        var got = await ReadAsync(h, probe, key, true);

        got.Should().Be(Missed(probe), "a read that may go to a replica is judged by the primary's TTL, as the server clock does");
        AnchoredLog(h.TakeLog(), scripts, true);
    }

    [Theory]
    [MemberData(nameof(ServerReads))]
    public async Task Server_keeps_the_anchored_read_and_its_results(Scripts scripts, Probe probe, bool windowedPolicy)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts, o => Configure(o, FrameClock.Server, probe));
        var (key, raw) = await h.KeyAsync();
        await h.StoreFrameAsync(raw, Stored, FrameHarness.Life, KeyTtl);
        h.ClearLog();

        var hit = await ReadAsync(h, probe, key, windowedPolicy);
        var hitLog = h.TakeLog();
        h.Time.Advance(FrameHarness.Passed);
        h.ClearLog();
        var miss = await ReadAsync(h, probe, key, windowedPolicy);
        var missLog = h.TakeLog();

        hit.Should().Be(Stored);
        miss.Should().Be(Missed(probe));
        AnchoredLog(hitLog, scripts, windowedPolicy);
        AnchoredLog([.. missLog.Take(hitLog.Count)], scripts, windowedPolicy);
    }

    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task Server_ends_a_frame_when_its_key_is_cut_inside_the_window(Scripts scripts)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts, o => Configure(o, FrameClock.Server));
        var (key, raw) = await h.KeyAsync();
        await h.StoreFrameAsync(raw, Stored, FrameHarness.Life, KeyTtl);
        await h.LeaveServerAsync(raw, FrameHarness.Left);

        var got = await h.Redis.GetAsync<string>(key, Windowed, Ct);

        got.Should().BeNull();
    }

    [Fact]
    public async Task An_entry_read_of_a_deadline_frame_is_one_GET_and_reports_the_frame_deadline()
    {
        await using var h = await FrameHarness.StartAsync(fixture, Scripts.Off, o => Configure(o, FrameClock.Client));
        var (key, raw) = await h.KeyAsync();
        var deadline = h.Time.GetUtcNow() + FrameHarness.Life;
        await StoreDeadlineAsync(h, raw, deadline, KeyTtl);
        h.ClearLog();

        var entry = await h.Redis.GetCacheEntryAsync<string>(key, null, Ct);
        var sent = h.Log.Take();

        entry.Found.Should().BeTrue();
        entry.Value.Should().Be(Stored);
        entry.Expiration.Should().Be(ToMilliseconds(deadline), "the frame's deadline, not the key's longer TTL");
        sent.Select(c => c.Command).Should().Equal("GET");
        sent.Should().OnlyContain(c => c.Flags.HasFlag(CommandFlags.DemandMaster));
    }

    [Fact]
    public async Task An_entry_read_of_a_missing_key_is_one_GET()
    {
        await using var h = await FrameHarness.StartAsync(fixture, Scripts.Off, o => Configure(o, FrameClock.Client));
        var (key, raw) = await h.KeyAsync();
        (await h.Db.KeyDeleteAsync(raw)).Should().BeTrue();
        h.ClearLog();

        var entry = await h.Redis.GetCacheEntryAsync<string>(key, null, Ct);

        entry.Found.Should().BeFalse();
        entry.Should().NotBeAssignableTo<IUnconfirmedMiss>("the server answered");
        h.TakeLog().Should().Equal("GET");
    }

    [Theory]
    [InlineData(Held.PlainValue)]
    [InlineData(Held.FrameWithoutWindow)]
    public async Task An_entry_read_of_an_unframed_value_adds_one_PTTL_and_reports_the_key_deadline(Held held)
    {
        await using var h = await FrameHarness.StartAsync(fixture, Scripts.Off, o => Configure(o, FrameClock.Client));
        var (key, raw) = await h.KeyAsync();
        await StoreHeldAsync(h, raw, held);
        h.ClearLog();

        var entry = await h.Redis.GetCacheEntryAsync<string>(key, null, Ct);
        var sent = h.Log.Take();

        entry.Found.Should().BeTrue();
        entry.Value.Should().Be(Stored);
        entry.Expiration.Should().BeCloseTo(h.Time.GetUtcNow() + KeyTtl, TimeSpan.FromSeconds(5));
        sent.Select(c => c.Command).Should().Equal("GET", "PTTL");
        sent.Should().OnlyContain(c => c.Flags.HasFlag(CommandFlags.DemandMaster));
    }

    [Fact]
    public async Task An_entry_read_of_a_never_expiring_deadline_frame_reports_no_expiration()
    {
        await using var h = await FrameHarness.StartAsync(fixture, Scripts.Off, o => Configure(o, FrameClock.Client));
        var (key, raw) = await h.KeyAsync();
        await StoreDeadlineAsync(h, raw, DateTimeOffset.MaxValue, null);
        h.ClearLog();

        var entry = await h.Redis.GetCacheEntryAsync<string>(key, null, Ct);

        entry.Found.Should().BeTrue();
        entry.Value.Should().Be(Stored);
        entry.Expiration.Should().Be(DateTimeOffset.MaxValue);
        h.TakeLog().Should().Equal("GET");
    }

    [Fact]
    public async Task A_deadline_frame_past_its_expiration_on_this_clock_is_judged_by_the_key_TTL()
    {
        await using var h = await FrameHarness.StartAsync(fixture, Scripts.Off, o => Configure(o, FrameClock.Client));
        var (key, raw) = await h.KeyAsync();
        await StoreDeadlineAsync(h, raw, h.Time.GetUtcNow() + FrameHarness.Life, KeyTtl);
        h.Time.Advance(FrameHarness.Passed);
        h.ClearLog();

        var entry = await h.Redis.GetCacheEntryAsync<string>(key, null, Ct);
        var sent = h.Log.Take();

        entry.Found.Should().BeTrue("the frame ended on this node's clock, but the key still lives on the server");
        entry.Value.Should().Be(Stored);
        entry.Expiration.Should().BeCloseTo(h.Time.GetUtcNow() + KeyTtl, TimeSpan.FromSeconds(5), "the key's deadline from the server, not the frame's");
        sent.Select(c => c.Command).Should().Equal("GET", "PTTL");
        sent.Should().OnlyContain(c => c.Flags.HasFlag(CommandFlags.DemandMaster));
    }

    [Fact]
    public async Task A_value_read_still_returns_a_deadline_frame_past_its_expiration_while_the_key_exists()
    {
        await using var h = await FrameHarness.StartAsync(fixture, Scripts.Off, o => Configure(o, FrameClock.Client));
        var (key, raw) = await h.KeyAsync();
        await StoreDeadlineAsync(h, raw, h.Time.GetUtcNow() + FrameHarness.Life, KeyTtl);
        h.Time.Advance(FrameHarness.Passed);
        h.ClearLog();

        var got = await h.Redis.GetAsync<string>(key, Ct);

        got.Should().Be(Stored, "a value read judges a frame without a window by its key alone");
        h.TakeLog().Should().Equal("GET");
    }

    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task A_server_clock_cache_reads_as_before(Scripts scripts)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts, o => Configure(o, FrameClock.Server));
        var (key, raw) = await h.KeyAsync();
        await StoreDeadlineAsync(h, raw, h.Time.GetUtcNow() + FrameHarness.Life, KeyTtl);
        h.ClearLog();

        var entry = await h.Redis.GetCacheEntryAsync<string>(key, null, Ct);

        entry.Value.Should().Be(Stored);
        entry.Expiration.Should().BeCloseTo(h.Time.GetUtcNow() + KeyTtl, TimeSpan.FromSeconds(5), "the server's clock reports the key's TTL");
        h.TakeLog().Select(c => c is "EVALSHA_RO" ? "EVAL_RO" : c).Should().Equal(scripts == Scripts.On ? ["EVAL_RO"] : ["GET", "PTTL"]);
    }

    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task A_windowed_format_on_a_client_clock_cache_keeps_the_anchored_read(Scripts scripts)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts, o => Configure(o, FrameClock.Client));
        var (key, raw) = await h.KeyAsync();
        await h.StoreFrameAsync(raw, Stored, FrameHarness.Life, KeyTtl);
        h.ClearLog();

        var entry = await h.Redis.GetCacheEntryAsync<string>(key, Windowed, Ct);

        entry.Value.Should().Be(Stored);
        AnchoredLog(h.TakeLog(), scripts, true);
    }

    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task An_entry_read_of_a_windowed_frame_reads_it_again_anchored(Scripts scripts)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts, o => Configure(o, FrameClock.Client));
        var (key, raw) = await h.KeyAsync();
        await h.StoreFrameAsync(raw, Stored, FrameHarness.Life, KeyTtl);
        h.ClearLog();

        var entry = await h.Redis.GetCacheEntryAsync<string>(key, null, Ct);
        var log = h.TakeLog();

        entry.Value.Should().Be(Stored);
        AnchoredLog(log, scripts, false);
    }

    [Fact]
    public async Task Cancelling_between_the_GET_and_the_PTTL_cancels_the_read()
    {
        await using var h = await FrameHarness.StartAsync(fixture, Scripts.Off, o => Configure(o, FrameClock.Client));
        var (key, raw) = await h.KeyAsync();
        await h.StorePlainAsync(raw, Stored, KeyTtl);
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        h.ClearLog();
        h.Log.OnCommand = c =>
        {
            if (c == "GET")
            {
                cancel.Cancel();
            }
        };

        var read = async () => await h.Redis.GetCacheEntryAsync<string>(key, null, cancel.Token);

        await read.Should().ThrowAsync<OperationCanceledException>();
        h.TakeLog().Should().Equal("GET");
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task A_refused_GET_or_PTTL_leaves_an_unconfirmed_miss(int refused)
    {
        await using var rig = new FrameWriteRig(fixture);
        var node = await rig.NodeAsync(o => o.FrameClock = FrameClock.Client);
        CacheKey key = $"uc:{Guid.NewGuid():N}";
        rig.WriteGate.Close();
        (await node.Cache.SetAsync(key, Stored, FrameHarness.Life, null, Ct)).Should().BeTrue();
        rig.WriteGate.Open();
        var reads = 0;
        rig.Pipelines.GiveUpRead = () => ++reads == refused;
        rig.Log.Take();

        var entry = await node.Cache.GetCacheEntryAsync<string>(key, null, Ct);

        entry.Should().BeAssignableTo<IUnconfirmedMiss>();
        rig.Log.Take().Select(c => c.Command).Should().Equal(refused == 1 ? [] : ["GET"]);
    }

    [Fact]
    public async Task An_entry_read_whose_key_ends_between_the_GET_and_the_PTTL_is_a_confirmed_miss()
    {
        await using var h = await FrameHarness.StartAsync(fixture, Scripts.Off, o => Configure(o, FrameClock.Client));
        var (key, raw) = await h.KeyAsync();
        await h.StorePlainAsync(raw, Stored, KeyTtl);
        h.ClearLog();
        // The hook runs before the command is sent: the GET has read the value, the PTTL finds no key.
        h.Log.OnCommand = c =>
        {
            if (c == "PTTL")
            {
                h.Db.KeyDelete(raw).Should().BeTrue();
            }
        };

        var entry = await h.Redis.GetCacheEntryAsync<string>(key, null, Ct);

        entry.Found.Should().BeFalse();
        entry.Should().NotBeAssignableTo<IUnconfirmedMiss>("the PTTL answered that the key is gone");
        h.TakeLog().Should().Equal("GET", "PTTL");
    }

    [Fact]
    public async Task An_entry_read_of_an_unframed_value_without_a_TTL_reports_no_expiration()
    {
        await using var h = await FrameHarness.StartAsync(fixture, Scripts.Off, o => Configure(o, FrameClock.Client));
        var (key, raw) = await h.KeyAsync();
        (await h.Db.StringSetAsync(raw, ((IByteCodecCache)h.Redis).Encode(Stored, null))).Should().BeTrue();
        h.ClearLog();

        var entry = await h.Redis.GetCacheEntryAsync<string>(key, null, Ct);

        entry.Found.Should().BeTrue();
        entry.Value.Should().Be(Stored);
        entry.Expiration.Should().Be(DateTimeOffset.MaxValue);
        h.TakeLog().Should().Equal("GET", "PTTL");
    }

    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task A_client_clock_cache_with_entry_metadata_off_reads_with_GET_and_PTTL_as_before(Scripts scripts)
    {
        var server = await EntryReadLogAsync(FrameClock.Server);

        var client = await EntryReadLogAsync(FrameClock.Client);

        client.Should().Equal(server);

        async Task<List<string>> EntryReadLogAsync(FrameClock clock)
        {
            await using var h = await FrameHarness.StartAsync(fixture, scripts, o =>
            {
                Configure(o, clock);
                o.EntryMetadataEnabled = false;
            });
            var (key, raw) = await h.KeyAsync();
            await h.StorePlainAsync(raw, Stored, KeyTtl);
            h.ClearLog();

            (await h.Redis.GetCacheEntryAsync<string>(key, null, Ct)).Value.Should().Be(Stored);
            return [.. h.TakeLog().Select(c => c is "EVALSHA_RO" ? "EVAL_RO" : c)];
        }
    }

    [Fact]
    public async Task A_batch_of_deadline_frames_is_one_MGET()
    {
        await using var h = await FrameHarness.StartAsync(fixture, Scripts.Off, o => Configure(o, FrameClock.Client));
        var keys = new CacheKey[3];
        var deadlines = new DateTimeOffset[3];
        for (var i = 0; i < keys.Length; i++)
        {
            (keys[i], var raw) = await h.KeyAsync();
            deadlines[i] = h.Time.GetUtcNow() + FrameHarness.Life + TimeSpan.FromMinutes(i);
            await StoreDeadlineAsync(h, raw, deadlines[i], KeyTtl);
        }

        h.ClearLog();

        var entries = await h.Redis.GetCacheEntriesAsync<string>(keys, null, Ct);
        var sent = h.Log.Take().Where(c => c.Command is "MGET" or "GET" or "PTTL").ToList();

        entries.Select(e => e.Value.Value).Should().Equal(Stored, Stored, Stored);
        entries.Select(e => e.Value.Expiration).Should().Equal(deadlines.Select(ToMilliseconds), "each frame's deadline, not the key's longer TTL");
        sent.Select(c => c.Command).Should().Equal("MGET");
        sent.Should().OnlyContain(c => c.Flags.HasFlag(CommandFlags.DemandMaster));
    }

    [Fact]
    public async Task A_mixed_batch_sends_a_PTTL_only_for_the_values_without_a_deadline()
    {
        await using var h = await FrameHarness.StartAsync(fixture, Scripts.Off, o => Configure(o, FrameClock.Client));
        var keys = new CacheKey[6];
        var deadlines = new DateTimeOffset[3];
        for (var i = 0; i < keys.Length; i++)
        {
            (keys[i], var raw) = await h.KeyAsync();
            switch (i)
            {
                case < 3:
                    deadlines[i] = h.Time.GetUtcNow() + FrameHarness.Life + TimeSpan.FromMinutes(i);
                    await StoreDeadlineAsync(h, raw, deadlines[i], KeyTtl);
                    break;
                case < 5:
                    await h.StorePlainAsync(raw, Stored, KeyTtl + TimeSpan.FromMinutes(i));
                    break;
                default:
                    (await h.Db.KeyDeleteAsync(raw)).Should().BeTrue();
                    break;
            }
        }

        h.ClearLog();

        var entries = await h.Redis.GetCacheEntriesAsync<string>(keys, null, Ct);
        var sent = h.Log.Take().Where(c => c.Command is "MGET" or "GET" or "PTTL").ToList();

        var now = h.Time.GetUtcNow();
        entries.Select(e => e.Value.Value).Should().Equal(Stored, Stored, Stored, Stored, Stored, null);
        entries.Take(3).Select(e => e.Value.Expiration).Should().Equal(deadlines.Select(ToMilliseconds));
        entries[3].Value.Expiration.Should().BeCloseTo(now + KeyTtl + TimeSpan.FromMinutes(3), TimeSpan.FromSeconds(5));
        entries[4].Value.Expiration.Should().BeCloseTo(now + KeyTtl + TimeSpan.FromMinutes(4), TimeSpan.FromSeconds(5));
        entries[5].Value.Found.Should().BeFalse();
        entries[5].Value.Should().NotBeAssignableTo<IUnconfirmedMiss>("the MGET answered that the key is missing");
        sent.Select(c => c.Command).Should().Equal("MGET", "PTTL", "PTTL");
        sent.Should().OnlyContain(c => c.Flags.HasFlag(CommandFlags.DemandMaster));
    }

    [Fact]
    public async Task A_batch_judges_a_deadline_past_this_clock_by_the_key_TTL()
    {
        await using var h = await FrameHarness.StartAsync(fixture, Scripts.Off, o => Configure(o, FrameClock.Client));
        var (ahead, aheadRaw) = await h.KeyAsync();
        var (past, pastRaw) = await h.KeyAsync();
        var deadline = h.Time.GetUtcNow() + FrameHarness.Passed + FrameHarness.Life;
        await StoreDeadlineAsync(h, aheadRaw, deadline, KeyTtl);
        await StoreDeadlineAsync(h, pastRaw, h.Time.GetUtcNow() + FrameHarness.Life, KeyTtl);
        h.Time.Advance(FrameHarness.Passed);
        h.ClearLog();

        var entries = await h.Redis.GetCacheEntriesAsync<string>([ahead, past], null, Ct);
        var sent = h.Log.Take().Where(c => c.Command is "MGET" or "GET" or "PTTL").ToList();

        entries.Select(e => e.Value.Value).Should().Equal(Stored, Stored);
        entries[0].Value.Expiration.Should().Be(ToMilliseconds(deadline), "the deadline in the value is still ahead");
        entries[1].Value.Expiration.Should().BeCloseTo(h.Time.GetUtcNow() + KeyTtl, TimeSpan.FromSeconds(5), "the key's deadline from the server");
        sent.Select(c => c.Command).Should().Equal("MGET", "PTTL");
        sent.Should().OnlyContain(c => c.Flags.HasFlag(CommandFlags.DemandMaster));
    }

    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task A_batch_on_a_server_clock_cache_reads_as_before(Scripts scripts)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts, o => Configure(o, FrameClock.Server));
        var keys = new CacheKey[3];
        for (var i = 0; i < keys.Length; i++)
        {
            (keys[i], var raw) = await h.KeyAsync();
            await StoreDeadlineAsync(h, raw, h.Time.GetUtcNow() + FrameHarness.Life, KeyTtl);
        }

        h.ClearLog();

        var entries = await h.Redis.GetCacheEntriesAsync<string>(keys, null, Ct);

        entries.Should().OnlyContain(e => e.Value.Value == Stored && e.Value.Expiration > h.Time.GetUtcNow() + FrameHarness.Life, "the server's clock reports the key's TTL");
        h.TakeLog().Select(c => c is "EVALSHA_RO" ? "EVAL_RO" : c).Should().Equal(scripts == Scripts.On ? ["EVAL_RO"] : ["MGET", "PTTL", "PTTL", "PTTL"]);
    }

    [Fact]
    public async Task A_batch_with_the_gate_closed_reads_as_before()
    {
        await using var rig = new FrameWriteRig(fixture);
        var node = await rig.NodeAsync(o => o.FrameClock = FrameClock.Client);
        CacheKey[] keys = [$"gc:{Guid.NewGuid():N}", $"gc:{Guid.NewGuid():N}"];
        foreach (var key in keys)
        {
            (await node.Cache.SetAsync(key, Stored, FrameHarness.Life, null, Ct)).Should().BeTrue();
        }

        rig.WriteGate.Close();
        rig.Log.Take();

        var entries = await node.Cache.GetCacheEntriesAsync<string>(keys, null, Ct);

        entries.Should().OnlyContain(e => e.Value.Value == Stored);
        rig.Log.Take().Select(c => c.Command).Where(c => c is "MGET" or "GET" or "PTTL").Should().Equal("MGET", "PTTL", "PTTL");
    }

    [Fact]
    public async Task A_refused_PTTL_round_leaves_only_the_values_without_a_deadline_unconfirmed()
    {
        await using var rig = new FrameWriteRig(fixture);
        var node = await rig.NodeAsync(o => o.FrameClock = FrameClock.Client);
        CacheKey framed = $"rp:{Guid.NewGuid():N}";
        CacheKey unframed = $"rp:{Guid.NewGuid():N}";
        (await node.Cache.SetAsync(framed, Stored, FrameHarness.Life, null, Ct)).Should().BeTrue();
        rig.WriteGate.Close();
        (await node.Cache.SetAsync(unframed, Stored, FrameHarness.Life, null, Ct)).Should().BeTrue();
        rig.WriteGate.Open();
        var reads = 0;
        rig.Pipelines.GiveUpRead = () => ++reads == 2;
        rig.Log.Take();

        var entries = await node.Cache.GetCacheEntriesAsync<string>([framed, unframed], null, Ct);

        entries[0].Value.Value.Should().Be(Stored, "its deadline frame answered it");
        entries[1].Value.Should().BeAssignableTo<IUnconfirmedMiss>();
        rig.Log.Take().Select(c => c.Command).Where(c => c is "MGET" or "GET" or "PTTL").Should().Equal("MGET");
    }

    // A plain value and a frame without a window are served; the rest is a miss, which a get-or-add fills.
    private static string? Expected(Probe probe, Held held)
    {
        if (held is Held.PlainValue or Held.FrameWithoutWindow)
        {
            return Stored;
        }

        return Missed(probe);
    }

    private static async Task StoreHeldAsync(FrameHarness h, RedisKey raw, Held held)
    {
        var inner = ((IByteCodecCache)h.Redis).Encode(Stored, null);
        switch (held)
        {
            case Held.Missing:
                (await h.Db.KeyDeleteAsync(raw)).Should().BeTrue();
                break;
            case Held.PlainValue:
                await h.StorePlainAsync(raw, Stored, KeyTtl);
                break;
            case Held.FrameWithoutWindow:
                (await h.Db.StringSetAsync(raw, EntryFrame.Write(inner, DateTimeOffset.MaxValue, TimeSpan.Zero, EntryValidators.From("\"e\"", null)), KeyTtl)).Should().BeTrue();
                break;
            case Held.Tombstone:
                (await h.Db.StringSetAsync(raw, TombstoneValue.Create(30_000), KeyTtl)).Should().BeTrue();
                break;
            default:
                (await h.Db.StringSetAsync(raw, EntryFrame.Write(inner, DateTimeOffset.MaxValue, FrameHarness.Window, null))).Should().BeTrue();
                break;
        }
    }

    // A deadline frame written raw; a null TTL leaves the key without one.
    private static async Task StoreDeadlineAsync(FrameHarness h, RedisKey raw, DateTimeOffset expiration, TimeSpan? keyTtl)
    {
        var bytes = EntryFrame.WriteDeadline(((IByteCodecCache)h.Redis).Encode(Stored, null), expiration, null, 0);
        (await h.Db.StringSetAsync(raw, bytes)).Should().BeTrue();
        if (keyTtl is { } ttl)
        {
            (await h.Db.KeyExpireAsync(raw, ttl)).Should().BeTrue();
        }
    }

    private static DateTimeOffset ToMilliseconds(DateTimeOffset at) => DateTimeOffset.FromUnixTimeMilliseconds(at.ToUnixTimeMilliseconds());

    // Frames are read on a node that has the option on, and a frame is read as one with a window only under a policy that gives it one.
    // The fenced probe fills behind a tombstone fence, which a plain miss does not.
    private static void Configure(RedisCacheOptions options, FrameClock clock, Probe? probe = null)
    {
        options.EntryMetadataEnabled = true;
        options.FormatNegotiation.Mode = FormatNegotiationMode.Force;
        options.FrameClock = clock;
        if (probe == Probe.FencedGetOrAdd)
        {
            options.RemoveTombstone = FencedGrace;
        }
    }

    // The one GET of a Client read. A miss over a key that holds a value goes on, behind a tombstone fence, with the fill's own commands, which the server's clock judges. A fill under a window is a script, which the log leaves out.
    // Any other fill loses its SET NX and reads the key, and then replaces it with a script, or with a transaction where scripts are off.
    private static string[] ReadLog(Probe probe, bool fillReadsTheKey, Scripts scripts, bool windowedPolicy) =>
        probe != Probe.FencedGetOrAdd || !fillReadsTheKey || (scripts == Scripts.On && windowedPolicy) ? ["GET"]
        : scripts == Scripts.On ? ["GET", "MULTI", "GET", "PTTL", "EXEC"]
        : ["GET", "MULTI", "GET", "PTTL", "EXEC", "MULTI", "EXEC"];

    // What a read answers when it finds nothing to serve: a read has nothing, a get-or-add generates.
    private static string? Missed(Probe probe) => probe == Probe.Get ? null : Generated;

    private static async Task<string?> ReadAsync(FrameHarness h, Probe probe, CacheKey key, bool windowedPolicy)
    {
        var policy = windowedPolicy ? Windowed : null;
        return probe switch
        {
            Probe.Get => await h.Redis.GetAsync<string>(key, policy, Ct),
            Probe.GetOrAddWithExpiration => await h.Redis.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromResult(new GeneratedValue<string>(Generated)), policy, Ct),
            _ => await h.Redis.GetOrAddAsync<string>(key, _ => Task.FromResult<string?>(Generated), policy, Ct),
        };
    }

    // With a window the first read is the anchored one. Without it a GET comes first and a frame with a window is read again, anchored.
    private static void AnchoredLog(List<string> log, Scripts scripts, bool windowedPolicy)
    {
        var anchored = scripts == Scripts.On ? new[] { "EVAL_RO" } : ["MULTI", "GET", "PTTL", "EXEC"];
        var actual = log.Select(c => c is "EVALSHA_RO" ? "EVAL_RO" : c).ToList();
        actual.Take(windowedPolicy ? anchored.Length : anchored.Length + 1).Should().Equal(windowedPolicy ? anchored : ["GET", .. anchored]);
    }
}
