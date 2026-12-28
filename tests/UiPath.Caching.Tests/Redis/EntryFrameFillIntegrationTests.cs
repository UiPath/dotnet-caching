using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace UiPath.Caching.Tests.Redis;

// Fills over an expired frame. Frames are written raw, with StringSet and a TTL. Redis counts a TTL on real time while the node
// judges on its ManualTimeProvider. A live key has PTTL above its window.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class EntryFrameFillIntegrationTests(RedisContainerFixture fixture) : IAsyncDisposable
{
    private static readonly TimeSpan Window = FrameWriteRig.Window;
    private static readonly TimeSpan Life = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan Long = TimeSpan.FromMinutes(10);
    private static readonly CachePolicy Windowed = FrameWriteRig.Windowed(distributed: Life);

    private readonly FrameWriteRig _rig = new(fixture);

    public enum Expired
    {
        ByFrame,
        ByTtl,
        NoTtl,
        ByFrameWithValidators,
    }

    public enum Call
    {
        TryFill,
        ManyFill,
        FencedFill,
        SetIfChanged,
        Stamped,
    }

    public enum Replace
    {
        Script,
        RefusedScript,
    }

    public enum Verdict
    {
        Filled,
        Replaced,
        Unchanged,
    }

    public static TheoryData<Call, Replace> AnchorRows
    {
        get
        {
            var data = new TheoryData<Call, Replace>();
            foreach (var call in Enum.GetValues<Call>())
            {
                data.Add(call, Replace.Script);
                data.Add(call, Replace.RefusedScript);
            }

            return data;
        }
    }

    public static TheoryData<Expired, bool> ExpiredWrites
    {
        get
        {
            var data = new TheoryData<Expired, bool>();
            foreach (var how in Enum.GetValues<Expired>())
            {
                data.Add(how, false);
                data.Add(how, true);
            }

            return data;
        }
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private IDatabase Db => _rig.Db;

    private DateTimeOffset Now => _rig.Manual.GetUtcNow();

    public ValueTask DisposeAsync() => _rig.DisposeAsync();

    // A replace that took its own instant, or one UTC reading, would send 10 seconds plus the window after the step back.
    [Theory]
    [MemberData(nameof(AnchorRows))]
    public async Task A_replace_over_an_expired_frame_keeps_the_anchor_of_its_deadline(Call call, Replace replace)
    {
        var refused = replace == Replace.RefusedScript;
        var node = await _rig.NodeAsync(
            o =>
            {
                o.ReadScriptsEnabled = true;
                o.RemoveTombstone = call == Call.FencedFill ? TimeSpan.FromSeconds(1) : null;
            },
            user: refused ? static _ => "-@scripting" : null);
        var (id, key) = NewKey();
        await StoreExpiredAsync(node, id, key, "old", Expired.ByFrame);
        var instant = Now + Life;
        _rig.Pipelines.BeforeWrite = () =>
        {
            _rig.Manual.Advance(TimeSpan.FromSeconds(1));
            _rig.Manual.StepUtc(TimeSpan.FromSeconds(-10));
            return Task.CompletedTask;
        };
        if (refused)
        {
            // The refused script costs a second more, which the transaction after it must not count as life.
            _rig.OnCommand = command =>
            {
                if (command == "EVAL")
                {
                    _rig.OnCommand = null;
                    _rig.Manual.Advance(TimeSpan.FromSeconds(1));
                }
            };
        }

        _rig.Log.Take();
        var reported = await CallAsync(node, call, key, instant);

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        var frame = Frame(bytes);
        Ms(frame.Expiration).Should().Be(Ms(instant), "the frame expiration is the caller's instant to the tick");
        frame.Inner.ToArray().Should().Equal(Encode(node, "v"));
        AssertTtl(ttl, TimeSpan.FromSeconds(refused ? 8 : 9), Window);
        if (reported is { } expiration)
        {
            expiration.Should().Be(instant);
        }

        var commands = _rig.Log.Take().Select(c => c.Command).ToArray();
        commands.Should().Contain("EVAL");
        if (refused)
        {
            commands.Should().Contain("EXEC", "the replace is a transaction after the refused script");
        }
    }

    [Theory]
    [InlineData(Expired.ByFrame)]
    [InlineData(Expired.ByTtl)]
    [InlineData(Expired.NoTtl)]
    [InlineData(Expired.ByFrameWithValidators)]
    public async Task A_fill_replaces_an_expired_frame(Expired how)
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();
        await StoreExpiredAsync(node, id, key, "old", how);
        var deadline = Now + Life;

        var filled = await node.Cache.TryFillAsync(key, "new", deadline, Windowed, Ct);

        filled.Outcome.Should().Be(FillOutcome.Added);
        filled.Expiration.Should().Be(deadline);
        (await node.Cache.GetAsync<string>(key, Windowed, Ct)).Should().Be("new");
        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        Frame(bytes).Inner.ToArray().Should().Equal(Encode(node, "new"));
        AssertTtl(ttl, Life, Window);
    }

    // A fallback that kept the lifetime worked out for the script would store a value that is past its deadline.
    [Fact]
    public async Task A_fill_whose_script_was_refused_works_the_lifetime_out_again_before_the_fallback_write()
    {
        var node = await _rig.NodeAsync(o => o.ReadScriptsEnabled = true, user: static _ => "-@scripting");
        var (id, key) = NewKey();
        var refused = false;
        _rig.OnCommand = command =>
        {
            if (command == "EVAL")
            {
                _rig.OnCommand = null;
                refused = true;
                _rig.Manual.Advance(Life + TimeSpan.FromSeconds(1));
            }
        };

        var filled = await node.Cache.TryFillAsync(key, "new", Now + Life, Windowed, Ct);

        refused.Should().BeTrue("a fill under a window sends the script first");
        filled.Outcome.Should().Be(FillOutcome.Failed);
        (await _rig.ReadRawAsync(id)).Bytes.Should().BeNull("the deadline had passed when the fallback write was due");
    }

    // A fill that replaced every frame would overwrite a live value.
    [Fact]
    public async Task A_fill_leaves_a_fresh_frame_and_reports_its_logical_expiration()
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();
        var at = Now;
        var seeded = await StoreFreshAsync(node, id, key, "old");

        var filled = await node.Cache.TryFillAsync(key, "new", Life, Windowed, Ct);

        filled.Outcome.Should().Be(FillOutcome.Existed);
        filled.Existing.Should().Be("old");
        filled.Expiration.Should().BeOnOrBefore(at + Life).And.BeAfter(at, "the logical expiration of the frame, as the frame carries it");
        (await _rig.ReadRawAsync(id)).Bytes.Should().Equal(seeded);
    }

    [Fact]
    public async Task A_generated_store_replaces_an_expired_frame()
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();
        await StoreExpiredAsync(node, id, key, "old", Expired.ByFrame);
        var runs = 0;

        var value = await node.Layered.GetOrAddAsync<string>(key, _ => Task.FromResult<string?>($"generated{++runs}"), Life, Windowed, Ct);

        value.Should().Be("generated1");
        runs.Should().Be(1);
        Frame((await _rig.ReadRawAsync(id)).Bytes).Inner.ToArray().Should().Equal(Encode(node, "generated1"));
        (await node.Cache.GetAsync<string>(key, Windowed, Ct)).Should().Be("generated1");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_batch_fill_replaces_expired_frames_and_leaves_fresh_values(bool scripts)
    {
        var node = await _rig.NodeAsync(o => o.ReadScriptsEnabled = true, user: scripts ? null : static _ => "-@scripting");
        var (idA, keyA) = NewKey();
        var (idB, keyB) = NewKey();
        await StoreExpiredAsync(node, idA, keyA, "old", Expired.ByFrame);
        var fresh = await StoreFreshAsync(node, idB, keyB, "kept");
        var filled = await ((IFillTier)node.Redis).TryFillManyAsync([new(keyA, "new"), new KeyValuePair<CacheKey, string?>(keyB, "new")], Now + Life, Windowed, Ct);

        filled[0].Outcome.Should().Be(FillOutcome.Added);
        filled[1].Outcome.Should().Be(FillOutcome.Existed);
        filled[1].Existing.Should().Be("kept");
        Frame((await _rig.ReadRawAsync(idA)).Bytes).Inner.ToArray().Should().Equal(Encode(node, "new"));
        (await _rig.ReadRawAsync(idB)).Bytes.Should().Equal(fresh);
    }

    // A plain overwrite of the expired frame would lose the value that landed since.
    [Fact]
    public async Task A_value_written_between_the_read_and_the_replace_wins()
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();
        var raw = await StoreExpiredAsync(node, id, key, "old", Expired.ByFrame);
        node.Redis.BeforeTombstoneSwap = async () =>
        {
            node.Redis.BeforeTombstoneSwap = null;
            await Db.StringSetAsync(raw, Encode(node, "other"), Long);
        };

        var filled = await node.Cache.TryFillAsync(key, "new", Life, Windowed, Ct);

        filled.Outcome.Should().Be(FillOutcome.Existed);
        filled.Existing.Should().Be("other");
        (await _rig.ReadRawAsync(id)).Bytes.Should().Equal(Encode(node, "other"));
    }

    [Fact]
    public async Task A_tombstone_written_between_the_read_and_the_replace_fences_the_fill()
    {
        var node = await _rig.NodeAsync(o => o.RemoveTombstone = TimeSpan.FromSeconds(1));
        var (id, key) = NewKey();
        await StoreExpiredAsync(node, id, key, "old", Expired.ByFrame);
        node.Redis.BeforeTombstoneSwap = async () =>
        {
            node.Redis.BeforeTombstoneSwap = null;
            await node.Cache.RemoveAsync<string>(key, Ct);
        };

        var filled = await node.Redis.TryFillAfterAsync<string>(key, "new", Now + Life, TimeSpan.FromSeconds(10), Windowed, Ct);

        filled.Outcome.Should().Be(FillOutcome.Removed);
        (await _rig.ReadRawAsync(id)).Bytes![0].Should().Be(0x0F, "the tombstone stands");
    }

    // A comparer that ran over the expired frame would answer Unchanged for the equal value.
    [Theory]
    [MemberData(nameof(ExpiredWrites))]
    public async Task SetIfChangedAsync_writes_over_an_expired_frame(Expired how, bool equal)
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();
        await StoreExpiredAsync(node, id, key, "old", how);
        var comparer = new CountingComparer();
        var deadline = Now + Life;

        var result = await node.Cache.SetIfChangedAsync(key, equal ? "old" : "new", comparer, deadline, Windowed, Ct);

        result.Outcome.Should().Be(ChangeOutcome.Filled);
        result.Expiration.Should().Be(deadline);
        comparer.Calls.Should().BeEmpty("an expired frame counts as absent");
        var frame = Frame((await _rig.ReadRawAsync(id)).Bytes);
        Ms(frame.Expiration).Should().Be(Ms(deadline));
        frame.Inner.ToArray().Should().Equal(Encode(node, equal ? "old" : "new"));
    }

    [Fact]
    public async Task SetIfChangedAsync_over_an_expired_frame_loses_to_a_value_written_after_the_read_and_judges_it_next()
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();
        var raw = await StoreExpiredAsync(node, id, key, "old", Expired.ByFrame);
        var comparer = new CountingComparer();
        _rig.Pipelines.BeforeWrite = async () => await Db.StringSetAsync(raw, Encode(node, "other"), Long);

        var result = await node.Cache.SetIfChangedAsync(key, "new", comparer, Life, Windowed, Ct);

        result.Outcome.Should().Be(ChangeOutcome.Replaced);
        comparer.Calls.Should().Equal([("other", "new")], "the next attempt judged the value that won");
        Frame((await _rig.ReadRawAsync(id)).Bytes).Inner.ToArray().Should().Equal(Encode(node, "new"));
    }

    // A late read before the anchored one sends a second read.
    [Theory]
    [InlineData(Verdict.Filled)]
    [InlineData(Verdict.Replaced)]
    [InlineData(Verdict.Unchanged)]
    public async Task SetIfChangedAsync_under_a_windowed_policy_reads_once_and_answers_the_frame_expiration(Verdict verdict)
    {
        var node = await _rig.NodeAsync(o => o.ReadScriptsEnabled = true);
        var (id, key) = NewKey();
        byte[]? seeded = null;
        if (verdict == Verdict.Filled)
        {
            await StoreExpiredAsync(node, id, key, "old", Expired.ByFrame);
        }
        else
        {
            seeded = await StoreFreshAsync(node, id, key, "old");
        }

        var frameExpiration = seeded is null ? (DateTimeOffset?)null : Frame(seeded).Expiration;
        var at = Now;
        var deadline = at + Life;
        _rig.Log.Take();

        var result = await node.Cache.SetIfChangedAsync(key, verdict == Verdict.Replaced ? "new" : verdict == Verdict.Filled ? "v" : "old", StringComparer.Ordinal, deadline, Windowed, Ct);

        result.Outcome.Should().Be(Enum.Parse<ChangeOutcome>(verdict.ToString()));
        var commands = _rig.Log.Take().Select(c => c.Command).ToArray();
        string[] read = fixture.SupportsEvalRo && fixture.ServerVersion.Major >= 7 ? ["EVAL_RO"] : ["MULTI", "GET", "PTTL", "EXEC"];
        commands.Should().Equal(verdict == Verdict.Unchanged ? read : [.. read, "EVAL"], "one anchored read (a script, or a transaction where scripts do not run), and a write sends once");
        if (verdict == Verdict.Unchanged)
        {
            result.Expiration.Should().BeOnOrBefore(frameExpiration!.Value).And.BeAfter(at, "the logical expiration is still live");
            (await _rig.ReadRawAsync(id)).Bytes.Should().Equal(seeded);
        }
        else
        {
            result.Expiration.Should().Be(deadline);
            Ms(Frame((await _rig.ReadRawAsync(id)).Bytes).Expiration).Should().Be(Ms(deadline), "the stored frame holds the same instant");
        }
    }

    // A copy kept to the caller's deadline on Unchanged would outlive the frame.
    [Theory]
    [InlineData(Verdict.Filled)]
    [InlineData(Verdict.Replaced)]
    [InlineData(Verdict.Unchanged)]
    public async Task A_layered_SetIfChanged_never_keeps_a_copy_past_the_frame_expiration(Verdict verdict)
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();
        if (verdict == Verdict.Filled)
        {
            await StoreExpiredAsync(node, id, key, "old", Expired.ByFrame);
        }
        else
        {
            await StoreFreshAsync(node, id, key, "old");
        }

        var value = verdict == Verdict.Replaced ? "new" : verdict == Verdict.Filled ? "v" : "old";
        var result = await node.Layered.SetIfChangedAsync(key, value, StringComparer.Ordinal, verdict == Verdict.Unchanged ? Long : Life, Windowed, Ct);

        result.Outcome.Should().Be(Enum.Parse<ChangeOutcome>(verdict.ToString()));
        (await node.Layered.GetAsync<string>(key, Windowed, Ct)).Should().Be(value, "the copy is served while the frame is fresh");
        _rig.Manual.Advance(Life + TimeSpan.FromSeconds(5));
        (await node.Layered.GetAsync<string>(key, Windowed, Ct)).Should().BeNull("the frame expired, and the copy ended with it");
    }

    // An expired frame with no stamp would make the write an NX that loses to it.
    [Fact]
    public async Task A_stamped_write_replaces_exactly_the_expired_frame_it_read()
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();
        var raw = await StoreExpiredAsync(node, id, key, "old", Expired.ByFrame);
        var expired = (byte[]?)await Db.StringGetAsync(raw);

        var (snapshot, stamp) = await node.Redis.ReadStampedAsync<string>(key, Windowed, Ct);

        snapshot.Outcome.Should().Be(SnapshotOutcome.Absent);
        stamp.Should().BeOfType<RedisValue>();
        ((byte[]?)(RedisValue)stamp!).Should().Equal(expired, "the stamp is the bytes it read");
        (await node.Redis.WriteIfStampAsync(key, "new", Now + Life, Windowed, stamp, Ct)).Should().Be(StampedWrite.Won);
        Frame((await _rig.ReadRawAsync(id)).Bytes).Inner.ToArray().Should().Equal(Encode(node, "new"));

        var (otherId, other) = NewKey();
        var otherRaw = await StoreExpiredAsync(node, otherId, other, "old", Expired.ByFrame);
        var (_, otherStamp) = await node.Redis.ReadStampedAsync<string>(other, Windowed, Ct);
        await Db.StringSetAsync(otherRaw, Encode(node, "landed"), Long);

        (await node.Redis.WriteIfStampAsync(other, "new", Now + Life, Windowed, otherStamp, Ct)).Should().Be(StampedWrite.Lost);
        (await _rig.ReadRawAsync(otherId)).Bytes.Should().Equal(Encode(node, "landed"), "the value that landed since stands");
    }

    [Theory]
    [InlineData(Expired.ByFrame, true)]
    [InlineData(Expired.ByFrame, false)]
    [InlineData(Expired.ByTtl, true)]
    [InlineData(Expired.ByTtl, false)]
    public async Task ReadSnapshotAsync_is_Absent_for_an_expired_frame(Expired how, bool windowed)
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();
        await StoreExpiredAsync(node, id, key, "old", how);

        var snapshot = await node.Redis.ReadSnapshotAsync<string>(key, windowed ? Windowed : null, Ct);

        snapshot.Outcome.Should().Be(SnapshotOutcome.Absent);
    }

    // The replace that is judged by the option would leave a node with it off failing every fill.
    [Theory]
    [InlineData(Expired.ByFrame)]
    [InlineData(Expired.ByTtl)]
    public async Task A_fill_replaces_an_expired_frame_on_a_node_with_the_option_off(Expired how)
    {
        var node = await _rig.NodeAsync(metadata: false);
        var (id, key) = NewKey();
        await StoreExpiredAsync(node, id, key, "old", how);

        var filled = await node.Cache.TryFillAsync(key, "new", Life, null, Ct);

        filled.Outcome.Should().Be(FillOutcome.Added);
        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes.Should().Equal(Encode(node, "new"), "a node with the option off writes no frame");
        AssertTtl(ttl, Life);
    }

    [Fact]
    public async Task With_the_option_off_Contains_and_TimeToLive_answer_from_the_key_and_a_refresh_ends_a_fresh_frame_early()
    {
        var writer = await _rig.NodeAsync();
        var off = await _rig.NodeAsync(o => o.AwaitRefresh = true, metadata: false);
        var (_, expired) = NewKey();
        (await writer.Cache.SetAsync(expired, "v", Life, Windowed, Ct)).Should().BeTrue();
        _rig.Manual.Advance(Life + TimeSpan.FromSeconds(1));

        (await writer.Cache.ContainsAsync<string>(expired, Ct)).Should().BeFalse("a node with the option judges the frame");
        (await off.Cache.ContainsAsync<string>(expired, Ct)).Should().BeTrue("a node with it off answers from the key");
        (await off.Cache.TimeToLiveAsync<string>(expired, Ct)).Should().BeGreaterThan(TimeSpan.Zero, "the key is still live in Redis");

        var (_, fresh) = NewKey();
        (await writer.Cache.SetAsync(fresh, "v", Life, Windowed, Ct)).Should().BeTrue();
        (await writer.Cache.GetAsync<string>(fresh, Windowed, Ct)).Should().Be("v");
        _rig.Log.Take();

        (await off.Cache.RefreshAsync<string>(fresh, Now + Life, null, Ct)).Should().BeTrue();

        _rig.Log.Take().Select(c => c.Command).Should().ContainSingle(c => c.Contains("EXPIRE", StringComparison.OrdinalIgnoreCase), "the refresh sends one command and reads nothing");
        (await writer.Cache.GetAsync<string>(fresh, Windowed, Ct)).Should().BeNull("the new TTL holds no window, so the fresh frame ended early");
    }

    // The documented limit of the option off: this pins it, so a change to it is seen.
    [Fact]
    public async Task With_the_option_off_a_refresh_brings_back_an_expired_frame_that_never_expires()
    {
        var writer = await _rig.NodeAsync();
        var off = await _rig.NodeAsync(o => o.AwaitRefresh = true, metadata: false);
        var (id, key) = NewKey();
        (await writer.Cache.SetAsync(key, "seed", Long, null, Ct)).Should().BeTrue();
        var raw = _rig.Raw(id);
        await Db.StringSetAsync(raw, EntryFrame.Write(Encode(writer, "old"), DateTimeOffset.MaxValue, Window, null), Window - TimeSpan.FromSeconds(30));
        (await writer.Cache.GetAsync<string>(key, Windowed, Ct)).Should().BeNull("the key's end is inside the window");

        (await off.Cache.RefreshAsync<string>(key, Now + Long, null, Ct)).Should().BeTrue();

        (await writer.Cache.GetAsync<string>(key, Windowed, Ct)).Should().Be("old", "no frame-aware node writes a frame that never expires, and the raised TTL brings it back");
    }

    [Fact]
    public async Task A_node_with_the_option_off_that_reads_a_windowed_frame_warns_once()
    {
        var logs = new WarningLogs();
        var writer = await _rig.NodeAsync();
        var off = await _rig.NodeAsync(metadata: false, logs: logs);
        var (_, first) = NewKey();
        var (_, second) = NewKey();
        var (_, plain) = NewKey();
        (await writer.Cache.SetAsync(first, "v", Life, Windowed, Ct)).Should().BeTrue();
        (await writer.Cache.SetAsync(second, "v", Life, Windowed, Ct)).Should().BeTrue();
        (await writer.Cache.SetAsync(plain, "v", Life, null, Ct)).Should().BeTrue();

        (await off.Cache.GetAsync<string>(plain, Ct)).Should().Be("v");
        logs.Messages.Should().NotContain(m => m.Contains("windowed frame", StringComparison.Ordinal), "a plain value is not a windowed frame");
        (await off.Cache.GetAsync<string>(first, Ct)).Should().Be("v");
        (await off.Cache.GetAsync<string>(second, Ct)).Should().Be("v");

        logs.Messages.Should().ContainSingle(m => m.Contains("windowed frame", StringComparison.Ordinal) && m.Contains("EntryMetadataEnabled", StringComparison.Ordinal));
    }

    private static (string Id, CacheKey Key) NewKey()
    {
        var id = Guid.NewGuid().ToString("N");
        return (id, $"{{f}}x:{id}");
    }

    private static long Ms(DateTimeOffset at) => at.ToUnixTimeMilliseconds();

    private static byte[] Encode(FrameWriteRig.Node node, string value) => ((IByteCodecCache)node.Redis).Encode(value, null);

    private static EntryFrame Frame(byte[]? bytes)
    {
        bytes.Should().NotBeNull();
        EntryFrame.TryRead(bytes, out var frame).Should().BeTrue("the stored value is a frame");
        return frame;
    }

    private static void AssertTtl(TimeSpan? ttl, TimeSpan maximumLife, TimeSpan window = default)
    {
        ttl.Should().NotBeNull();
        ttl!.Value.Should().BeLessThanOrEqualTo(maximumLife + window).And.BeGreaterThan(window);
    }

    private static async Task<DateTimeOffset?> CallAsync(FrameWriteRig.Node node, Call call, CacheKey key, DateTimeOffset instant)
    {
        switch (call)
        {
            case Call.TryFill:
                var fill = await node.Cache.TryFillAsync(key, "v", instant, Windowed, Ct);
                fill.Outcome.Should().Be(FillOutcome.Added);
                return fill.Expiration;
            case Call.ManyFill:
                var many = await ((IFillTier)node.Redis).TryFillManyAsync([new KeyValuePair<CacheKey, string?>(key, "v")], instant, Windowed, Ct);
                many[0].Outcome.Should().Be(FillOutcome.Added);
                return many[0].Expiration;
            case Call.FencedFill:
                (await node.Cache.GetOrAddAsync<string>(key, _ => Task.FromResult<string?>("v"), instant, Windowed, Ct)).Should().Be("v");
                return null;
            case Call.SetIfChanged:
                var change = await node.Cache.SetIfChangedAsync(key, "v", StringComparer.Ordinal, instant, Windowed, Ct);
                change.Outcome.Should().Be(ChangeOutcome.Filled);
                return change.Expiration;
            default:
                var (_, stamp) = await node.Redis.ReadStampedAsync<string>(key, Windowed, Ct);
                (await node.Redis.WriteIfStampAsync(key, "v", instant, Windowed, stamp, Ct)).Should().Be(StampedWrite.Won);
                return null;
        }
    }

    private async Task<RedisKey> SeedAsync(FrameWriteRig.Node node, string id, CacheKey key)
    {
        (await node.Cache.SetAsync(key, "seed", Long, null, Ct)).Should().BeTrue();
        return _rig.Raw(id);
    }

    /// <summary>An expired frame: its frame expiration has passed, or its key's TTL is inside the window.</summary>
    private async Task<RedisKey> StoreExpiredAsync(FrameWriteRig.Node node, string id, CacheKey key, string value, Expired how)
    {
        var raw = await SeedAsync(node, id, key);
        var inner = Encode(node, value);
        var (bytes, ttl) = how switch
        {
            Expired.ByFrame => (EntryFrame.Write(inner, Now - TimeSpan.FromSeconds(5), Window, null), Window),
            Expired.ByTtl => (EntryFrame.Write(inner, Now + Long, Window, null), Window - TimeSpan.FromSeconds(30)),
            Expired.NoTtl => (EntryFrame.Write(inner, Now + Long, Window, null), (TimeSpan?)null),
            _ => (EntryFrame.Write(inner, Now - TimeSpan.FromSeconds(5), Window, EntryValidators.From("tag", Now - Long)), Window),
        };
        (await (ttl is { } life ? Db.StringSetAsync(raw, bytes, life) : Db.StringSetAsync(raw, bytes))).Should().BeTrue();

        return raw;
    }

    /// <summary>A fresh frame, whose bytes are returned.</summary>
    private async Task<byte[]> StoreFreshAsync(FrameWriteRig.Node node, string id, CacheKey key, string value)
    {
        var raw = await SeedAsync(node, id, key);
        var bytes = EntryFrame.Write(Encode(node, value), Now + Life, Window, null);
        await Db.StringSetAsync(raw, bytes, Life + Window);
        return bytes;
    }

    private sealed class CountingComparer : IEqualityComparer<string>
    {
        public List<(string? X, string? Y)> Calls { get; } = [];

        public bool Equals(string? x, string? y)
        {
            Calls.Add((x, y));
            return string.Equals(x, y, StringComparison.Ordinal);
        }

        public int GetHashCode(string obj) => obj.GetHashCode(StringComparison.Ordinal);
    }

    private sealed class WarningLogs : ILoggerProvider
    {
        private readonly List<string> _messages = [];

        public string[] Messages
        {
            get
            {
                lock (_messages)
                {
                    return [.. _messages];
                }
            }
        }

        public ILogger CreateLogger(string categoryName) => new Sink(this);

        public void Dispose()
        {
        }

        private sealed class Sink(WarningLogs owner) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                if (logLevel >= LogLevel.Warning)
                {
                    lock (owner._messages)
                    {
                        owner._messages.Add(formatter(state, exception));
                    }
                }
            }
        }
    }
}
