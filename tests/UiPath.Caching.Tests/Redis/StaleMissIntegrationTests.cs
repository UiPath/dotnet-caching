using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Redis;

// A stale miss carries an expired frame confirmed by a read on the master.
// Frames are written raw with a TTL. Redis counts a TTL on real time while the node judges on its ManualTimeProvider, so a TTL is only ever
// bounded from above, and a hook holds a reply by moving the manual clock.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class StaleMissIntegrationTests(RedisContainerFixture fixture) : IAsyncDisposable
{
    private static readonly TimeSpan Window = FrameWriteRig.Window;
    private static readonly TimeSpan Long = TimeSpan.FromMinutes(10);
    private static readonly TimeSpan Hour = TimeSpan.FromHours(1);
    private static readonly TimeSpan Milli = TimeSpan.FromMilliseconds(2);
    private static readonly CachePolicy Policy = FrameWriteRig.Windowed();

    private readonly FrameWriteRig _rig = new(fixture);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private IDatabase Db => _rig.Db;

    private DateTimeOffset Now => _rig.Manual.GetUtcNow();

    public ValueTask DisposeAsync() => _rig.DisposeAsync();

    [Fact]
    public async Task An_expired_frame_is_a_stale_miss_under_the_policy()
    {
        var node = await _rig.NodeAsync();
        var modified = DateTimeOffset.FromUnixTimeMilliseconds(1_700_000_000_000);
        var expiredAt = Now - TimeSpan.FromSeconds(5);
        var (_, key, _) = await StoreAsync(node, "old", expiredAt, Long, EntryValidators.From("\"v1\"", modified));

        var entry = await StaleReadAsync<string>(node, key, Policy);

        entry.Found.Should().BeFalse();
        entry.Value.Should().BeNull();
        entry.Expiration.Should().Be(DateTimeOffset.MinValue);
        var miss = entry.Should().BeAssignableTo<IStaleMiss>().Subject;
        miss.Kept.Value.Should().Be("old");
        miss.Kept.Expiration.Should().BeCloseTo(expiredAt, Milli);
        miss.LogicalExpiration.Should().BeCloseTo(expiredAt, Milli);
        miss.Until.Should().BeCloseTo(expiredAt + Window, Milli);
        var validators = EntryValidators.Of(miss.Kept.Metadata);
        validators!.ETag.Should().Be("\"v1\"");
        validators.LastModified.Should().Be(modified);
    }

    [Fact]
    public async Task It_is_a_plain_miss_without_the_policy_option()
    {
        var node = await _rig.NodeAsync();
        var (_, key, _) = await StoreAsync(node, "old", Now - TimeSpan.FromSeconds(5), Window);

        var withoutOption = await StaleReadAsync<string>(node, key, new CachePolicy { FailSafeEnabled = true });
        var withoutPolicy = await node.Cache.GetCacheEntryAsync<string>(key, null, Ct);

        withoutOption.Found.Should().BeFalse();
        withoutOption.Should().NotBeAssignableTo<IStaleMiss>();
        withoutPolicy.Found.Should().BeFalse();
        withoutPolicy.Should().NotBeAssignableTo<IStaleMiss>();
    }

    // A node with entry metadata enabled wrote the frame, and this provider has it disabled.
    [Fact]
    public async Task With_EntryMetadataEnabled_off_an_expired_frame_is_a_plain_miss_under_the_policy()
    {
        var writer = await _rig.NodeAsync();
        var node = await _rig.NodeAsync(metadata: false);
        var (_, key, _) = await StoreAsync(writer, "old", Now - TimeSpan.FromSeconds(5), Window);

        _rig.Log.Take();
        var plain = await node.Cache.GetCacheEntryAsync<string>(key, null, Ct);
        var plainLog = _rig.Log.Take();
        var entry = await StaleReadAsync<string>(node, key, Policy);
        var log = _rig.Log.Take();

        plain.Found.Should().BeFalse();
        entry.Found.Should().BeFalse();
        entry.Should().NotBeAssignableTo<IStaleMiss>();
        log.Should().Equal(plainLog, "the read under the policy is the first read alone, with no confirm read");
    }

    [Fact]
    public async Task A_stale_miss_is_not_filtered_by_the_readers_max_stale_age()
    {
        var node = await _rig.NodeAsync();
        var (_, key, _) = await StoreAsync(node, "old", Now - TimeSpan.FromSeconds(30), Window);
        var policy = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeDistributedMaxStaleAge = Window, FailSafeMaxStaleAge = TimeSpan.FromSeconds(1) };

        var entry = await StaleReadAsync<string>(node, key, policy);

        entry.Should().BeAssignableTo<IStaleMiss>().Subject.Kept.Value.Should().Be("old");
    }

    [Fact]
    public async Task A_stale_miss_is_bounded_by_the_key_ttl()
    {
        var node = await _rig.NodeAsync();
        var (_, key, _) = await StoreAsync(node, "old", Now + Hour, TimeSpan.FromSeconds(5));
        var sent = Now;

        var entry = await StaleReadAsync<string>(node, key, Policy);

        var miss = entry.Should().BeAssignableTo<IStaleMiss>().Subject;
        miss.Until.Should().BeAfter(sent).And.BeOnOrBefore(sent + TimeSpan.FromSeconds(5));
    }

    // Processing the reply late can only shorten Until.
    [Fact]
    public async Task A_confirm_read_that_is_processed_late_never_extends_Until()
    {
        var node = await _rig.NodeAsync();
        var (_, key, _) = await StoreAsync(node, "old", Now + Hour, TimeSpan.FromSeconds(10));
        var sent = Now;
        OnReply(node, 2, () => _rig.Manual.Advance(TimeSpan.FromSeconds(4)));

        var entry = await StaleReadAsync<string>(node, key, Policy);

        var miss = entry.Should().BeAssignableTo<IStaleMiss>().Subject;
        miss.Until.Should().BeOnOrBefore(sent + TimeSpan.FromSeconds(10), "ten seconds after the send");
        miss.Until.Should().BeOnOrBefore(Now + TimeSpan.FromSeconds(6), "six seconds after the reply");
    }

    [Fact]
    public async Task A_confirm_read_held_past_the_key_ttl_is_a_plain_miss()
    {
        var node = await _rig.NodeAsync();
        var (_, key, _) = await StoreAsync(node, "old", Now + Hour, TimeSpan.FromSeconds(10));
        OnReply(node, 2, () => _rig.Manual.Advance(TimeSpan.FromSeconds(11)));

        var entry = await StaleReadAsync<string>(node, key, Policy);

        entry.Found.Should().BeFalse();
        entry.Should().NotBeAssignableTo<IStaleMiss>();
    }

    // The key's TTL ends the frame. The test varies the UTC clock while the reply is held.
    [Theory]
    [InlineData(-10)]
    [InlineData(10)]
    [InlineData(0)]
    public async Task A_step_of_the_UTC_clock_during_the_confirm_read_never_extends_Until(int stepSeconds)
    {
        var node = await _rig.NodeAsync();
        var (_, key, _) = await StoreAsync(node, "old", Now + Hour, TimeSpan.FromSeconds(10));
        OnReply(node, 2, () => HoldAndStep(TimeSpan.FromSeconds(4), TimeSpan.FromSeconds(stepSeconds)));

        var entry = await StaleReadAsync<string>(node, key, Policy);

        entry.Should().BeAssignableTo<IStaleMiss>().Subject.Until.Should().BeOnOrBefore(Now + TimeSpan.FromSeconds(6));
    }

    [Theory]
    [InlineData(-10)]
    [InlineData(10)]
    [InlineData(0)]
    public async Task A_step_of_the_UTC_clock_with_a_hold_past_the_key_ttl_is_a_plain_miss(int stepSeconds)
    {
        var node = await _rig.NodeAsync();
        var (_, key, _) = await StoreAsync(node, "old", Now + Hour, TimeSpan.FromSeconds(10));
        OnReply(node, 2, () => HoldAndStep(TimeSpan.FromSeconds(11), TimeSpan.FromSeconds(stepSeconds)));

        var entry = await StaleReadAsync<string>(node, key, Policy);

        entry.Found.Should().BeFalse();
        entry.Should().NotBeAssignableTo<IStaleMiss>();
    }

    // The copy retains the monotonic bounds of its confirm read across changes to the UTC clock.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_stale_miss_carries_the_monotonic_bounds_of_its_confirm_read(bool utcHourBehind)
    {
        var node = await _rig.NodeAsync();
        var ttl = TimeSpan.FromSeconds(40);

        // The key's TTL ends the frame first: its logical expiration is 20 seconds ago, inside the 60 second window.
        var (_, key, _) = await StoreAsync(node, "old", Now - TimeSpan.FromSeconds(10), ttl);
        var sent = _rig.Manual.GetTimestamp();
        if (utcHourBehind)
        {
            OnReply(node, 2, () => _rig.Manual.StepUtc(-Hour));
        }

        var entry = await StaleReadAsync<string>(node, key, Policy);

        var miss = entry.Should().BeAssignableTo<IStaleMiss>().Subject;
        var observed = miss.Observed;
        observed.IsSet.Should().BeTrue();
        miss.Kept.Should().BeAssignableTo<ObservedEntry>("the copy is built with the bounds of its judgment");
        observed.KeptUntil.Should().BeLessThanOrEqualTo(sent + (ttl.Ticks * _rig.Manual.TimestampFrequency / TimeSpan.TicksPerSecond), "no later than the send plus the key's TTL");
        var age = observed.Age(_rig.Manual, _rig.Manual.GetTimestamp());
        age.Should().BeGreaterThanOrEqualTo(TimeSpan.FromSeconds(20), "the copy's age counts from its logical expiration, whatever the UTC clock read")
            .And.BeLessThan(Window, "the copy is inside its window");
    }

    [Fact]
    public async Task A_finite_frame_on_a_persisted_key_is_a_plain_miss()
    {
        var node = await _rig.NodeAsync();
        var (_, key, _) = await StoreAsync(node, "old", Now - TimeSpan.FromSeconds(5), null);

        var entry = await StaleReadAsync<string>(node, key, Policy);

        entry.Found.Should().BeFalse();
        entry.Should().NotBeAssignableTo<IStaleMiss>();
    }

    [Fact]
    public async Task The_stale_age_counts_from_the_logical_expiration_when_the_key_ttl_ended_it_first()
    {
        var node = await _rig.NodeAsync();
        var (_, key, _) = await StoreAsync(node, "old", Now + Hour, TimeSpan.FromSeconds(40));
        var sent = Now;

        var entry = await StaleReadAsync<string>(node, key, Policy);

        var miss = entry.Should().BeAssignableTo<IStaleMiss>().Subject;
        miss.LogicalExpiration.Should().BeOnOrBefore(sent - TimeSpan.FromSeconds(20), "the TTL crossed the window 20 seconds ago, or earlier");
        miss.Kept.Expiration.Should().Be(miss.LogicalExpiration);
        miss.Until.Should().BeOnOrBefore(sent + TimeSpan.FromSeconds(40));
    }

    [Fact]
    public async Task A_key_removed_between_the_first_read_and_the_confirm_read_is_a_plain_miss()
    {
        var node = await _rig.NodeAsync();
        var (id, key, raw) = await StoreAsync(node, "old", Now - TimeSpan.FromSeconds(5), Window);
        OnReply(node, 1, async () => (await Db.KeyDeleteAsync(raw)).Should().BeTrue());
        _rig.Log.Take();

        var entry = await StaleReadAsync<string>(node, key, Policy);

        entry.Found.Should().BeFalse();
        entry.Should().NotBeAssignableTo<IStaleMiss>();
        _rig.Log.Take().Count(c => c.Command == "EXEC").Should().Be(2, "the first read and the confirm read");
        (await _rig.ReadRawAsync(id)).Bytes.Should().BeNull();
    }

    [Fact]
    public async Task A_key_tombstoned_between_the_two_reads_is_a_plain_miss()
    {
        const int graceMilliseconds = 1000;
        var node = await _rig.NodeAsync(o => o.RemoveTombstone = TimeSpan.FromMilliseconds(graceMilliseconds));
        var (_, key, raw) = await StoreAsync(node, "old", Now - TimeSpan.FromSeconds(5), Window);
        var tombstone = TombstoneValue.Create(graceMilliseconds);
        RedisValue confirmedBytes = default;
        TimeSpan? confirmedTtl = null;
        OnReplies(node,
            async () => await Db.StringSetAsync(raw, tombstone),
            async () =>
            {
                confirmedBytes = await Db.StringGetAsync(raw);
                confirmedTtl = await Db.KeyTimeToLiveAsync(raw);
            });

        try
        {
            var entry = await StaleReadAsync<string>(node, key, Policy);

            entry.Found.Should().BeFalse();
            entry.Should().NotBeAssignableTo<IStaleMiss>();
            ((byte[]?)confirmedBytes).Should().Equal(tombstone, "those bytes were present during the master confirmation");
            confirmedTtl.Should().BeNull("the fixture controls when the tombstone goes away");
        }
        finally
        {
            await Db.KeyDeleteAsync(raw);
        }
    }

    [Fact]
    public async Task A_key_rewritten_between_the_two_reads_is_returned_as_a_hit()
    {
        var node = await _rig.NodeAsync();
        var (_, key, raw) = await StoreAsync(node, "old", Now - TimeSpan.FromSeconds(5), Window);
        OnReply(node, 1, async () => await Db.StringSetAsync(raw, EntryFrame.Write(Encode(node, "new"), Now + Long, Window, null), Long + Window));

        var entry = await StaleReadAsync<string>(node, key, Policy);

        entry.Found.Should().BeTrue();
        entry.Value.Should().Be("new");
        entry.Should().BeAssignableTo<ObservedEntry>();
    }

    [Fact]
    public async Task A_replacement_adopted_from_confirmation_expires_after_a_UTC_step_back()
    {
        var node = await _rig.NodeAsync();
        var (_, key, raw) = await StoreAsync(node, "old", Now - TimeSpan.FromSeconds(5), Window);
        var life = TimeSpan.FromSeconds(10);
        OnReply(node, 1, async () =>
            await Db.StringSetAsync(raw, EntryFrame.Write(Encode(node, "new"), Now + life, Window, null), life + Window));

        (await node.Layered.GetCacheEntryAsync<string>(key, Policy, Ct)).Value.Should().Be("new");
        await Db.KeyDeleteAsync(raw);
        _rig.Manual.StepUtc(-Hour);
        _rig.Manual.Advance(life + TimeSpan.FromSeconds(1));

        (await node.Layered.GetCacheEntryAsync<string>(key, Policy, Ct)).Found.Should().BeFalse();
    }

    [Fact]
    public async Task The_stale_aware_read_and_its_confirmation_are_tracked_once_with_the_final_verdict()
    {
        var telemetry = new RecordingTelemetryProvider();
        var node = await _rig.NodeAsync(o => o.KeyReadTelemetryEnabled = true, services: s => s.AddSingleton<ICachingTelemetryProvider>(telemetry));
        var (_, key, raw) = await StoreAsync(node, "old", Now - TimeSpan.FromSeconds(5), Window);
        OnReplies(node,
            async () =>
            {
                _rig.Manual.Advance(TimeSpan.FromSeconds(2));
                await Db.StringSetAsync(raw, EntryFrame.Write(Encode(node, "new"), Now + Long, Window, null), Long + Window);
            },
            () =>
            {
                _rig.Manual.Advance(TimeSpan.FromSeconds(3));
                return Task.CompletedTask;
            });

        (await StaleReadAsync<string>(node, key, Policy)).Found.Should().BeTrue();

        var reads = telemetry.Dependencies.Where(d => d.Data == raw.ToString())
            .Select(d => (d.Name, d.ResultCode, d.Duration));
        reads.Should().Equal(("GetCacheEntryInternalAsync", "Hit", TimeSpan.FromSeconds(5)));
        telemetry.Metrics.Where(m => m.Name.StartsWith("Caching.Stats.", StringComparison.Ordinal) && !m.Name.Contains(".SetAsync.", StringComparison.Ordinal))
            .Should().ContainSingle(m => m.Name.EndsWith(".GetCacheEntryInternalAsync.String", StringComparison.Ordinal) && m.Value == 5000)
            .And.HaveCount(1, "the confirm read is part of the one read");
    }

    [Fact]
    public async Task The_confirm_read_demands_the_master()
    {
        var scripts = fixture.SupportsEvalRo && fixture.ServerVersion.Major >= 7;
        var seeder = await _rig.NodeAsync();
        var node = await _rig.NodeAsync(o =>
        {
            o.ReadFrom = RedisReadFrom.Replica;
            o.ReadScriptsEnabled = scripts;
        });
        var (_, key, _) = await StoreAsync(seeder, "old", Now - TimeSpan.FromSeconds(5), Window);
        _rig.Log.Take();

        var entry = await StaleReadAsync<string>(node, key, Policy);

        entry.Should().BeAssignableTo<IStaleMiss>();
        var log = _rig.Log.Take();
        if (scripts)
        {
            log.Select(c => c.Command).Should().Equal("EVAL_RO", "EVAL_RO");
            log.Take(1).Should().OnlyContain(c => !c.Flags.HasFlag(CommandFlags.DemandMaster), "the first read may use a replica");
            log.TakeLast(1).Should().OnlyContain(c => c.Flags.HasFlag(CommandFlags.DemandMaster), "the confirm read is one script on the master");
        }
        else
        {
            log.Select(c => c.Command).TakeLast(4).Should().Equal("MULTI", "GET", "PTTL", "EXEC");
            log.TakeLast(3).Should().OnlyContain(c => c.Flags.HasFlag(CommandFlags.DemandMaster), "the confirm read is one transaction on the master");
        }
    }

    [Fact]
    public async Task A_batch_read_never_returns_a_stale_miss()
    {
        var node = await _rig.NodeAsync();
        var (_, key, _) = await StoreAsync(node, "old", Now - TimeSpan.FromSeconds(5), Window);

        var entries = await node.Cache.GetCacheEntriesAsync<string>([key], Policy, Ct);
        var values = await node.Cache.GetAsync<string>([key], Policy, Ct);

        entries.Should().ContainSingle().Which.Value.Found.Should().BeFalse();
        entries[0].Value.Should().NotBeAssignableTo<IStaleMiss>();
        values.Should().ContainSingle().Which.Value.Should().BeNull();
    }

    // The stored JSON is an object and the reader expects a nullable int.
    [Fact]
    public async Task A_copy_that_no_longer_deserializes_is_a_plain_miss()
    {
        var node = await _rig.NodeAsync();
        var (id, key, raw) = await StoreAsync(node, "old", Now - TimeSpan.FromSeconds(5), Window);
        await Db.StringSetAsync(raw, EntryFrame.Write(Encode(node, new Dictionary<string, int> { ["a"] = 1 }), Now - TimeSpan.FromSeconds(5), Window, null), Window);

        var entry = await StaleReadAsync<int?>(node, key, Policy);

        entry.Found.Should().BeFalse();
        entry.Should().NotBeAssignableTo<IStaleMiss>();
        (await _rig.ReadRawAsync(id)).Bytes.Should().NotBeNull("a stale copy is never removed by a read");
    }

    [Fact]
    public async Task GetAsync_still_answers_default()
    {
        var node = await _rig.NodeAsync();
        var (_, key, _) = await StoreAsync(node, "old", Now - TimeSpan.FromSeconds(5), Window);

        (await node.Cache.GetAsync<string>(key, Policy, Ct)).Should().BeNull();
    }

    // The same reads as a node with the option off sends, for a plain value and for an expired frame.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_read_under_a_policy_without_the_option_sends_what_it_sent_before(bool expired)
    {
        var node = await _rig.NodeAsync();
        var legacy = await _rig.NodeAsync(metadata: false);
        var (_, key, raw) = await StoreAsync(node, "old", Now - TimeSpan.FromSeconds(5), Window);
        if (!expired)
        {
            await Db.StringSetAsync(raw, Encode(node, "plain"), Long);
        }

        _rig.Log.Take();
        await legacy.Cache.GetCacheEntryAsync<string>(key, null, Ct);
        var before = _rig.Log.Take();
        await node.Cache.GetCacheEntryAsync<string>(key, null, Ct);
        var after = _rig.Log.Take();
        await StaleReadAsync<string>(node, key, new CachePolicy { FailSafeEnabled = true });
        var withPolicy = _rig.Log.Take();

        before.Should().NotBeEmpty();
        after.Should().Equal(before);
        withPolicy.Should().Equal(before);
    }

    /// <summary>The read of the adopting caller, the one that asks for the copy.</summary>
    private static async Task<ICacheEntry<T?>> StaleReadAsync<T>(FrameWriteRig.Node node, CacheKey key, CachePolicy policy) =>
        await ((IStaleCopyTier)node.Redis).GetCacheEntryOrStaleAsync<T>(key, policy, Ct);

    private static byte[] Encode<TValue>(FrameWriteRig.Node node, TValue value) => ((IByteCodecCache)node.Redis).Encode(value, null);

    /// <summary>Runs <paramref name="act"/> when the <paramref name="nth"/> anchored read of the node has its reply, before it is judged.</summary>
    private static void OnReply(FrameWriteRig.Node node, int nth, Func<Task> act)
    {
        var replies = 0;
        node.Redis.AfterAnchoredRead = () => ++replies == nth ? act() : Task.CompletedTask;
    }

    private static void OnReply(FrameWriteRig.Node node, int nth, Action act) =>
        OnReply(node, nth, () =>
        {
            act();
            return Task.CompletedTask;
        });

    private static void OnReplies(FrameWriteRig.Node node, Func<Task> afterFirst, Func<Task> afterSecond)
    {
        var replies = 0;
        node.Redis.AfterAnchoredRead = () => ++replies switch
        {
            1 => afterFirst(),
            2 => afterSecond(),
            _ => Task.CompletedTask,
        };
    }

    private Task HoldAndStep(TimeSpan hold, TimeSpan step)
    {
        _rig.Manual.Advance(hold);
        _rig.Manual.StepUtc(step);
        return Task.CompletedTask;
    }

    /// <summary>A key with a windowed frame whose frame expiration is <paramref name="expiration"/>, under <paramref name="ttl"/> (none: persisted).</summary>
    private async Task<(string Id, CacheKey Key, RedisKey Raw)> StoreAsync(FrameWriteRig.Node node, string value, DateTimeOffset expiration, TimeSpan? ttl, EntryValidators? validators = null)
    {
        var id = Guid.NewGuid().ToString("N");
        CacheKey key = $"{{s}}x:{id}";
        (await node.Cache.SetAsync(key, "seed", Long, null, Ct)).Should().BeTrue();
        var raw = _rig.Raw(id);
        (await Db.StringSetAsync(raw, EntryFrame.Write(Encode(node, value), expiration, Window, validators), ttl is { } life ? life : Expiration.Default)).Should().BeTrue();
        return (id, key, raw);
    }
}
