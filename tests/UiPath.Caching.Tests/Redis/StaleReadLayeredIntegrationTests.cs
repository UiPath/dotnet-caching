using System.Collections.Concurrent;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Locking;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Redis;

// Node a writes, node b reads; both are layered caches over Redis that hear each other on an in-process bus, which can hold node b's events back.
// Every clock is the rig's manual clock; a TTL in Redis counts on real time and is only bounded from above.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class StaleReadLayeredIntegrationTests(RedisContainerFixture fixture) : IAsyncDisposable
{
    private const string Served = "uipath.caching.fail_safe.served";
    private const string StaleReadEvent = "uipath.caching.fail_safe.stale_read";
    private const string Ignored = "ignores FailSafeAllowStaleReads";
    private static readonly TimeSpan Life = TimeSpan.FromSeconds(10);
    private static readonly CachePolicy FailSafe = FrameWriteRig.Windowed(distributed: Life);
    private static readonly CachePolicy StaleReads = Reads(TimeSpan.FromDays(1));

    private readonly FrameWriteRig _rig = new(fixture);
    private readonly HeldBus _bus = new();
    private readonly RecordingTelemetryProvider _telemetry = new();
    private readonly Warnings _warnings = new();

    public enum Read
    {
        Value,
        Entry,
    }

    public enum InnerCall
    {
        BatchGet,
        BatchEntries,
        BatchGetOrAdd,
        GetOrAdd,
        SetMany,
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask DisposeAsync()
    {
        _bus.Dispose();
        await _rig.DisposeAsync();
    }

    [Fact]
    public async Task A_cold_node_reads_the_expired_Redis_copy()
    {
        var (_, b, key) = await WrittenAsync();
        Expire();

        (await b.Cache.GetAsync<string>(key, StaleReads, Ct)).Should().Be("old");

        _telemetry.Events.Should().NotContain(e => e.Name == Served, "a fallback's event keeps its meaning");
        _telemetry.Events.Should().ContainSingle(e => e.Name == StaleReadEvent)
            .Which.Properties.Should().Contain("source", "redis");
    }

    [Fact]
    public async Task A_node_whose_local_entry_expired_reads_the_expired_Redis_copy()
    {
        var (_, b, key) = await WrittenAsync();
        (await b.Cache.GetAsync<string>(key, StaleReads, Ct)).Should().Be("old");
        b.Holds(key).Should().BeTrue();
        Expire();

        (await b.Cache.GetAsync<string>(key, StaleReads, Ct)).Should().Be("old");
    }

    [Fact]
    public async Task GetCacheEntryAsync_marks_it_stale_with_the_logical_expiration()
    {
        var expiration = _rig.Manual.GetUtcNow() + Life;
        var (_, b, key) = await WrittenAsync();
        Expire();

        var entry = await b.Cache.GetCacheEntryAsync<string>(key, StaleReads, Ct);

        entry.Found.Should().BeTrue();
        entry.IsStale.Should().BeTrue();
        entry.Value.Should().Be("old");
        entry.Expiration.Should().BeCloseTo(expiration, TimeSpan.FromMilliseconds(1), "the frame keeps whole milliseconds");
    }

    [Fact]
    public async Task A_key_removed_on_another_node_is_a_miss_before_the_peer_event_arrives()
    {
        var (a, b, key) = await WrittenAsync();
        (await b.Cache.GetAsync<string>(key, StaleReads, Ct)).Should().Be("old");
        b.Held = true;
        (await a.Cache.RemoveAsync<string>(key, Ct)).Should().BeTrue();
        Expire();

        (await b.Cache.GetAsync<string>(key, StaleReads, Ct)).Should().BeNull("the confirm read finds no copy on the master");
        (await b.Cache.GetCacheEntryAsync<string>(key, StaleReads, Ct)).Found.Should().BeFalse();
        b.Pending.Should().NotBeEmpty("the removal event is still held");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_live_local_entry_answers_a_removed_key_until_its_deadline_and_then_the_read_misses(bool option)
    {
        var policy = option ? StaleReads : FailSafe;
        var (a, b, key) = await WrittenAsync();
        (await b.Cache.GetAsync<string>(key, policy, Ct)).Should().Be("old");
        b.Held = true;
        (await a.Cache.RemoveAsync<string>(key, Ct)).Should().BeTrue();
        _rig.Log.Take();

        (await b.Cache.GetAsync<string>(key, policy, Ct)).Should().Be("old", "a live local entry answers until the event arrives, as today");
        var live = await b.Cache.GetCacheEntryAsync<string>(key, policy, Ct);
        live.IsStale.Should().BeFalse();
        RedisReads(_rig.Log.Take()).Should().BeEmpty("a local hit sends nothing");

        Expire();
        (await b.Cache.GetAsync<string>(key, policy, Ct)).Should().BeNull("past the local deadline the read asks the master, which holds nothing");
        RedisReads(_rig.Log.Take()).Should().NotBeEmpty();
    }

    [Fact]
    public async Task A_key_tombstoned_on_another_node_is_a_miss_before_the_peer_event_arrives()
    {
        var (a, b, key) = await WrittenAsync(o => o.RemoveTombstone = TimeSpan.FromSeconds(30));
        b.Held = true;
        (await a.Cache.RemoveAsync<string>(key, Ct)).Should().BeTrue();
        Expire();

        (await b.Cache.GetAsync<string>(key, StaleReads, Ct)).Should().BeNull();
        (await b.Cache.GetCacheEntryAsync<string>(key, StaleReads, Ct)).Found.Should().BeFalse();
    }

    [Fact]
    public async Task A_newer_value_written_on_another_node_is_returned_live()
    {
        var (a, b, key) = await WrittenAsync();
        Expire();
        (await a.Cache.SetAsync(key, "new", Life, StaleReads, Ct)).Should().BeTrue();

        var entry = await b.Cache.GetCacheEntryAsync<string>(key, StaleReads, Ct);

        entry.Value.Should().Be("new");
        entry.IsStale.Should().BeFalse();
    }

    [Fact]
    public async Task With_no_copy_on_the_master_the_nodes_own_kept_value_is_not_returned()
    {
        var b = await PeerAsync("b");
        CacheKey key = $"sr:{Guid.NewGuid():N}";
        (await b.Cache.SetAsync(key, "mine", Life, StaleReads, Ct)).Should().BeTrue();
        (await _rig.Db.KeyDeleteAsync(_rig.Raw(Id(key)))).Should().BeTrue();
        Expire();

        (await b.Cache.GetAsync<string>(key, StaleReads, Ct)).Should().BeNull("a stale read behind a Redis tier serves only the master's copy");
        (await b.Cache.GetCacheEntryAsync<string>(key, StaleReads, Ct)).Found.Should().BeFalse();
    }

    [Fact]
    public async Task A_failed_Redis_read_is_a_miss_also_with_a_kept_value()
    {
        var b = await PeerAsync("b");
        CacheKey key = $"sr:{Guid.NewGuid():N}";
        (await b.Cache.SetAsync(key, "mine", Life, StaleReads, Ct)).Should().BeTrue();
        Expire();
        b.Node.Redis.BeforeAnchoredRead = () => Task.FromException(new TimeoutException("the server did not answer"));

        (await b.Cache.GetAsync<string>(key, StaleReads, Ct)).Should().BeNull();
        (await b.Cache.GetCacheEntryAsync<string>(key, StaleReads, Ct)).Found.Should().BeFalse();
    }

    [Fact]
    public async Task A_stale_read_keeps_no_live_local_entry()
    {
        var (_, b, key) = await WrittenAsync();
        Expire();
        (await b.Cache.GetAsync<string>(key, StaleReads, Ct)).Should().Be("old");
        b.Holds(key).Should().BeFalse();
        _rig.Log.Take();

        (await b.Cache.GetAsync<string>(key, StaleReads, Ct)).Should().Be("old");

        RedisReads(_rig.Log.Take()).Should().NotBeEmpty("the next read asks Redis again");
    }

    [Fact]
    public async Task A_stale_read_starts_no_cooldown_and_runs_no_generator()
    {
        var (_, b, key) = await WrittenAsync();
        Expire();
        var generated = 0;
        (await b.Cache.GetAsync<string>(key, StaleReads, Ct)).Should().Be("old");
        generated.Should().Be(0);

        var value = await b.Cache.GetOrAddAsync<string>(key, _ => Task.FromResult<string?>("new-" + Interlocked.Increment(ref generated)), Life, StaleReads, Ct);

        value.Should().Be("new-1", "a cooldown would have answered the copy without the generator");
    }

    [Fact]
    public async Task A_stale_read_writes_nothing_and_announces_nothing()
    {
        var (_, b, key) = await WrittenAsync();
        var (before, ttlBefore) = await _rig.ReadRawAsync(Id(key));
        Expire();
        var published = _bus.Published.Count;
        _rig.Log.Take();

        (await b.Cache.GetAsync<string>(key, StaleReads, Ct)).Should().Be("old");
        (await b.Cache.GetCacheEntryAsync<string>(key, StaleReads, Ct)).IsStale.Should().BeTrue();
        await CachePeers.BackgroundSettled(b.Cache);

        _rig.Log.Take().Select(c => c.Command).Should().NotContain(["SET", "EVAL", "EVALSHA", "DEL", "PEXPIRE", "PEXPIREAT"]);
        var (after, ttlAfter) = await _rig.ReadRawAsync(Id(key));
        after.Should().Equal(before);
        ttlAfter.Should().BeLessThanOrEqualTo(ttlBefore!.Value, "nothing extended the key");
        _bus.Published.Count.Should().Be(published, "node a hears no event");
    }

    [Fact]
    public async Task A_joined_caller_with_a_shorter_max_stale_age_gets_a_miss()
    {
        var (_, b, key) = await WrittenAsync();
        _rig.Manual.Advance(Life + TimeSpan.FromSeconds(5));
        var gate = HoldFirstRead(b);

        var starter = b.Cache.GetAsync<string>(key, StaleReads, Ct).AsTask();
        var joiner = b.Cache.GetAsync<string>(key, Reads(TimeSpan.FromSeconds(2)), Ct).AsTask();
        gate.SetResult();

        (await starter).Should().Be("old");
        (await joiner).Should().BeNull("the copy is five seconds stale and the joined caller allows two");
    }

    [Fact]
    public async Task A_joined_caller_without_the_option_gets_a_miss()
    {
        var (_, b, key) = await WrittenAsync();
        Expire();
        var gate = HoldFirstRead(b);

        var starter = b.Cache.GetCacheEntryAsync<string>(key, StaleReads, Ct).AsTask();
        var joiner = b.Cache.GetCacheEntryAsync<string>(key, FailSafe, Ct).AsTask();
        gate.SetResult();

        (await starter).IsStale.Should().BeTrue();
        var joined = await joiner;
        joined.Found.Should().BeFalse();
        joined.IsStale.Should().BeFalse();
    }

    [Theory]
    [InlineData(Read.Value)]
    [InlineData(Read.Entry)]
    public async Task After_the_option_goes_off_an_adopted_copy_restores_no_stale_read(Read read)
    {
        var (_, b, key) = await WrittenAsync();
        Expire();
        (await ReadAsync(b, key, StaleReads, read)).Should().Be("old", "the stale read adopts the copy");

        var entry = await b.Cache.GetCacheEntryAsync<string>(key, FailSafe, Ct);
        (await b.Cache.GetAsync<string>(key, FailSafe, Ct)).Should().BeNull();
        entry.Found.Should().BeFalse();
        entry.IsStale.Should().BeFalse();

        (await b.Cache.GetOrAddAsync<string>(key, Failing, Life, FailSafe, Ct)).Should().Be("old", "the adopted copy still serves the fallback");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task After_FailSafeDistributedEnabled_goes_off_no_read_asks_for_a_stale_copy(bool keepsOption)
    {
        var (_, b, key) = await WrittenAsync();
        Expire();
        (await b.Cache.GetAsync<string>(key, StaleReads, Ct)).Should().Be("old");
        var changed = new CachePolicy { FailSafeEnabled = true, FailSafeAllowStaleReads = keepsOption ? true : null, DistributedExpiration = Life };
        var plain = new CachePolicy { FailSafeEnabled = true, DistributedExpiration = Life };
        var cold = await PeerAsync("c");
        _rig.Log.Take();
        (await cold.Cache.GetAsync<string>(key, plain, Ct)).Should().BeNull();
        var ordinary = RedisReads(_rig.Log.Take());

        (await b.Cache.GetAsync<string>(key, changed, Ct)).Should().BeNull();
        var log = RedisReads(_rig.Log.Take());
        (await b.Cache.GetCacheEntryAsync<string>(key, changed, Ct)).IsStale.Should().BeFalse();

        log.Should().Equal(ordinary, "the ordinary entry read, and no confirm read after it");
        _warnings.Messages.Count(m => m.Contains(Ignored, StringComparison.Ordinal)).Should().Be(keepsOption ? 1 : 0);
    }

    [Fact]
    public async Task An_active_cooldown_restores_no_stale_read()
    {
        var (_, b, key) = await WrittenAsync();
        Expire();
        var cooling = Reads(TimeSpan.FromDays(1), cooldown: TimeSpan.FromMinutes(5));
        (await b.Cache.GetOrAddAsync<string>(key, Failing, Life, cooling, Ct)).Should().Be("old", "the fallback adopts the copy and starts its cooldown");

        (await b.Cache.GetAsync<string>(key, FailSafe, Ct)).Should().BeNull("a plain read never reads a cooldown");
        _rig.Log.Take();
        var entry = await b.Cache.GetCacheEntryAsync<string>(key, cooling, Ct);

        entry.IsStale.Should().BeTrue();
        entry.Value.Should().Be("old");
        _rig.Log.Take().Should().Contain(c => c.Command == "EXEC" && c.Flags.HasFlag(CommandFlags.DemandMaster), "the stale read asked the master again");
    }

    [Fact]
    public async Task A_caller_that_joins_after_the_removal_event_gets_no_stale_value()
    {
        var (a, b, key) = await WrittenAsync();
        Expire();
        var replied = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        b.Node.Redis.AfterAnchoredRead = () =>
        {
            b.Node.Redis.AfterAnchoredRead = null;
            _rig.HoldExecReply = async reply =>
            {
                var result = await reply;
                replied.SetResult();
                await release.Task;
                return result;
            };
            return Task.CompletedTask;
        };

        // The confirm read has answered with the copy, and the cache has not seen the answer yet.
        var starter = b.Cache.GetCacheEntryAsync<string>(key, StaleReads, Ct).AsTask();
        await replied.Task;
        (await a.Cache.RemoveAsync<string>(key, Ct)).Should().BeTrue();
        await CachePeers.BackgroundSettled(b.Cache);
        var joiner = b.Cache.GetCacheEntryAsync<string>(key, StaleReads, Ct).AsTask();
        release.SetResult();

        (await joiner).Found.Should().BeFalse("the node heard the removal before this caller read");
        (await starter).Found.Should().BeFalse("the removal was heard while the shared read ran");
    }

    [Fact]
    public async Task A_subscription_gap_during_a_shared_read_still_serves_the_confirmed_copy()
    {
        var (_, b, key) = await WrittenAsync();
        Expire();
        var replied = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        b.Node.Redis.AfterAnchoredRead = () =>
        {
            b.Node.Redis.AfterAnchoredRead = null;
            _rig.HoldExecReply = async reply =>
            {
                var result = await reply;
                replied.SetResult();
                await release.Task;
                return result;
            };
            return Task.CompletedTask;
        };

        // The gap drops what the node keeps, but the copy was confirmed on the master and no change of the key was heard.
        var reader = b.Cache.GetCacheEntryAsync<string>(key, StaleReads, Ct).AsTask();
        await replied.Task;
        b.Subject.Invalidate(MissedEventsReason.SubscriptionGap);
        await CachePeers.BackgroundSettled(b.Cache);
        release.SetResult();

        var entry = await reader;
        entry.IsStale.Should().BeTrue();
        entry.Value.Should().Be("old");
    }

    [Fact]
    public async Task A_read_in_flight_keeps_the_policy_it_started_with()
    {
        var (_, b, key) = await WrittenAsync();
        Expire();
        var gate = HoldFirstRead(b);
        var withoutCopy = new CachePolicy { FailSafeEnabled = true, DistributedExpiration = Life };

        var started = b.Cache.GetCacheEntryAsync<string>(key, StaleReads, Ct).AsTask();
        var joined = b.Cache.GetCacheEntryAsync<string>(key, FailSafe, Ct).AsTask();
        var other = b.Cache.GetCacheEntryAsync<string>(key, withoutCopy, Ct).AsTask();
        (await other).Found.Should().BeFalse("a policy without the Redis copy takes the ordinary read in the other table");
        gate.SetResult();

        var first = await started;
        first.IsStale.Should().BeTrue();
        first.Value.Should().Be("old");
        (await joined).Found.Should().BeFalse();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_layered_read_under_the_option_sends_the_commands_of_distributed_fail_safe_alone(bool scripts)
    {
        void Scripts(RedisCacheOptions o) => o.ReadScriptsEnabled = scripts;
        var a = await PeerAsync("a", Scripts);
        var b = await PeerAsync("b", Scripts);
        var c = await PeerAsync("c", Scripts);
        CacheKey live = $"sr:{Guid.NewGuid():N}";
        CacheKey liveAlone = $"sr:{Guid.NewGuid():N}";
        (await a.Cache.SetAsync(live, "old", Life, StaleReads, Ct)).Should().BeTrue();
        (await a.Cache.SetAsync(liveAlone, "old", Life, StaleReads, Ct)).Should().BeTrue();

        _rig.Log.Take();
        (await c.Cache.GetAsync<string>(liveAlone, FailSafe, Ct)).Should().Be("old");
        var aloneLive = RedisReads(_rig.Log.Take());
        (await b.Cache.GetAsync<string>(live, StaleReads, Ct)).Should().Be("old");
        RedisReads(_rig.Log.Take()).Should().Equal(aloneLive, "a live inner hit sends what the distributed fail-safe policy alone sends");
        (await b.Cache.GetAsync<string>(live, StaleReads, Ct)).Should().Be("old");
        RedisReads(_rig.Log.Take()).Should().BeEmpty("a local hit sends nothing");

        CacheKey stale = $"sr:{Guid.NewGuid():N}";
        CacheKey staleAlone = $"sr:{Guid.NewGuid():N}";
        CacheKey crowd = $"sr:{Guid.NewGuid():N}";
        foreach (var key in new[] { stale, staleAlone, crowd })
        {
            (await a.Cache.SetAsync(key, "old", Life, StaleReads, Ct)).Should().BeTrue();
        }

        Expire();
        _rig.Log.Take();
        (await c.Cache.GetAsync<string>(staleAlone, FailSafe, Ct)).Should().BeNull();
        var aloneMiss = RedisReads(_rig.Log.Take());
        (await b.Cache.GetAsync<string>(stale, StaleReads, Ct)).Should().Be("old");
        var staleRead = RedisReads(_rig.Log.Take());
        staleRead.Should().Equal(aloneMiss, "a stale read sends the first read and the confirm read, as a miss under the distributed fail-safe policy alone");
        if (scripts && fixture.SupportsEvalRo && fixture.ServerVersion.Major >= 7)
        {
            staleRead.Should().Equal("EVAL_RO", "EVAL_RO");
        }
        else
        {
            staleRead.Should().Contain("EXEC");
        }

        var gate = HoldFirstRead(b);
        var readers = Enumerable.Range(0, 10).Select(_ => b.Cache.GetAsync<string>(crowd, StaleReads, Ct).AsTask()).ToArray();
        gate.SetResult();
        (await Task.WhenAll(readers)).Should().AllBe("old");
        RedisReads(_rig.Log.Take()).Should().Equal(staleRead, "ten concurrent readers share both reads");
    }

    [Fact]
    public async Task On_a_cache_without_peer_events_the_option_is_ignored_with_one_warning()
    {
        var (_, _, key) = await WrittenAsync();
        var deaf = await PeerAsync("deaf", hearsPeers: false);
        Expire();

        (await deaf.Cache.GetAsync<string>(key, StaleReads, Ct)).Should().BeNull();
        (await deaf.Cache.GetCacheEntryAsync<string>(key, StaleReads, Ct)).Found.Should().BeFalse();

        _warnings.Messages.Count(m => m.Contains(Ignored, StringComparison.Ordinal)).Should().Be(1);
    }

    [Theory]
    [InlineData(Read.Value)]
    [InlineData(Read.Entry)]
    public async Task With_EntryMetadataEnabled_off_the_option_is_ignored_with_one_warning(Read first)
    {
        var (_, _, key) = await WrittenAsync();
        var b = await PeerAsync("plain", metadata: false);
        Expire();
        var other = first == Read.Value ? Read.Entry : Read.Value;
        _rig.Log.Take();

        (await ReadAsync(b, key, StaleReads, first)).Should().BeNull();
        var log = _rig.Log.Take();
        (await ReadAsync(b, key, StaleReads, other)).Should().BeNull();
        (await b.Cache.GetCacheEntryAsync<string>(key, StaleReads, Ct)).IsStale.Should().BeFalse();

        log.Should().NotContain(c => c.Command == "EXEC" && c.Flags.HasFlag(CommandFlags.DemandMaster), "no confirm read");
        _warnings.Messages.Count(m => m.Contains(Ignored, StringComparison.Ordinal)).Should().Be(1, "one warning for both read forms together");
    }

    [Fact]
    public async Task A_policy_that_turned_fail_safe_off_reads_without_a_warning()
    {
        var (_, b, key) = await WrittenAsync();
        Expire();
        var off = new CachePolicy { FailSafeEnabled = false, FailSafeDistributedEnabled = true, FailSafeAllowStaleReads = true, DistributedExpiration = Life };

        (await b.Cache.GetAsync<string>(key, off, Ct)).Should().BeNull();
        (await b.Cache.GetCacheEntryAsync<string>(key, off, Ct)).Found.Should().BeFalse();
        _warnings.Messages.Should().NotContain(m => m.Contains(Ignored, StringComparison.Ordinal));

        var distributedOff = new CachePolicy { FailSafeEnabled = true, FailSafeAllowStaleReads = true, DistributedExpiration = Life };
        (await b.Cache.GetAsync<string>(key, distributedOff, Ct)).Should().BeNull();
        _warnings.Messages.Count(m => m.Contains(Ignored, StringComparison.Ordinal)).Should().Be(1);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_expired_copy_that_is_not_served_reaches_the_caller_as_a_plain_miss(bool option)
    {
        var (_, b, key) = await WrittenAsync();
        Expire();
        var policy = option ? Reads(TimeSpan.FromMilliseconds(500)) : FailSafe;

        var entry = await b.Cache.GetCacheEntryAsync<string>(key, policy, Ct);

        entry.Found.Should().BeFalse();
        entry.Should().NotBeAssignableTo<IStaleMiss>("the copy stays inside the cache");
    }

    [Fact]
    public async Task A_layered_cache_on_another_clock_never_returns_the_expired_copy()
    {
        var (_, _, key) = await WrittenAsync();
        var other = new ManualTimeProvider(_rig.Manual.GetUtcNow());
        var b = await PeerAsync("skewed", clock: other);
        Expire();
        other.Advance(Life + TimeSpan.FromSeconds(1));

        (await b.Cache.GetAsync<string>(key, StaleReads, Ct)).Should().BeNull("the copy's monotonic bounds come from another clock");
        (await b.Cache.GetCacheEntryAsync<string>(key, StaleReads, Ct)).IsStale.Should().BeFalse();
        _warnings.Messages.Count(m => m.Contains(Ignored, StringComparison.Ordinal)).Should().Be(1);
    }

    [Theory]
    [InlineData(Read.Value)]
    [InlineData(Read.Entry)]
    public async Task A_layered_cache_on_another_clock_keeps_no_copy_from_a_read_that_allows_stale_values(Read read)
    {
        var (_, _, key) = await WrittenAsync();
        var other = new ManualTimeProvider(_rig.Manual.GetUtcNow());
        var b = await PeerAsync("skewed", clock: other);
        Expire();
        other.Advance(Life + TimeSpan.FromSeconds(1));
        (await ReadAsync(b, key, StaleReads, read)).Should().BeNull();

        // With the copy gone from Redis, only a value the read kept could answer the failed generation.
        (await _rig.Db.KeyDeleteAsync(_rig.Raw(Id(key)))).Should().BeTrue();
        var fallback = () => b.Cache.GetOrAddAsync<string>(key, Failing, Life, StaleReads, Ct).AsTask();

        await fallback.Should().ThrowAsync<InvalidOperationException>("bounds measured on another clock are never kept");
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task The_peer_refresh_never_keeps_an_expired_copy_as_a_live_entry(int count)
    {
        var a = await PeerAsync("a");
        var b = await PeerAsync("b");
        var keys = Enumerable.Range(0, count).Select(_ => (CacheKey)$"sr:{Guid.NewGuid():N}").ToArray();
        var published = _bus.Published.Count;
        if (count == 1)
        {
            (await a.Cache.SetAsync(keys[0], "old", Life, StaleReads, Ct)).Should().BeTrue();
        }
        else
        {
            (await a.Cache.SetAsync([.. keys.Select(k => KeyValuePair.Create<CacheKey, string?>(k, "old"))], Life, StaleReads, Ct)).Should().BeTrue();
        }

        var events = _bus.Published.Skip(published).ToArray();
        foreach (var key in keys)
        {
            (await b.Cache.GetAsync<string>(key, StaleReads, Ct)).Should().Be("old");
            (await b.Cache.GetAsync<string>(key, StaleReads, Ct)).Should().Be("old", "a second read marks the entry for a peer refresh");
            await StoreExpiredAsync(a, key, "expired");
        }

        foreach (var @event in events)
        {
            _bus.Deliver(b, @event);
        }

        await CachePeers.BackgroundSettled(b.Cache);
        await RunTables.RefreshesSettledAsync(b.Cache);

        foreach (var key in keys)
        {
            b.Holds(key).Should().BeFalse("the refresh read an expired frame, which is no live entry");
            (await b.Cache.GetCacheEntryAsync<string>(key, FailSafe, Ct)).Found.Should().BeFalse();
        }
    }

    [Theory]
    [InlineData(InnerCall.BatchGet)]
    [InlineData(InnerCall.BatchEntries)]
    [InlineData(InnerCall.BatchGetOrAdd)]
    [InlineData(InnerCall.GetOrAdd)]
    [InlineData(InnerCall.SetMany)]
    public async Task No_inner_call_that_keeps_its_policy_answers_a_stale_entry(InnerCall call)
    {
        var a = await PeerAsync("a");
        var b = await PeerAsync("b");
        CacheKey[] keys = [$"sr:{Guid.NewGuid():N}", $"sr:{Guid.NewGuid():N}"];
        foreach (var key in keys)
        {
            (await a.Cache.SetAsync(key, "seed", TimeSpan.FromMinutes(5), FailSafe, Ct)).Should().BeTrue();
            await StoreExpiredAsync(a, key, "old");
        }

        switch (call)
        {
            case InnerCall.BatchGet:
                (await b.Cache.GetAsync<string>(keys, StaleReads, Ct)).Select(e => e.Value).Should().AllBeEquivalentTo((string?)null);
                break;
            case InnerCall.BatchEntries:
                (await b.Cache.GetCacheEntriesAsync<string>(keys, StaleReads, Ct)).Should().AllSatisfy(e =>
                {
                    e.Value.Found.Should().BeFalse();
                    e.Value.IsStale.Should().BeFalse();
                });
                break;
            case InnerCall.BatchGetOrAdd:
                var generated = await b.Cache.GetOrAddAsync<string, CacheKey>([.. keys.Select(k => KeyValuePair.Create(k, k))], static (states, _) => Task.FromResult(states.Select(s => KeyValuePair.Create(s, (string?)"new")).ToArray()), Life, StaleReads, Ct);
                generated.Select(g => g.Value).Should().AllBe("new");
                break;
            case InnerCall.GetOrAdd:
                (await b.Cache.GetOrAddAsync<string>(keys[0], _ => Task.FromResult<string?>("new"), Life, StaleReads, Ct)).Should().Be("new");
                (await b.Cache.GetOrAddAsync<string>(keys[1], _ => Task.FromResult<string?>("new"), Life, StaleReads, Ct)).Should().Be("new");
                break;
            default:
                (await b.Cache.SetAsync([.. keys.Select(k => KeyValuePair.Create<CacheKey, string?>(k, "new"))], Life, StaleReads, Ct)).Should().BeTrue();
                break;
        }

        await CachePeers.BackgroundSettled(b.Cache);
        foreach (var key in keys)
        {
            if (b.Local!.TryGetValue(key.Name, out var held))
            {
                ((UiPath.Caching.ICacheEntry)held!).Value.Should().NotBe("old", "no expired value became a live local entry");
            }
        }
    }

    [Fact]
    public async Task A_hash_read_under_the_option_answers_as_without_it()
    {
        var node = await NodeAsync();
        var hash = node.Factory.CreateHashCache(KnownCacheProviderNames.InMemoryRedis);
        CacheKey key = $"sr:{Guid.NewGuid():N}";
        (await hash.SetAsync<string>(key, new Dictionary<string, string?> { ["f"] = "v" }, Life, FailSafe, Ct)).Should().BeTrue();
        (await _rig.Db.KeyDeleteAsync(_rig.Raw(Id(key)))).Should().BeTrue();
        Expire();

        (await hash.GetAsync<string>(key, StaleReads, Ct)).Should().BeNullOrEmpty();
        (await hash.GetItemAsync<string>(key, "f", StaleReads, Ct)).Should().BeNull();
    }

    private static CachePolicy Reads(TimeSpan maxStaleAge, TimeSpan? cooldown = null) => new()
    {
        FailSafeEnabled = true,
        FailSafeDistributedEnabled = true,
        FailSafeDistributedMaxStaleAge = FrameWriteRig.Window,
        FailSafeAllowStaleReads = true,
        FailSafeMaxStaleAge = maxStaleAge,
        FailSafeCooldown = cooldown,
        DistributedExpiration = Life,
    };

    private static Task<string?> Failing(CancellationToken token) => Task.FromException<string?>(new InvalidOperationException("down"));

    private static string Id(CacheKey key) => key.Name[(key.Name.IndexOf(':') + 1)..];

    /// <summary>The commands that read a value: the event bus is in process, so the log holds only cache commands.</summary>
    private static List<string> RedisReads(List<(string Command, CommandFlags Flags)> log) =>
        [.. log.Select(c => c.Command).Where(c => c is "GET" or "PTTL" or "MULTI" or "EXEC" or "EVAL" or "EVALSHA" or "EVAL_RO" or "EVALSHA_RO")];

    private static async Task<string?> ReadAsync(Peer node, CacheKey key, CachePolicy policy, Read read)
    {
        if (read == Read.Value)
        {
            return await node.Cache.GetAsync<string>(key, policy, Ct);
        }

        var entry = await node.Cache.GetCacheEntryAsync<string>(key, policy, Ct);
        return entry.Found ? entry.Value : null;
    }

    /// <summary>Holds the next anchored read of <paramref name="node"/>, so callers that come meanwhile join it.</summary>
    private static TaskCompletionSource HoldFirstRead(Peer node)
    {
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        node.Node.Redis.BeforeAnchoredRead = () =>
        {
            node.Node.Redis.BeforeAnchoredRead = null;
            return gate.Task;
        };
        return gate;
    }

    /// <summary>Moves every clock past the frame's logical expiration and every local deadline, inside the writer's window.</summary>
    private void Expire() => _rig.Manual.Advance(Life + TimeSpan.FromSeconds(1));

    /// <summary>Replaces the key's Redis value with a windowed frame of <paramref name="value"/> that expired one second ago.</summary>
    private async Task StoreExpiredAsync(Peer writer, CacheKey key, string value)
    {
        var node = writer.Node;
        var inner = ((IByteCodecCache)node.Redis).Encode(value, null);
        var frame = EntryFrame.Write(inner, _rig.Manual.GetUtcNow() - TimeSpan.FromSeconds(1), FrameWriteRig.Window, null);
        (await _rig.Db.StringSetAsync(_rig.Raw(Id(key)), frame, FrameWriteRig.Window)).Should().BeTrue();
    }

    private Task<FrameWriteRig.Node> NodeAsync(Action<RedisCacheOptions>? configure = null, bool metadata = true) =>
        _rig.NodeAsync(configure, metadata: metadata);

    private async Task<Peer> PeerAsync(string name, Action<RedisCacheOptions>? configure = null, bool metadata = true, bool hearsPeers = true, TimeProvider? clock = null)
    {
        var node = await NodeAsync(configure, metadata);
        return _bus.Add(name, node, clock ?? _rig.Clock, _telemetry, _warnings, hearsPeers);
    }

    /// <summary>Node a writes "old" under the option, so Redis holds a windowed frame; node b is cold.</summary>
    private async Task<(Peer A, Peer B, CacheKey Key)> WrittenAsync(Action<RedisCacheOptions>? configure = null)
    {
        var a = await PeerAsync("a", configure);
        var b = await PeerAsync("b", configure);
        CacheKey key = $"sr:{Guid.NewGuid():N}";
        (await a.Cache.SetAsync(key, "old", Life, StaleReads, Ct)).Should().BeTrue();
        return (a, b, key);
    }

    /// <summary>A layered cache over one rig node's Redis tier, on the bus.</summary>
    internal sealed class Peer : IDisposable
    {
        public Peer(string name, FrameWriteRig.Node node, TimeProvider clock, HeldBus bus, ICachingTelemetryProvider telemetry, ILogger logger, bool hearsPeers)
        {
            Node = node;
            var options = new InMemoryRedisCacheOptions { LocalMaxExpiration = TimeSpan.FromHours(1), CacheNullValues = true };
            var cacheOptions = new CacheOptions { KeyNamespace = "test", ConnectionMonitorEnabled = true, SourceUri = new Uri($"urn:node:{name}") };
            var events = new CacheEventFactory(Options.Create(cacheOptions));
            var tokens = new ChangeTokenFactory<byte[]>(Options.Create(cacheOptions), new SystemJsonByteSerializerProxy(), NullLoggerFactory.Instance, Substitute.For<ICachingTelemetryProvider>());
            ITopicFactory topics = NullTopicFactory.Instance;
            if (hearsPeers)
            {
                var topic = new PeerTopic(this, bus);
                var provider = Substitute.For<ITopicProvider>();
                provider.Enabled.Returns(true);
                provider.Create(Arg.Any<TopicKey>()).Returns(topic);
                var factory = Substitute.For<ITopicFactory>();
                factory.Get(Arg.Any<string?>()).Returns(provider);
                topics = factory;
            }

            Cache = new MultilayerCache(
                KnownCacheProviderNames.InMemoryRedis,
                node.Redis,
                new Memory(this, clock),
                tokens,
                topics,
                events,
                telemetry,
                options,
                options,
                cacheOptions,
                NullDistributedLock.Instance,
                ((CacheFactory)node.Factory).PolicyFactory!,
                clock,
                logger);
        }

        public FrameWriteRig.Node Node { get; }

        public MultilayerCache Cache { get; }

        public KeyedSubject<ICacheEvent> Subject { get; } = new(NullLogger.Instance);

        /// <summary>While set, events for this node wait in <see cref="Pending"/>.</summary>
        public bool Held { get; set; }

        public ConcurrentQueue<ICacheEvent> Pending { get; } = new();

        public IMemoryCache? Local { get; private set; }

        public bool Holds(CacheKey key) => Local is { } local && local.TryGetValue(key.Name, out _);

        public void Receive(ICacheEvent @event)
        {
            if (Held)
            {
                Pending.Enqueue(@event);
                return;
            }

            Subject.OnNext(@event);
        }

        public void Dispose()
        {
            Cache.Dispose();
            Subject.Dispose();
        }

        private sealed class Memory(Peer peer, TimeProvider clock) : IMemoryCacheFactory
        {
            private readonly MemoryCacheFactory _inner = new(clock, NullLoggerFactory.Instance);

            public IMemoryCache Get(IMemoryCacheOptions memoryOptions) => peer.Local = _inner.Get(memoryOptions);
        }
    }

    /// <summary>Carries each published event to every peer as the wire does, encoded and decoded, and keeps what was published.</summary>
    internal sealed class HeldBus : IDisposable
    {
        private readonly List<Peer> _peers = [];
        private readonly CacheEventFormatter _formatter = new();

        public ConcurrentQueue<ICacheEvent> Published { get; } = new();

        public Peer Add(string name, FrameWriteRig.Node node, TimeProvider clock, ICachingTelemetryProvider telemetry, ILoggerProvider logs, bool hearsPeers)
        {
            var peer = new Peer(name, node, clock, this, telemetry, logs.CreateLogger(name), hearsPeers);
            lock (_peers)
            {
                _peers.Add(peer);
            }

            return peer;
        }

        public void Deliver(Peer to, ICacheEvent @event) => to.Subject.OnNext(_formatter.Decode(_formatter.Encode(@event))!);

        public ValueTask<bool> PublishAsync(ICacheEvent @event)
        {
            Published.Enqueue(@event);
            Peer[] peers;
            lock (_peers)
            {
                peers = [.. _peers];
            }

            foreach (var peer in peers)
            {
                peer.Receive(_formatter.Decode(_formatter.Encode(@event))!);
            }

            return new ValueTask<bool>(true);
        }

        public void Dispose()
        {
            lock (_peers)
            {
                foreach (var peer in _peers)
                {
                    peer.Dispose();
                }
            }
        }
    }

    private sealed class PeerTopic(Peer peer, HeldBus bus) : ITopic<ICacheEvent>
    {
        public TopicKey TopicKey { get; } = new("topic");

        public EventHandler? OnDisposed { get; set; }

        public IDisposable Subscribe(IObserver<ICacheEvent> observer) => peer.Subject.Subscribe(observer);

        public ValueTask<bool> PublishAsync(ICacheEvent @event, CancellationToken token = default) => bus.PublishAsync(@event);

        public void Dispose()
        {
        }
    }

    /// <summary>Keeps the warnings every cache logs.</summary>
    private sealed class Warnings : ILoggerProvider, ILogger
    {
        private readonly ConcurrentQueue<string> _messages = new();

        public IReadOnlyCollection<string> Messages => _messages;

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel >= LogLevel.Warning)
            {
                _messages.Enqueue(formatter(state, exception));
            }
        }

        public void Dispose()
        {
        }
    }
}
