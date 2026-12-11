#pragma warning disable CA2012 // NSubstitute setups call the ValueTask-returning members without consuming the result.
using System.Collections.Concurrent;
using System.Reflection;
using Microsoft.Extensions.Caching.Memory;
using UiPath.Caching.Broadcast;
using UiPath.Caching.Locking;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests;

/// <summary><see cref="GeneratedValue{T}.Storage"/> on multilayer caches: a memory-only value stays on this node, and a value with no storage is kept nowhere.</summary>
public sealed class GeneratedStorageTests : IDisposable
{
    private const string Generated = "g";
    private const string Written = "w";
    private const string Kept = "v1";

    private static readonly string[] InnerWriteNames = ["SetAsync", "TryFillAsync", "TryAddAsync", "TryFillAfterAsync", "SetIfChangedAsync", "WriteIfStampAsync"];
    private static readonly CacheKey Key = new("k");
    private static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan GeneratorTimeout = TimeSpan.FromSeconds(2);
    private static readonly CachePolicy FailSafe = new() { FailSafeEnabled = true, FailSafeMaxStaleAge = TimeSpan.FromHours(1), FailSafeCooldown = TimeSpan.Zero };
    private static readonly CachePolicy LateStore = new() { FailSafeEnabled = true, FailSafeMaxStaleAge = TimeSpan.FromHours(1), FailSafeCooldown = TimeSpan.Zero, FailSafeTimeout = GeneratorTimeout };

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
    private readonly ICache _inner = RedisLikeTier.For<ICache, IAnchoredTier>();
    private readonly ITopic<ICacheEvent> _topic = Substitute.For<ITopic<ICacheEvent>>();
    private readonly RecordingTelemetryProvider _telemetry = new();
    private readonly ConcurrentQueue<ICacheEntry<string?>> _reads = new();
    private readonly MultilayerCache _cache;
    private int _generatorCalls;

    public GeneratedStorageTests()
    {
        _inner.GetCacheEntryAsync<string>(Arg.Any<CacheKey>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(_ => new ValueTask<ICacheEntry<string?>>(_reads.TryDequeue(out var read) ? read : new TestCacheEntry<string?> { Expiration = DateTimeOffset.MinValue }));
        _inner.TryFillAsync<string>(Arg.Any<CacheKey>(), Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(new FillResult<string>(FillOutcome.Added, null));
        _inner.SetAsync(Arg.Any<CacheKey>(), Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns(true);
        var anchored = (IAnchoredTier)_inner;
        anchored.TryFillAsync<string>(Arg.Any<CacheKey>(), Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<WriteAnchor>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(new FillResult<string>(FillOutcome.Added, null));
        anchored.TryFillAfterAsync<string>(Arg.Any<CacheKey>(), Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<WriteAnchor>(), Arg.Any<TimeSpan>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(new FillResult<string>(FillOutcome.Added, null));
        anchored.SetAsync(Arg.Any<CacheKey>(), Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<WriteAnchor>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>()).Returns(true);
        _topic.PublishAsync(Arg.Any<ICacheEvent>(), Arg.Any<CancellationToken>()).Returns(true);
        _cache = Build(new InMemoryCacheOptions());
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_memory_only_value_is_kept_locally_and_not_written_to_the_inner_tier()
    {
        (await _cache.GetOrAddWithExpirationAsync<string>(Key, Producing(GeneratedStorage.MemoryOnly), policy: null, Ct)).Should().Be(Generated);
        (await _cache.GetOrAddWithExpirationAsync<string>(Key, Producing(GeneratedStorage.MemoryOnly), policy: null, Ct)).Should().Be(Generated);

        _generatorCalls.Should().Be(1, "the second call hit the local copy");
        InnerWrites().Should().Be(0);
        Publishes().Should().Be(0);
    }

    [Fact]
    public async Task A_memory_only_value_lives_for_its_own_expiration()
    {
        var expiring = Producing(GeneratedStorage.MemoryOnly, TimeSpan.FromSeconds(30));
        await _cache.GetOrAddWithExpirationAsync<string>(Key, expiring, policy: null, Ct);

        _clock.Advance(TimeSpan.FromSeconds(29));
        await _cache.GetOrAddWithExpirationAsync<string>(Key, expiring, policy: null, Ct);
        _generatorCalls.Should().Be(1, "the value is kept until its own expiration");

        _clock.Advance(TimeSpan.FromSeconds(2));
        await _cache.GetOrAddWithExpirationAsync<string>(Key, expiring, policy: null, Ct);
        _generatorCalls.Should().Be(2, "and not past it");
    }

    [Fact]
    public async Task A_value_with_no_storage_is_returned_and_kept_nowhere()
    {
        (await _cache.GetOrAddWithExpirationAsync<string>(Key, Producing(GeneratedStorage.None), policy: null, Ct)).Should().Be(Generated);
        (await _cache.GetOrAddWithExpirationAsync<string>(Key, Producing(GeneratedStorage.None), policy: null, Ct)).Should().Be(Generated);

        _generatorCalls.Should().Be(2);
        InnerWrites().Should().Be(0);
        Publishes().Should().Be(0);
        (await _cache.GetAsync<string>(Key, policy: null, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task By_default_the_value_is_written_to_both_tiers()
    {
        await _cache.GetOrAddWithExpirationAsync<string>(Key, Producing(GeneratedStorage.Both), policy: null, Ct);

        InnerWrites().Should().Be(1);
    }

    [Fact]
    public async Task A_memory_only_value_does_not_cover_a_write_made_while_it_was_generated()
    {
        var (started, release) = Gate();
        var pending = _cache.GetOrAddWithExpirationAsync<string>(Key, _ => { started.SetResult(); return release.Task; }, policy: null, Ct).AsTask();
        await started.Task;
        await _cache.SetAsync(Key, Written, Lifetime, policy: null, Ct);

        release.SetResult(new GeneratedValue<string>(Generated, _clock.GetUtcNow() + Lifetime) { Storage = GeneratedStorage.MemoryOnly });

        (await pending).Should().Be(Generated, "the caller gets its generator's answer");
        (await _cache.GetAsync<string>(Key, policy: null, Ct)).Should().Be(Written, "the write made meanwhile stays");
    }

    [Fact]
    public async Task A_memory_only_value_does_not_cover_a_value_this_node_read_while_it_was_generated()
    {
        var (started, release) = Gate();
        var pending = _cache.GetOrAddWithExpirationAsync<string>(Key, _ => { started.SetResult(); return release.Task; }, policy: null, Ct).AsTask();
        await started.Task;
        _reads.Enqueue(new TestCacheEntry<string?> { Value = Written, Expiration = _clock.GetUtcNow() + Lifetime, Found = true });
        (await _cache.GetAsync<string>(Key, policy: null, Ct)).Should().Be(Written);

        release.SetResult(new GeneratedValue<string>(Generated, _clock.GetUtcNow() + Lifetime) { Storage = GeneratedStorage.MemoryOnly });

        (await pending).Should().Be(Generated);
        (await _cache.GetAsync<string>(Key, policy: null, Ct)).Should().Be(Written, "the stored value read after the miss is not replaced by a value no tier arbitrated");
    }

    [Fact]
    public async Task A_value_with_no_storage_leaves_the_kept_value_for_fail_safe()
    {
        await WarmAndExpireAsync(FailSafe);
        await _cache.GetOrAddWithExpirationAsync<string>(Key, Producing(GeneratedStorage.None), FailSafe, Ct);

        (await _cache.GetOrAddWithExpirationAsync<string>(Key, Throwing, FailSafe, Ct)).Should().Be(Kept);
    }

    [Fact]
    public async Task A_value_with_no_storage_that_skips_fail_safe_drops_the_kept_value()
    {
        await WarmAndExpireAsync(FailSafe);
        await _cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(new GeneratedValue<string>(Generated) { Storage = GeneratedStorage.None, SkipFailSafe = true }), FailSafe, Ct);

        var act = async () => await _cache.GetOrAddWithExpirationAsync<string>(Key, Throwing, FailSafe, Ct);

        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task A_memory_only_value_becomes_the_kept_value_for_fail_safe()
    {
        (await _cache.GetOrAddWithExpirationAsync<string>(Key, Producing(GeneratedStorage.MemoryOnly), FailSafe, Ct)).Should().Be(Generated);
        _clock.Advance(Lifetime * 2);

        (await _cache.GetOrAddWithExpirationAsync<string>(Key, Throwing, FailSafe, Ct)).Should().Be(Generated);
    }

    [Fact]
    public async Task A_memory_only_value_that_skips_fail_safe_drops_the_kept_value_and_is_not_kept_for_it()
    {
        await WarmAndExpireAsync(FailSafe);
        var skipping = new GeneratedValue<string>(Generated, _clock.GetUtcNow() + Lifetime) { Storage = GeneratedStorage.MemoryOnly, SkipFailSafe = true };
        (await _cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(skipping), FailSafe, Ct)).Should().Be(Generated);
        _clock.Advance(Lifetime * 2);

        var act = async () => await _cache.GetOrAddWithExpirationAsync<string>(Key, Throwing, FailSafe, Ct);

        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task A_memory_only_null_that_is_not_cached_drops_the_kept_value()
    {
        await WarmAndExpireAsync(FailSafe);
        (await _cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(new GeneratedValue<string>(null) { Storage = GeneratedStorage.MemoryOnly }), FailSafe, Ct)).Should().BeNull();

        var act = async () => await _cache.GetOrAddWithExpirationAsync<string>(Key, Throwing, FailSafe, Ct);

        await act.Should().ThrowAsync<InvalidOperationException>("the source's newer answer was no value");
    }

    [Theory]
    [InlineData(true, 1)]
    [InlineData(false, 2)]
    public async Task A_memory_only_null_is_kept_only_when_nulls_are_cached(bool cacheNulls, int generatorCalls)
    {
        using var cache = Build(new InMemoryCacheOptions { CacheNullValues = cacheNulls });
        var producingNull = Counted(new GeneratedValue<string>(null, _clock.GetUtcNow() + Lifetime) { Storage = GeneratedStorage.MemoryOnly });

        await cache.GetOrAddWithExpirationAsync<string>(Key, producingNull, policy: null, Ct);
        await cache.GetOrAddWithExpirationAsync<string>(Key, producingNull, policy: null, Ct);

        _generatorCalls.Should().Be(generatorCalls);
        InnerWrites().Should().Be(0);
    }

    [Theory]
    [InlineData(GeneratedStorage.MemoryOnly, 1)]
    [InlineData(GeneratedStorage.None, 2)]
    public async Task A_late_store_after_the_fail_safe_timeout_follows_the_storage(GeneratedStorage storage, int generatorCalls)
    {
        await WarmAndExpireAsync(LateStore);
        var writes = InnerWrites();
        var publishes = Publishes();
        var release = new TaskCompletionSource<GeneratedValue<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var pending = _cache.GetOrAddWithExpirationAsync<string>(Key, _ => { Interlocked.Increment(ref _generatorCalls); return release.Task; }, LateStore, Ct).AsTask();
        await _clock.WhenTimerAsync(() => _clock.HasTimerDueIn(GeneratorTimeout));
        _clock.Advance(GeneratorTimeout);
        (await pending).Should().Be(Kept);

        release.SetResult(new GeneratedValue<string>(Generated, _clock.GetUtcNow() + Lifetime) { Storage = storage });
        await LateSettledAsync();

        InnerWrites().Should().Be(writes, "a late value that asks for less than both tiers writes nothing to the inner tier");
        Publishes().Should().Be(publishes, "and tells no peer");
        (await _cache.GetOrAddWithExpirationAsync<string>(Key, Producing(storage), LateStore, Ct)).Should().Be(Generated);
        _generatorCalls.Should().Be(generatorCalls, "a late memory-only value is kept locally, one with no storage is not");
    }

    [Fact]
    public async Task A_late_store_of_a_value_for_both_tiers_tells_the_peers()
    {
        await WarmAndExpireAsync(LateStore);
        var publishes = Publishes();
        var release = new TaskCompletionSource<GeneratedValue<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var pending = _cache.GetOrAddWithExpirationAsync<string>(Key, _ => release.Task, LateStore, Ct).AsTask();
        await _clock.WhenTimerAsync(() => _clock.HasTimerDueIn(GeneratorTimeout));
        _clock.Advance(GeneratorTimeout);
        (await pending).Should().Be(Kept);

        release.SetResult(new GeneratedValue<string>(Generated, _clock.GetUtcNow() + Lifetime));
        await LateSettledAsync();

        Publishes().Should().BeGreaterThan(publishes, "the late store is where a value for both tiers announces itself");
    }

    [Theory]
    [InlineData(GeneratedStorage.MemoryOnly, 1)]
    [InlineData(GeneratedStorage.None, 2)]
    public async Task An_anchored_tier_follows_the_storage(GeneratedStorage storage, int generatorCalls)
    {
        ((IAnchoredTier)_inner).TakesAnchor.Returns(true);

        (await _cache.GetOrAddWithExpirationAsync<string>(Key, Producing(storage), policy: null, Ct)).Should().Be(Generated);
        (await _cache.GetOrAddWithExpirationAsync<string>(Key, Producing(storage), policy: null, Ct)).Should().Be(Generated);

        _generatorCalls.Should().Be(generatorCalls);
        InnerWrites().Should().Be(0);
        Publishes().Should().Be(0);
    }

    [Fact]
    public async Task Callers_that_joined_a_run_with_no_storage_get_its_value()
    {
        var (started, release) = Gate();
        var first = GetOrAddAsync(_ => { Interlocked.Increment(ref _generatorCalls); started.TrySetResult(); return release.Task; });
        await started.Task;
        var joined = GetOrAddAsync(Producing(GeneratedStorage.None));

        release.SetResult(new GeneratedValue<string>(Generated, _clock.GetUtcNow() + Lifetime) { Storage = GeneratedStorage.None });

        (await Task.WhenAll(first, joined)).Should().Equal(Generated, Generated);
        _generatorCalls.Should().Be(1, "the second caller joined the run");
    }

    [Fact]
    public async Task A_caller_that_joined_a_run_with_an_undefined_storage_gets_the_refusal_and_not_the_kept_value()
    {
        await WarmAndExpireAsync(FailSafe);
        var (started, release) = Gate();
        var first = GetOrAddAsync(_ => { started.TrySetResult(); return release.Task; });
        await started.Task;
        var joined = _cache.GetOrAddWithExpirationAsync<string>(Key, Producing(GeneratedStorage.Both), FailSafe, Ct).AsTask();

        release.SetResult(new GeneratedValue<string>(Generated, _clock.GetUtcNow() + Lifetime) { Storage = (GeneratedStorage)3 });

        await first.Awaiting(t => t).Should().ThrowAsync<ArgumentOutOfRangeException>();
        await joined.Awaiting(t => t).Should().ThrowAsync<ArgumentOutOfRangeException>("a storage the cache does not define is the caller's error, which a fail-safe fallback must not hide from a caller that joined");
    }

    [Theory]
    [InlineData(GeneratedStorage.MemoryOnly, 1)]
    [InlineData(GeneratedStorage.None, 2)]
    public async Task The_in_memory_provider_keeps_only_memory_only_values(GeneratedStorage storage, int generatorCalls)
    {
        using var local = InMemoryMultilayer.Cache(clock: _clock);

        await local.GetOrAddWithExpirationAsync<string>(Key, Producing(storage), policy: null, Ct);
        await local.GetOrAddWithExpirationAsync<string>(Key, Producing(storage), policy: null, Ct);

        _generatorCalls.Should().Be(generatorCalls);
    }

    [Theory]
    [InlineData(GeneratedStorage.None, false)]
    [InlineData(GeneratedStorage.MemoryOnly, false)]
    [InlineData(GeneratedStorage.None, true)]
    [InlineData(GeneratedStorage.MemoryOnly, true)]
    public async Task A_value_already_past_its_expiration_and_kept_nowhere_drops_the_kept_value_only_when_it_skips_fail_safe(GeneratedStorage storage, bool skipFailSafe)
    {
        await WarmAndExpireAsync(FailSafe);
        var expired = new GeneratedValue<string>(Generated, _clock.GetUtcNow() - TimeSpan.FromSeconds(1)) { Storage = storage, SkipFailSafe = skipFailSafe };

        (await _cache.GetOrAddWithExpirationAsync<string>(Key, Counted(expired), FailSafe, Ct)).Should().Be(Generated);
        (await _cache.GetOrAddWithExpirationAsync<string>(Key, Counted(expired), FailSafe, Ct)).Should().Be(Generated);
        _generatorCalls.Should().Be(2, "a value already past its expiration is not kept");

        var fallback = async () => await _cache.GetOrAddWithExpirationAsync<string>(Key, Throwing, FailSafe, Ct);
        if (skipFailSafe)
        {
            await fallback.Should().ThrowAsync<InvalidOperationException>();
        }
        else
        {
            (await fallback()).Should().Be(Kept, "the expired value leaves the kept value as a value with no storage does");
        }
    }

    [Theory]
    [InlineData(GeneratedStorage.MemoryOnly)]
    [InlineData(GeneratedStorage.None)]
    public async Task A_run_every_caller_left_keeps_nothing_and_drops_no_kept_value(GeneratedStorage storage)
    {
        await WarmAndExpireAsync(FailSafe);
        using var leaving = new CancellationTokenSource();
        var (started, release) = Gate();
        var left = _cache.GetOrAddWithExpirationAsync<string>(Key, _ => { started.SetResult(); return release.Task; }, FailSafe, leaving.Token).AsTask();
        await started.Task;
        await leaving.CancelAsync();
        await left.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();

        release.SetResult(new GeneratedValue<string>(Generated, _clock.GetUtcNow() + Lifetime) { Storage = storage, SkipFailSafe = true });
        await CacheWork.CompleteAsync(_cache);

        (await _cache.GetOrAddWithExpirationAsync<string>(Key, Throwing, FailSafe, Ct)).Should().Be(Kept, "the run answered nobody, so it neither kept its value nor dropped the kept one");
    }

    [Fact]
    public async Task A_memory_only_value_kept_while_the_tier_reads_as_down_keeps_the_disconnected_cap()
    {
        var inner = RedisLikeTier.For<ICache, IConnectionState>();
        ((IConnectionState)inner).IsConnected.Returns(false);
        inner.GetCacheEntryAsync<string>(Arg.Any<CacheKey>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>())
            .Returns(new ValueTask<ICacheEntry<string?>>(new TestCacheEntry<string?> { Expiration = DateTimeOffset.MinValue }));
        using var cache = InMemoryMultilayer.Cache(inner: inner, connectionMonitor: true, clock: _clock);
        var policy = new CachePolicy { LocalExpiration = TimeSpan.FromMinutes(10), LocalExpirationDisconnected = TimeSpan.FromSeconds(30) };
        var producing = Producing(GeneratedStorage.MemoryOnly, TimeSpan.FromMinutes(5));

        await cache.GetOrAddWithExpirationAsync<string>(Key, producing, policy, Ct);
        _clock.Advance(TimeSpan.FromSeconds(29));
        await cache.GetOrAddWithExpirationAsync<string>(Key, producing, policy, Ct);
        _generatorCalls.Should().Be(1, "the value is kept for the disconnected cap");

        _clock.Advance(TimeSpan.FromSeconds(2));
        await cache.GetOrAddWithExpirationAsync<string>(Key, producing, policy, Ct);
        _generatorCalls.Should().Be(2, "and not for the connected cap");
    }

    [Theory]
    [InlineData(GeneratedStorage.MemoryOnly, 1)]
    [InlineData(GeneratedStorage.None, 2)]
    public async Task Under_the_distributed_lock_the_value_follows_the_storage(GeneratedStorage storage, int runs)
    {
        var locks = new CountingLock();
        using var cache = Build(new InMemoryCacheOptions(), locks);
        var locked = new CachePolicy { Lock = new LockProfile { DistributedLockEnabled = true } };

        (await cache.GetOrAddWithExpirationAsync<string>(Key, Producing(storage), locked, Ct)).Should().Be(Generated);
        (await cache.GetOrAddWithExpirationAsync<string>(Key, Producing(storage), locked, Ct)).Should().Be(Generated);

        _generatorCalls.Should().Be(runs);
        locks.Acquired.Should().Be(runs, "each run takes the lock, and nothing it stores lets another node skip its own run");
        InnerWrites().Should().Be(0);
        Publishes().Should().Be(0);
    }

    [Fact]
    public async Task A_refused_keep_marks_no_entry_read_and_counts_no_change_of_its_stripe()
    {
        using var peers = new CachePeers();
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        var (started, release) = Gate();
        var pending = node.Cache.GetOrAddWithExpirationAsync<string>(Key, _ => { started.SetResult(); return release.Task; }, policy: null, Ct).AsTask();
        await started.Task;
        peers.Store.WriteQuietly(Key.Name, Written);
        (await node.Cache.GetAsync<string>(Key, policy: null, Ct)).Should().Be(Written);
        _clock.Advance(TimeSpan.FromSeconds(5));
        var read = LastRead(node);
        var changes = StripeChanges(node.Cache);

        release.SetResult(new GeneratedValue<string>(Generated, _clock.GetUtcNow() + Lifetime) { Storage = GeneratedStorage.MemoryOnly });
        (await pending).Should().Be(Generated);

        LastRead(node).Should().Be(read, "the refusal check serves the held entry to nobody");
        StripeChanges(node.Cache).Should().Be(changes, "a refused keep changed nothing, so fills of the stripe's other keys stay");
        (await node.Cache.GetAsync<string>(Key, policy: null, Ct)).Should().Be(Written);
    }

    [Fact]
    public async Task A_late_value_with_no_storage_is_reported_apart_from_a_discarded_one()
    {
        await WarmAndExpireAsync(LateStore);
        var release = new TaskCompletionSource<GeneratedValue<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var pending = _cache.GetOrAddWithExpirationAsync<string>(Key, _ => release.Task, LateStore, Ct).AsTask();
        await _clock.WhenTimerAsync(() => _clock.HasTimerDueIn(GeneratorTimeout));
        _clock.Advance(GeneratorTimeout);
        (await pending).Should().Be(Kept);

        release.SetResult(new GeneratedValue<string>(Generated, _clock.GetUtcNow() + Lifetime) { Storage = GeneratedStorage.None });
        await LateSettledAsync();

        _telemetry.Events.Should().ContainSingle(e => e.Name == "uipath.caching.fail_safe.background")
            .Which.Properties.Should().Contain("outcome", "not_stored");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_undefined_storage_is_refused(bool anchored)
    {
        ((IAnchoredTier)_inner).TakesAnchor.Returns(anchored);
        var undefined = new GeneratedValue<string>(Generated, _clock.GetUtcNow() + Lifetime) { Storage = (GeneratedStorage)3 };

        var act = async () => await _cache.GetOrAddWithExpirationAsync<string>(Key, Counted(undefined), policy: null, Ct);

        (await act.Should().ThrowAsync<ArgumentOutOfRangeException>()).Which.ParamName.Should().Be("storage");
        InnerWrites().Should().Be(0);
    }

    [Theory]
    [InlineData(GeneratedStorage.MemoryOnly, true, true)]
    [InlineData(GeneratedStorage.None, true, true)]
    [InlineData(GeneratedStorage.MemoryOnly, false, false)]
    [InlineData(GeneratedStorage.None, false, false)]
    [InlineData(GeneratedStorage.Both, true, false)]
    public async Task A_value_kept_nowhere_that_skips_fail_safe_removes_the_expired_copy_of_the_shared_tier(GeneratedStorage storage, bool skipFailSafe, bool removed)
    {
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        peers.Store.Stale[Key.Name] = (Kept, _clock.GetUtcNow() - Lifetime, _clock.GetUtcNow() + TimeSpan.FromHours(1));
        var policy = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeCooldown = TimeSpan.Zero };
        var notFound = new GeneratedValue<string>(Generated, _clock.GetUtcNow() + TimeSpan.FromSeconds(30)) { Storage = storage, SkipFailSafe = skipFailSafe };

        (await node.Cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(notFound), policy, Ct)).Should().Be(Generated);

        peers.Store.Stale.ContainsKey(Key.Name).Should().Be(!removed);
    }

    public void Dispose()
    {
        _cache.Dispose();
        GC.SuppressFinalize(this);
    }

    private static Task<GeneratedValue<string>> Throwing(CancellationToken token) =>
        Task.FromException<GeneratedValue<string>>(new InvalidOperationException("down"));

    private static (TaskCompletionSource Started, TaskCompletionSource<GeneratedValue<string>> Release) Gate() =>
        (new(TaskCreationOptions.RunContinuationsAsynchronously), new(TaskCreationOptions.RunContinuationsAsynchronously));

    private static int LastRead(CachePeers.Node node)
    {
        node.Local.TryGetValue(Key.Name, out ICacheEntry<string>? entry).Should().BeTrue();
#pragma warning disable S1944 // The node's entries are read-tracked at run time.
        return ((ILocalEntry)entry!).LastRead;
#pragma warning restore S1944
    }

    private static long StripeChanges(MultilayerCacheBase cache) =>
        ((BackgroundWrites)typeof(MultilayerCacheBase).GetField("_background", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(cache)!).Mark(Key.Name);

    private async Task<string?> GetOrAddAsync(Func<CancellationToken, Task<GeneratedValue<string>>> generator) =>
        await _cache.GetOrAddWithExpirationAsync<string>(Key, generator, policy: null, Ct);

    /// <summary>Waits for the late generator to end: its telemetry event comes after its count drops, which no run table signals.</summary>
    private async Task LateSettledAsync()
    {
        await _telemetry.Signal.UntilAsync(() => _cache.LateGenerations == 0, Ct).WaitAsync(TimeSpan.FromSeconds(30), Ct);
        await CacheWork.CompleteAsync(_cache);
    }

    private async Task WarmAndExpireAsync(CachePolicy policy)
    {
        (await _cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(new GeneratedValue<string>(Kept, _clock.GetUtcNow() + Lifetime)), policy, Ct)).Should().Be(Kept);
        _clock.Advance(Lifetime * 2);
    }

    private Func<CancellationToken, Task<GeneratedValue<string>>> Producing(GeneratedStorage storage, TimeSpan? lifetime = null) => _ =>
    {
        Interlocked.Increment(ref _generatorCalls);
        return Task.FromResult(new GeneratedValue<string>(Generated, _clock.GetUtcNow() + (lifetime ?? Lifetime)) { Storage = storage });
    };

    private Func<CancellationToken, Task<GeneratedValue<string>>> Counted(GeneratedValue<string> value) => _ =>
    {
        Interlocked.Increment(ref _generatorCalls);
        return Task.FromResult(value);
    };

    private int InnerWrites() =>
        _inner.ReceivedCalls().Count(c => InnerWriteNames.Contains(c.GetMethodInfo().Name));

    private int Publishes() =>
        _topic.ReceivedCalls().Count(c => c.GetMethodInfo().Name == nameof(ITopic<ICacheEvent>.PublishAsync));

    private MultilayerCache Build(InMemoryCacheOptions options, IDistributedLock? distributedLock = null)
    {
        var provider = Substitute.For<ITopicProvider>();
        provider.Enabled.Returns(true);
        provider.Create(Arg.Any<TopicKey>()).Returns(_topic);
        var topics = Substitute.For<ITopicFactory>();
        topics.Get(Arg.Any<string?>()).Returns(provider);
        return InMemoryMultilayer.Cache(options, _inner, clock: _clock, topics: topics, distributedLock: distributedLock, telemetry: _telemetry);
    }

    /// <summary>A lock that is always granted, counting each grant.</summary>
    private sealed class CountingLock : IDistributedLock
    {
        private int _acquired;

        public int Acquired => Volatile.Read(ref _acquired);

        public ValueTask<IAsyncDisposable> AcquireAsync(string key, TimeSpan expiry, TimeSpan waitTimeout, CancellationToken token)
        {
            Interlocked.Increment(ref _acquired);
            return NullDistributedLock.Instance.AcquireAsync(key, expiry, waitTimeout, token);
        }
    }
}
