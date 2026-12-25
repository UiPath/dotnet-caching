using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Primitives;
using UiPath.Caching.Config;

namespace UiPath.Caching.Tests;

public sealed class MemoryOnlyRefreshTests : IDisposable
{
    private static readonly TimeSpan Short = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan Long = TimeSpan.FromHours(1);
    private static readonly TimeSpan Tick = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan StaleAge = TimeSpan.FromMinutes(10);
    private static readonly CachePolicy FailSafe = new() { FailSafeEnabled = true, FailSafeMaxStaleAge = StaleAge };

    private readonly ManualTimeProvider _clock = new();
    private readonly ServiceProvider _provider;
    private readonly ICacheFactory _factory;

    public MemoryOnlyRefreshTests()
    {
        _provider = new ServiceCollection().AddSingleton<TimeProvider>(_clock).AddLogging().AddCaching(b => b.AddMemory()).BuildServiceProvider();
        _factory = _provider.GetRequiredService<ICacheFactory>();
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public void Dispose() => _provider.Dispose();

    [Fact]
    public async Task A_refresh_gives_the_entry_the_new_lifetime()
    {
        var cache = Cache();
        await cache.SetAsync("a", "v", Short, Ct);
        var expected = _clock.GetUtcNow() + Long;

        (await cache.RefreshAsync("a", Long, Ct)).Should().BeTrue();

        _clock.Advance(Short + Short);
        (await cache.GetAsync("a", Ct)).Should().Be("v");
        (await cache.TimeToLiveAsync("a", Ct)).Should().Be(Long - Short - Short);
        (await cache.ExpireTimeAsync("a", Ct)).Should().Be(expected);
        _clock.Advance(Long);
        (await cache.GetAsync("a", Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_refresh_with_no_expiration_restarts_the_default_lifetime()
    {
        var cache = Cache();
        await cache.SetAsync("a", "v", Ct);
        var lifetime = (await cache.TimeToLiveAsync("a", Ct))!.Value;
        await cache.SetAsync("a", "v", Short, Ct);

        (await cache.RefreshAsync("a", Ct)).Should().BeTrue();

        (await cache.TimeToLiveAsync("a", Ct)).Should().Be(lifetime);
        _clock.Advance(Short + Tick);
        (await cache.GetAsync("a", Ct)).Should().Be("v");
    }

    [Fact]
    public async Task A_refresh_to_a_shorter_lifetime_makes_the_entry_leave_then()
    {
        var cache = Cache();
        await cache.SetAsync("a", "v", Long, Ct);

        (await cache.RefreshAsync("a", Short, Ct)).Should().BeTrue();

        _clock.Advance(Short - Tick);
        (await cache.GetAsync("a", Ct)).Should().Be("v");
        _clock.Advance(Tick + Tick);
        (await cache.GetAsync("a", Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_refresh_keeps_the_same_entry_object()
    {
        var cache = _factory.CreateCache(KnownCacheProviderNames.InMemory);
        await cache.SetAsync("a", "v", Short, token: Ct);
        var before = await cache.GetCacheEntryAsync<string>("a", Ct);
        var expected = _clock.GetUtcNow() + Long;

        (await cache.RefreshAsync<string>("a", Long, new CachePolicy(), Ct)).Should().BeTrue();

        (await cache.GetCacheEntryAsync<string>("a", Ct)).Should().BeSameAs(before);
        before.Expiration.Should().Be(expected);
    }

    [Fact]
    public async Task A_refresh_of_an_absent_key_answers_false_and_stores_nothing()
    {
        var cache = Cache();

        (await cache.RefreshAsync("missing", Long, Ct)).Should().BeFalse();
        (await cache.ContainsAsync("missing", Ct)).Should().BeFalse();
    }

    [Fact]
    public async Task A_refresh_after_the_entry_expired_answers_false()
    {
        var cache = Cache();
        await cache.SetAsync("a", "v", Short, Ct);
        _clock.Advance(Short + Tick);

        (await cache.RefreshAsync("a", Long, Ct)).Should().BeFalse();
        (await cache.ContainsAsync("a", Ct)).Should().BeFalse();
    }

    [Fact]
    public async Task A_refresh_after_a_removal_answers_false_and_the_key_stays_absent()
    {
        var cache = Cache();
        await cache.SetAsync("a", "v", Short, Ct);
        await cache.RemoveAsync("a", Ct);

        (await cache.RefreshAsync("a", Long, Ct)).Should().BeFalse();
        (await cache.ContainsAsync("a", Ct)).Should().BeFalse();
    }

    [Fact]
    public async Task A_write_after_a_refresh_sets_its_own_lifetime()
    {
        var cache = Cache();
        await cache.SetAsync("a", "v", Short, Ct);
        await cache.RefreshAsync("a", Long, Ct);

        await cache.SetAsync("a", "w", Short, Ct);

        (await cache.TimeToLiveAsync("a", Ct)).Should().Be(Short);
        _clock.Advance(Short + Tick);
        (await cache.GetAsync("a", Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_refresh_under_a_local_cap_stops_at_the_cap()
    {
        var cap = TimeSpan.FromMinutes(5);
        using var provider = Provider(b => b.AddMemory(o => o.LocalMaxExpiration = cap));
        var cache = Cache(provider.GetRequiredService<ICacheFactory>());
        await cache.SetAsync("a", "v", Short, Ct);

        (await cache.RefreshAsync("a", Long, Ct)).Should().BeTrue();

        _clock.Advance(cap - Tick);
        (await cache.GetAsync("a", Ct)).Should().Be("v");
        _clock.Advance(Tick + Tick);
        (await cache.GetAsync("a", Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_snapshot_reports_the_new_deadline()
    {
        var cache = _factory.CreateCache(KnownCacheProviderNames.InMemory);
        await cache.SetAsync("a", "v", Short, token: Ct);
        var expected = _clock.GetUtcNow() + Long;

        (await cache.RefreshAsync<string>("a", Long, new CachePolicy(), Ct)).Should().BeTrue();

        var snapshot = await cache.AsMigrationCache().ReadSnapshotAsync<string>("a", null, Ct);
        snapshot.Entry!.Expiration.Should().Be(expected);
    }

    [Fact]
    public async Task A_refresh_through_the_dynamic_cache_moves_the_lifetime()
    {
        var cache = _factory.CreateCache(KnownCacheProviderNames.InMemory);
        await cache.SetAsync("a", "v", Short, token: Ct);

        (await cache.RefreshAsync<string>("a", Long, new CachePolicy(), Ct)).Should().BeTrue();

        _clock.Advance(Short + Tick);
        (await cache.GetAsync<string>("a", token: Ct)).Should().Be("v");
    }

    [Fact]
    public async Task With_a_custom_entry_factory_a_refresh_answers_false_and_leaves_the_entry()
    {
        var entries = Substitute.For<ICacheEntryFactory>();
        entries.Create(Arg.Any<string?>(), Arg.Any<DateTimeOffset>(), Arg.Any<IDictionary<string, string?>?>())
            .Returns(c => new CacheEntryFactory().Create(c.ArgAt<string?>(0), c.ArgAt<DateTimeOffset>(1), c.ArgAt<IDictionary<string, string?>?>(2)));
        using var provider = Provider(b => b.AddMemory(o => o.EntryFactory = entries));

        await RefreshLeavesTheEntry(Cache(provider.GetRequiredService<ICacheFactory>()));
    }

    [Fact]
    public async Task With_a_custom_memory_cache_factory_a_refresh_answers_false_and_leaves_the_entry()
    {
        var own = new MemoryCacheFactory(_clock, NullLoggerFactory.Instance);
        var memory = Substitute.For<IMemoryCacheFactory>();
        memory.Get(Arg.Any<IMemoryCacheOptions>()).Returns(c => own.Get(c.Arg<IMemoryCacheOptions>()));
        using var provider = new ServiceCollection().AddSingleton<TimeProvider>(_clock).AddSingleton(memory).AddLogging().AddCaching(b => b.AddMemory()).BuildServiceProvider();

        await RefreshLeavesTheEntry(Cache(provider.GetRequiredService<ICacheFactory>()));
    }

    [Fact]
    public async Task With_the_built_in_entry_factory_passed_explicitly_a_refresh_moves_the_lifetime()
    {
        using var provider = Provider(b => b.AddMemory(o => o.EntryFactory = new CacheEntryFactory()));
        var cache = Cache(provider.GetRequiredService<ICacheFactory>());
        await cache.SetAsync("a", "v", Short, Ct);

        (await cache.RefreshAsync("a", Long, Ct)).Should().BeTrue();

        _clock.Advance(Short + Tick);
        (await cache.GetAsync("a", Ct)).Should().Be("v");
    }

    [Fact]
    public async Task A_hash_refresh_gives_the_hash_the_new_lifetime()
    {
        var cache = _factory.CreateHashCache(KnownCacheProviderNames.InMemory);
        await cache.SetAsync("a", Fields(), new HashCacheEntryOptions { TimeToLive = Short }, token: Ct);
        var expected = _clock.GetUtcNow() + Long;

        (await cache.RefreshAsync<string>("a", Long, token: Ct)).Should().BeTrue();

        _clock.Advance(Short + Short);
        (await cache.GetAsync<string>("a", token: Ct)).Should().BeEquivalentTo(Fields());
        (await cache.TimeToLiveAsync<string>("a", token: Ct)).Should().Be(Long - Short - Short);
        (await cache.ExpireTimeAsync<string>("a", token: Ct)).Should().Be(expected);
    }

    [Fact]
    public async Task A_hash_refresh_with_metadata_answers_false_and_changes_nothing()
    {
        var cache = _factory.CreateHashCache(KnownCacheProviderNames.InMemory);
        var written = new HashCacheEntryOptions { TimeToLive = Short, Metadata = new Dictionary<string, string?> { ["m"] = "1" } };
        await cache.SetAsync("a", Fields(), written, token: Ct);

        var options = new HashCacheEntryOptions { TimeToLive = Long, Metadata = new Dictionary<string, string?> { ["m"] = "2" } };
        (await cache.RefreshAsync<string>("a", options, token: Ct)).Should().BeFalse();

        _clock.Advance(Short - Tick);
        var entry = await cache.GetCacheEntryAsync<string>("a", token: Ct);
        entry.Value.Should().BeEquivalentTo(Fields());
        entry.Metadata.Should().Contain("m", "1");
        _clock.Advance(Tick + Tick);
        (await cache.GetAsync<string>("a", token: Ct)).Should().BeNullOrEmpty();
    }

    [Fact]
    public async Task A_hash_refresh_of_an_absent_key_answers_false_and_stores_nothing()
    {
        var cache = _factory.CreateHashCache(KnownCacheProviderNames.InMemory);

        (await cache.RefreshAsync<string>("missing", Long, token: Ct)).Should().BeFalse();
        (await cache.ContainsAsync<string>("missing", token: Ct)).Should().BeFalse();
    }

    [Fact]
    public async Task A_field_write_after_a_hash_refresh_keeps_the_hash()
    {
        var cache = _factory.CreateHashCache(KnownCacheProviderNames.InMemory);
        await cache.SetAsync("a", Fields(), new HashCacheEntryOptions { TimeToLive = Short }, token: Ct);
        (await cache.RefreshAsync<string>("a", Long, token: Ct)).Should().BeTrue();

        var written = new HashCacheEntryOptions { TimeToLive = Long + Long, SetOption = HashCacheSetOption.HashReplace };
        await cache.SetAsync("a", new Dictionary<string, string?> { ["g"] = "w" }, written, token: Ct);

        _clock.Advance(Short + Tick);
        (await cache.GetAsync<string>("a", token: Ct)).Should().BeEquivalentTo(new Dictionary<string, string?> { ["f"] = "v", ["g"] = "w" });
        (await cache.TimeToLiveAsync<string>("a", token: Ct)).Should().Be(Long + Long - Short - Tick);
    }

    [Fact]
    public async Task A_refresh_moves_the_fail_safe_window()
    {
        var cache = _factory.CreateCache(KnownCacheProviderNames.InMemory);
        await KeepValue(cache, Short, FailSafe);

        (await cache.RefreshAsync<string>("a", Long, FailSafe, Ct)).Should().BeTrue();

        _clock.Advance(Long + Tick);
        (await GetWithFailingGenerator(cache, FailSafe)).Should().Be("v");
        _clock.Advance(StaleAge);
        await Failing(cache, FailSafe).Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task A_refresh_to_a_shorter_lifetime_moves_the_fail_safe_window_earlier()
    {
        var cache = _factory.CreateCache(KnownCacheProviderNames.InMemory);
        await KeepValue(cache, Long, FailSafe);

        (await cache.RefreshAsync<string>("a", Short, FailSafe, Ct)).Should().BeTrue();

        _clock.Advance(Short + Short);
        (await GetWithFailingGenerator(cache, FailSafe)).Should().Be("v");
        _clock.Advance(StaleAge);
        await Failing(cache, FailSafe).Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task A_refresh_leaves_no_fail_safe_value_after_a_removal()
    {
        var cache = _factory.CreateCache(KnownCacheProviderNames.InMemory);
        await KeepValue(cache, Short, FailSafe);
        await cache.RemoveAsync<string>("a", Ct);

        (await cache.RefreshAsync<string>("a", Long, FailSafe, Ct)).Should().BeFalse();

        await Failing(cache, FailSafe).Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task A_refresh_without_fail_safe_in_use_keeps_no_value()
    {
        var cache = _factory.CreateCache(KnownCacheProviderNames.InMemory);
        await KeepValue(cache, Short, new CachePolicy());

        (await cache.RefreshAsync<string>("a", Long, new CachePolicy(), Ct)).Should().BeTrue();

        _clock.Advance(Long + Tick);
        await Failing(cache, new CachePolicy()).Should().ThrowAsync<InvalidOperationException>();
    }

    [Theory]
    [InlineData(1, 60)]
    [InlineData(60, 1)]
    public async Task A_refresh_that_lands_before_the_value_is_kept_still_sets_its_window(int writtenMinutes, int refreshedMinutes)
    {
        var memory = new HookedMemory(_clock);
        using var provider = Provider(memory);
        var cache = provider.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.InMemory);
        var refreshed = TimeSpan.FromMinutes(refreshedMinutes);
        bool? answered = null;
        // The entry is committed and its value not yet kept.
        memory.AfterCommit = () =>
        {
            memory.AfterCommit = null;
            var refresh = cache.RefreshAsync<string>("a", refreshed, FailSafe, Ct).AsTask();
            answered = refresh.IsCompletedSuccessfully ? refresh.Result : null;
        };

        await KeepValue(cache, TimeSpan.FromMinutes(writtenMinutes), FailSafe);

        answered.Should().BeTrue();
        _clock.Advance(refreshed + Tick);
        (await GetWithFailingGenerator(cache, FailSafe)).Should().Be("v");
        _clock.Advance(StaleAge);
        await Failing(cache, FailSafe).Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task A_refresh_whose_lifetime_ends_before_its_answer_still_moves_the_fail_safe_window()
    {
        var memory = new HookedMemory(_clock);
        using var provider = Provider(memory);
        var cache = provider.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.InMemory);
        await KeepValue(cache, Long, FailSafe);
        var lookups = 0;
        memory.BeforeLookup = () =>
        {
            // The second lookup is the one that follows the move.
            if (++lookups == 2)
            {
                memory.BeforeLookup = null;
                _clock.Advance(Short + Tick);
            }
        };

        (await cache.RefreshAsync<string>("a", Short, FailSafe, Ct)).Should().BeFalse();

        (await GetWithFailingGenerator(cache, FailSafe)).Should().Be("v");
        _clock.Advance(StaleAge);
        await Failing(cache, FailSafe).Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task An_expired_entry_kept_for_fail_safe_lets_go_of_the_memory_entry()
    {
        var cache = _factory.CreateCache(KnownCacheProviderNames.InMemory);
        await KeepValue(cache, Short, FailSafe);
        var item = (CacheEntryFactory.ExtendableEntry)await cache.GetCacheEntryAsync<string>("a", Ct);
        var left = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        // Registered last, so it runs after the callback that keeps the value.
        item.MemoryEntry!.RegisterPostEvictionCallback((_, _, _, _) => left.SetResult());
        _clock.Advance(Short + Tick);

        (await cache.ContainsAsync<string>("a", Ct)).Should().BeFalse();
        await left.Task.WaitAsync(Ct);

        item.MemoryEntry.Should().BeNull();
        (await cache.RefreshAsync<string>("a", Long, FailSafe, Ct)).Should().BeFalse();
    }

    [Fact]
    public async Task A_refresh_keeps_the_fail_safe_value()
    {
        var policy = new CachePolicy { FailSafeEnabled = true, FailSafeMaxStaleAge = Long };
        var cache = _factory.CreateCache(KnownCacheProviderNames.InMemory);
        (await cache.GetOrAddAsync("a", _ => Task.FromResult<string?>("v"), Short, policy, Ct)).Should().Be("v");
        _clock.Advance(Short + Tick);

        (await cache.RefreshAsync<string>("a", Long, policy, Ct)).Should().BeFalse();

        var value = await cache.GetOrAddAsync("a", _ => Task.FromException<string?>(new InvalidOperationException("down")), Short, policy, Ct);
        value.Should().Be("v");
    }

    private static ICache<string> Cache(ICacheFactory factory) => factory.CreateCache<string>(KnownCacheProviderNames.InMemory, new PrefixCacheKeyStrategy("probe"));

    private static async Task KeepValue(ICache cache, TimeSpan lifetime, CachePolicy policy) =>
        (await cache.GetOrAddAsync("a", _ => Task.FromResult<string?>("v"), lifetime, policy, Ct)).Should().Be("v");

    private static async Task<string?> GetWithFailingGenerator(ICache cache, CachePolicy policy) =>
        await cache.GetOrAddAsync("a", _ => Task.FromException<string?>(new InvalidOperationException("down")), Short, policy, Ct);

    private static Func<Task> Failing(ICache cache, CachePolicy policy) => () => GetWithFailingGenerator(cache, policy);

    private static Dictionary<string, string?> Fields() => new() { ["f"] = "v" };

    private ICache<string> Cache() => Cache(_factory);

    private ServiceProvider Provider(Action<ICachingBuilder> configure) =>
        new ServiceCollection().AddSingleton<TimeProvider>(_clock).AddLogging().AddCaching(configure).BuildServiceProvider();

    private ServiceProvider Provider(IMemoryCacheFactory memory) =>
        new ServiceCollection().AddSingleton<TimeProvider>(_clock).AddSingleton(memory).AddLogging().AddCaching(b => b.AddMemory()).BuildServiceProvider();

    private async Task RefreshLeavesTheEntry(ICache<string> cache)
    {
        await cache.SetAsync("a", "v", Short, Ct);

        (await cache.RefreshAsync("a", Long, Ct)).Should().BeFalse();

        _clock.Advance(Short - Tick);
        (await cache.GetAsync("a", Ct)).Should().Be("v");
        _clock.Advance(Tick + Tick);
        (await cache.GetAsync("a", Ct)).Should().BeNull();
    }

    /// <summary>The library's memory cache with a hook before a lookup and one after a commit, both of cache keys only.</summary>
    private sealed class HookedMemory(TimeProvider clock) : IMemoryCacheFactory, IExtendsInPlace
    {
        private readonly MemoryCacheFactory _inner = new(clock, NullLoggerFactory.Instance);

        public Action? BeforeLookup { get; set; }

        public Action? AfterCommit { get; set; }

        public IMemoryCache Get(IMemoryCacheOptions memoryOptions) => new Hooked(this, _inner.Get(memoryOptions));

        private sealed class Hooked(HookedMemory hooks, IMemoryCache inner) : IMemoryCache
        {
            public Microsoft.Extensions.Caching.Memory.ICacheEntry CreateEntry(object key) =>
                key is string ? new Committing(hooks, inner.CreateEntry(key)) : inner.CreateEntry(key);

            public bool TryGetValue(object key, out object? value)
            {
                if (key is string)
                {
                    hooks.BeforeLookup?.Invoke();
                }

                return inner.TryGetValue(key, out value);
            }

            public void Remove(object key) => inner.Remove(key);

            public void Dispose() => inner.Dispose();
        }

        private sealed class Committing(HookedMemory hooks, Microsoft.Extensions.Caching.Memory.ICacheEntry inner) : Microsoft.Extensions.Caching.Memory.ICacheEntry
        {
            public object Key => inner.Key;

            public object? Value { get => inner.Value; set => inner.Value = value; }

            public DateTimeOffset? AbsoluteExpiration { get => inner.AbsoluteExpiration; set => inner.AbsoluteExpiration = value; }

            public TimeSpan? AbsoluteExpirationRelativeToNow { get => inner.AbsoluteExpirationRelativeToNow; set => inner.AbsoluteExpirationRelativeToNow = value; }

            public TimeSpan? SlidingExpiration { get => inner.SlidingExpiration; set => inner.SlidingExpiration = value; }

            public IList<IChangeToken> ExpirationTokens => inner.ExpirationTokens;

            public IList<PostEvictionCallbackRegistration> PostEvictionCallbacks => inner.PostEvictionCallbacks;

            public CacheItemPriority Priority { get => inner.Priority; set => inner.Priority = value; }

            public long? Size { get => inner.Size; set => inner.Size = value; }

            public void Dispose()
            {
                inner.Dispose();
                hooks.AfterCommit?.Invoke();
            }
        }
    }
}
