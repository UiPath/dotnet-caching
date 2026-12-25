using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;

namespace UiPath.Caching.Tests;

public sealed class MemoryOnlyRefreshTests : IDisposable
{
    private static readonly TimeSpan Short = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan Long = TimeSpan.FromHours(1);
    private static readonly TimeSpan Tick = TimeSpan.FromSeconds(1);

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
    public async Task A_refresh_leaves_the_value_and_its_expiration()
    {
        var cache = Cache();
        await cache.SetAsync("a", "v", Short, Ct);

        (await cache.RefreshAsync("a", Long, Ct)).Should().BeFalse();

        (await cache.GetAsync("a", Ct)).Should().Be("v");
        _clock.Advance(Short - Tick);
        (await cache.GetAsync("a", Ct)).Should().Be("v");
        _clock.Advance(Tick + Tick);
        (await cache.GetAsync("a", Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_refresh_with_no_expiration_leaves_the_value_and_its_expiration()
    {
        var cache = Cache();
        await cache.SetAsync("a", "v", Short, Ct);

        (await cache.RefreshAsync("a", Ct)).Should().BeFalse();

        (await cache.GetAsync("a", Ct)).Should().Be("v");
        _clock.Advance(Short - Tick);
        (await cache.GetAsync("a", Ct)).Should().Be("v");
        _clock.Advance(Tick + Tick);
        (await cache.GetAsync("a", Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_refresh_of_an_absent_key_answers_false_and_stores_nothing()
    {
        var cache = Cache();

        (await cache.RefreshAsync("missing", Long, Ct)).Should().BeFalse();
        (await cache.ContainsAsync("missing", Ct)).Should().BeFalse();
    }

    [Fact]
    public async Task A_refresh_through_the_dynamic_cache_keeps_the_value()
    {
        var cache = _factory.CreateCache(KnownCacheProviderNames.InMemory);
        await cache.SetAsync("a", "v", Short, token: Ct);

        (await cache.RefreshAsync<string>("a", Long, new CachePolicy(), Ct)).Should().BeFalse();

        (await cache.GetAsync<string>("a", token: Ct)).Should().Be("v");
    }

    [Fact]
    public async Task A_hash_refresh_leaves_the_fields_the_metadata_and_the_expiration()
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

    private static Dictionary<string, string?> Fields() => new() { ["f"] = "v" };

    private ICache<string> Cache() => _factory.CreateCache<string>(KnownCacheProviderNames.InMemory, new PrefixCacheKeyStrategy("probe"));
}
