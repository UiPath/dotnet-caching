using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Locking;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Redis;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class ConditionalRefreshRehydrateIntegrationTests(RedisContainerFixture fixture) : IDisposable
{
    private const string Triggered = "uipath.caching.rehydrate.triggered";
    private static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(10);
    private static readonly CachePolicy Policy = new()
    {
        DistributedExpiration = Lifetime,
        RehydrateEnabled = true,
        Rehydrate = new RehydrateOptions { Threshold = 0.8 },
    };

    private readonly CacheKey _key = new($"rh-{Guid.NewGuid():N}");
    private readonly string _app = $"rh{Guid.NewGuid():N}"[..10];
    private readonly ManualTimeProvider _clock = new(fixture.TimeOrigin);
    private readonly RecordingTelemetryProvider _telemetry = new();
    private readonly List<ServiceProvider> _nodes = [];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_background_NotModified_that_lost_its_compare_and_set_does_not_fill_the_absent_key()
    {
        await using var raw = await ConnectAsync();
        var a = Node("a");
        var b = Node("b");
        var key = await SeedAgedAsync(a, raw);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            (await RefreshConditionallyAsync(a, async (context, token) =>
            {
                entered.SetResult();
                await release.Task.WaitAsync(token);
                return context.NotModified();
            })).Should().Be("A");
            _telemetry.Events.Should().Contain(e => e.Name == Triggered);
            await entered.Task.WaitAsync(Ct);
            await b.RemoveAsync<string>(_key, Ct);
        }
        finally
        {
            release.SetResult();
        }

        await FinishedAsync();
        (await raw.GetDatabase().KeyExistsAsync(key)).Should().BeFalse();
    }

    [Fact]
    public async Task A_background_run_over_an_absent_key_gets_an_empty_context_and_fills_the_key()
    {
        await using var raw = await ConnectAsync();
        var a = Node("a");
        var b = Node("b", sharedOnly: true);
        await SeedAgedAsync(a, raw);
        await b.RemoveAsync<string>(_key, Ct);
        var context = await RefreshAsync(a, static context => context.Modified("full"));

        context.HasPreviousValue.Should().BeFalse();
        (await b.GetAsync<string>(_key, Policy, Ct)).Should().Be("full");
    }

    [Fact]
    public async Task A_background_run_whose_adoption_read_failed_gets_an_empty_context()
    {
        await using var raw = await ConnectAsync();
        var a = Node("a");
        await SeedAgedAsync(a, raw);
        var key = RawKey(raw);
        var db = raw.GetDatabase();
        await db.KeyDeleteAsync(key);
        await db.HashSetAsync(key, "unexpected-field", "value");
        await db.KeyExpireAsync(key, Lifetime);

        var context = await RefreshAsync(a, static context => context.Modified(null));

        context.HasPreviousValue.Should().BeFalse();
        _telemetry.Events.Should().Contain(e => e.Name == "uipath.caching.rehydrate.adopt_read_failed" && e.Properties!["reason"] == "error");
    }

    [Fact]
    public async Task A_background_NotModified_over_the_value_it_saw_extends_it_in_Redis()
    {
        await using var raw = await ConnectAsync();
        var a = Node("a");
        var key = await SeedAgedAsync(a, raw);
        var context = await RefreshAsync(a, static context => context.NotModified());

        context.PreviousValue.Should().Be("A");
        (await raw.GetDatabase().KeyTimeToLiveAsync(key)).Should().BeGreaterThan(TimeSpan.FromMinutes(9));
    }

    [Fact]
    public async Task A_background_context_takes_the_local_validators_when_Redis_holds_the_same_bytes()
    {
        await using var raw = await ConnectAsync();
        var a = Node("a");
        await SeedAgedAsync(a, raw);
        var context = await RefreshAsync(a, static context => context.NotModified());

        context.HasPreviousValue.Should().BeTrue();
        context.PreviousValue.Should().Be("A");
        context.ETag.Should().Be("tag-A");
    }

    [Fact]
    public async Task A_background_run_over_a_different_Redis_value_confirms_that_value_and_never_the_local_one()
    {
        await using var raw = await ConnectAsync();
        var a = Node("a");
        var b = Node("b", sharedOnly: true);
        var key = await SeedAgedAsync(a, raw);
        (await b.SetAsync(_key, "B", _clock.GetUtcNow().AddMinutes(1), Policy, Ct)).Should().BeTrue();
        var expiration = _clock.GetUtcNow().AddMinutes(4);
        var context = await RefreshAsync(a, context => context.NotModified(expiration));

        context.HasPreviousValue.Should().BeTrue();
        context.PreviousValue.Should().Be("B");
        context.ETag.Should().BeNull();
        var local = await a.GetCacheEntryAsync<string>(_key, Policy, Ct);
        local.Value.Should().Be("B");
        local.Expiration.Should().Be(expiration);
        (await b.GetAsync<string>(_key, Policy, Ct)).Should().Be("B");
        (await raw.GetDatabase().KeyTimeToLiveAsync(key)).Should().BeGreaterThan(TimeSpan.FromMinutes(3));
    }

    [Fact]
    public async Task A_background_NotModified_of_a_cached_null_uses_the_confirmed_expiration()
    {
        await using var raw = await ConnectAsync();
        var a = Node("a", cacheNullValues: true);
        var b = Node("b", sharedOnly: true, cacheNullValues: true);
        await SeedAgedAsync(a, raw);
        (await b.SetAsync<string>(_key, null, _clock.GetUtcNow().AddMinutes(1), Policy, Ct)).Should().BeTrue();
        var expiration = _clock.GetUtcNow().AddMinutes(4);

        var context = await RefreshAsync(a, context => context.NotModified(expiration));

        context.HasPreviousValue.Should().BeTrue();
        context.PreviousValue.Should().BeNull();
        var local = await a.GetCacheEntryAsync<string>(_key, Policy, Ct);
        local.Found.Should().BeTrue();
        local.Value.Should().BeNull();
        local.Expiration.Should().Be(expiration);
        (await raw.GetDatabase().KeyTimeToLiveAsync(RawKey(raw))).Should().BeGreaterThan(TimeSpan.FromMinutes(3));
    }

    [Fact]
    public async Task A_background_Modified_still_fills_an_absent_key()
    {
        await using var raw = await ConnectAsync();
        var a = Node("a");
        var b = Node("b", sharedOnly: true);
        await SeedAgedAsync(a, raw);
        await RefreshAsync(a, async context =>
        {
            await b.RemoveAsync<string>(_key, Ct);
            return context.Modified("full");
        });

        (await b.GetAsync<string>(_key, Policy, Ct)).Should().Be("full");
    }

    public void Dispose()
    {
        foreach (var node in _nodes)
        {
            node.Dispose();
        }
    }

    private Task<GeneratorContext<string>> RefreshAsync(ICache a, Func<GeneratorContext<string>, GeneratorResult<string>> generate) =>
        RefreshAsync(a, context => Task.FromResult(generate(context)));

    private async Task<GeneratorContext<string>> RefreshAsync(ICache a, Func<GeneratorContext<string>, Task<GeneratorResult<string>>> generate)
    {
        var observed = new TaskCompletionSource<GeneratorContext<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        (await RefreshConditionallyAsync(a, (context, _) =>
        {
            observed.SetResult(context);
            return generate(context);
        })).Should().Be("A");
        await FinishedAsync();
        return await observed.Task.WaitAsync(Ct);
    }

    private async Task FinishedAsync()
    {
        _telemetry.Events.Should().Contain(e => e.Name == Triggered);
        await _telemetry.Signal.UntilAsync(
            () => _telemetry.Events.Any(e => e.Name is "uipath.caching.rehydrate.succeeded" or "uipath.caching.rehydrate.failed"), Ct);
        _telemetry.Events.Should().Contain(e => e.Name == "uipath.caching.rehydrate.succeeded");
    }

    private async Task<RedisKey> SeedAgedAsync(ICache a, ConnectionMultiplexer raw)
    {
        await RefreshConditionallyAsync(a, static (context, _) => Task.FromResult(context.Modified("A", "tag-A")));
        var key = RawKey(raw);
        _clock.Advance(TimeSpan.FromMinutes(9));
        (await raw.GetDatabase().KeyExpireAsync(key, TimeSpan.FromMinutes(1))).Should().BeTrue();
        return key;
    }

    private RedisKey RawKey(ConnectionMultiplexer raw) => RedisTestKeys.Keys(raw, $"*{_key.Name}").Single();

    private ValueTask<string?> RefreshConditionallyAsync(ICache cache, Func<GeneratorContext<string>, CancellationToken, Task<GeneratorResult<string>>> generator) =>
        cache.GetOrAddAsync<string, Func<GeneratorContext<string>, CancellationToken, Task<GeneratorResult<string>>>>(
            _key, generator, static (run, context, token) => run(context, token), Policy, Ct);

    private Task<ConnectionMultiplexer> ConnectAsync()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 to run.");
        return ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
    }

    private ICache Node(string name, bool sharedOnly = false, bool cacheNullValues = false)
    {
        var provider = new ServiceCollection().AddSingleton<TimeProvider>(_clock)
            .AddSingleton<ICachingTelemetryProvider>(_telemetry)
            .AddSingleton<IDistributedLock>(NullDistributedLock.Instance)
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString);
                    b.AddRedis();
                    b.AddInMemoryRedis(o =>
                    {
                        o.BroadcastEnable = false;
                        o.ClearLocalOnReconnect = false;
                        o.CacheNullValues = cacheNullValues;
                    });
                },
                o =>
                {
                    o.KeyNamespace = _app;
                    o.SourceUri = new Uri($"urn:{name}-{_app}");
                })
            .BuildServiceProvider();
        _nodes.Add(provider);
        return provider.GetRequiredService<ICacheFactory>().CreateCache(sharedOnly ? KnownCacheProviderNames.Redis : KnownCacheProviderNames.InMemoryRedis);
    }
}
