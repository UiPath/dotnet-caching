using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests;

public sealed class MultilayerCacheConditionalRefreshRehydrateTests : IDisposable
{
    private const string Succeeded = "uipath.caching.rehydrate.succeeded";
    private const string Triggered = "uipath.caching.rehydrate.triggered";
    private static readonly CacheKey Key = new("k");
    private static readonly TimeSpan Lifetime = TimeSpan.FromHours(1);
    private static readonly CachePolicy Policy = new()
    {
        DistributedExpiration = Lifetime,
        RehydrateEnabled = true,
        Rehydrate = new RehydrateOptions { Threshold = 0.8 },
    };

    private readonly ManualTimeProvider _clock = new();
    private readonly RecordingTelemetryProvider _telemetry = new();
    private readonly ServiceProvider _services;
    private readonly ICache _cache;

    public MultilayerCacheConditionalRefreshRehydrateTests()
    {
        _services = new ServiceCollection().AddSingleton<TimeProvider>(_clock)
            .AddSingleton<ICachingTelemetryProvider>(_telemetry)
            .AddCaching(b => b.AddMemory(o => o.TrackStatistics = false), o => o.KeyNamespace = "rh")
            .BuildServiceProvider();
        _cache = _services.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.InMemory);
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_hit_past_the_threshold_triggers_a_background_conditional_refresh_with_the_live_entry()
    {
        await SeedAsync();
        Age();
        var entered = new TaskCompletionSource<GeneratorContext<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            (await RefreshConditionallyAsync(async (context, token) =>
            {
                entered.SetResult(context);
                await release.Task.WaitAsync(token);
                return context.NotModified();
            })).Should().Be("old");
            _telemetry.Events.Should().Contain(e => e.Name == Triggered);
            var context = await entered.Task.WaitAsync(Ct);
            context.HasPreviousValue.Should().BeTrue();
            context.PreviousValue.Should().Be("old");
            context.ETag.Should().Be("old-tag");
        }
        finally
        {
            release.SetResult();
        }

        await FinishedAsync();
    }

    [Fact]
    public async Task A_background_NotModified_extends_the_entry_and_keeps_its_validators()
    {
        await SeedAsync();
        Age();
        await RefreshConditionallyAsync(static (context, _) => Task.FromResult(context.NotModified()));
        await FinishedAsync();

        var entry = await ReadAsync();
        entry.Value.Should().Be("old");
        entry.Expiration.Should().Be(_clock.GetUtcNow() + Lifetime);
        entry.Metadata!["etag"].Should().Be("old-tag");
        entry.Metadata.Should().ContainKey("last-modified");
        _telemetry.Events.Should().Contain(e => e.Name == "uipath.caching.conditional_refresh.not_modified" && e.Properties!["kind"] == "rehydrate");
    }

    [Fact]
    public async Task A_background_NotModified_draws_its_lifetime_from_the_policy_and_jitter()
    {
        var durations = new CachePolicy
        {
            DistributedExpiration = TimeSpan.FromSeconds(60),
            JitterMaxDuration = TimeSpan.FromSeconds(10),
        };
        var policy = CachePolicyMerger.Merge(durations, Policy);
        var initialExpiration = _clock.GetUtcNow().AddMinutes(2);
        await _cache.GetOrAddAsync<string, DateTimeOffset>(Key, initialExpiration, static (expiration, context, _) => Task.FromResult(context.Modified("old", expiration: expiration)), policy, Ct);

        _clock.Advance(TimeSpan.FromSeconds(115));
        await _cache.GetOrAddAsync<string, int>(Key, 0, static (_, context, _) => Task.FromResult(context.NotModified()), policy, Ct);
        await FinishedAsync();

        var renewed = await ReadAsync();
        (renewed.Expiration - _clock.GetUtcNow()).Should().BeGreaterThanOrEqualTo(TimeSpan.FromSeconds(60)).And.BeLessThanOrEqualTo(TimeSpan.FromSeconds(70));
    }

    [Fact]
    public async Task A_background_NotModified_announces_a_successful_local_write()
    {
        var factory = Substitute.For<ITopicFactory>();
        var provider = Substitute.For<ITopicProvider>();
        var topic = Substitute.For<ITopic<ICacheEvent>>();
        factory.Get(Arg.Any<string>()).Returns(provider);
        provider.Create(Arg.Any<TopicKey>()).Returns(topic);
#pragma warning disable CA2012 // NSubstitute setups call ValueTask-returning members without consuming the result.
        topic.PublishAsync(Arg.Any<ICacheEvent>(), Arg.Any<CancellationToken>()).Returns(true);
#pragma warning restore CA2012
        using var services = new ServiceCollection()
            .AddSingleton<TimeProvider>(_clock)
            .AddSingleton<ICachingTelemetryProvider>(_telemetry)
            .AddSingleton(factory)
            .AddSingleton<ICacheEventFactory, CacheEventFactory>()
            .AddCaching(b => b.AddMemory(o => o.BroadcastEnable = true), o => o.KeyNamespace = "rh")
            .BuildServiceProvider();
        var broadcasting = services.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.InMemory);
        await broadcasting.GetOrAddAsync<string, int>(Key, 0, static (_, context, _) => Task.FromResult(context.Modified("old")), Policy, Ct);
        topic.ClearReceivedCalls();
        Age();

        await broadcasting.GetOrAddAsync<string, int>(Key, 0, static (_, context, _) => Task.FromResult(context.NotModified()), Policy, Ct);
        await FinishedAsync();

        await topic.Received(1).PublishAsync(Arg.Is<ICacheEvent>(e => e.Type == KnownEventTypes.CacheSet && PeerChanges.Of(e) == PeerChangeKinds.None), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task A_background_Modified_replaces_value_and_validators()
    {
        await SeedAsync();
        Age();
        var deadline = _clock.GetUtcNow().AddSeconds(20);
        await RefreshConditionallyAsync((context, _) => Task.FromResult(context.Modified("new", "new-tag", expiration: deadline)));
        await FinishedAsync();

        var entry = await ReadAsync();
        entry.Value.Should().Be("new");
        entry.Expiration.Should().Be(deadline);
        entry.Metadata!["etag"].Should().Be("new-tag");
        entry.Metadata.Should().NotContainKey("last-modified");
    }

    [Fact]
    public async Task A_generator_expiration_sets_the_threshold_of_the_next_rehydrate()
    {
        var deadline = _clock.GetUtcNow().AddSeconds(10);
        await RefreshConditionallyAsync((context, _) => Task.FromResult(context.Modified("old", expiration: deadline)));
        (await ReadAsync()).Metadata.Should().BeNull();
        _clock.Advance(TimeSpan.FromSeconds(1));
        await RefreshConditionallyAsync(static (context, _) => Task.FromResult(context.NotModified()));
        _telemetry.Events.Should().NotContain(e => e.Name == Triggered);

        _clock.Advance(TimeSpan.FromSeconds(8));
        await RefreshConditionallyAsync(static (context, _) => Task.FromResult(context.NotModified()));
        await FinishedAsync();
        _telemetry.Events.Count(e => e.Name == Triggered).Should().Be(1);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_peer_expiration_gives_a_previously_persistent_entry_a_rehydrate_threshold(bool sendsMetadata)
    {
        var refresh = new TestChangeToken { ActiveChangeCallbacks = true };
        var tokens = new Queue<ICacheChangeToken>([refresh]);
        using var services = new ServiceCollection()
            .AddSingleton<TimeProvider>(_clock)
            .AddSingleton<ICachingTelemetryProvider>(_telemetry)
            .AddSingleton<IChangeTokenFactory>(new TestChangeTokenFactory((_, _) => tokens.TryDequeue(out var token) ? token : NullCacheChangeToken.Instance))
            .AddCaching(b => b.AddMemory(o => o.BroadcastEnable = true), o => o.KeyNamespace = "rh")
            .BuildServiceProvider();
        var cache = services.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.InMemory);
        await cache.GetOrAddAsync<string, int>(Key, 0, static (_, context, _) => Task.FromResult(context.Modified("old", "old-tag", expiration: DateTimeOffset.MaxValue)), Policy, Ct);

        var deadline = _clock.GetUtcNow().AddSeconds(10);
        refresh.Expiration = deadline;
        refresh.HasChanged = true;
        if (sendsMetadata)
        {
            refresh.MetadataHasChanged = true;
            refresh.Metadata = new Dictionary<string, string?> { ["etag"] = "old-tag", ["label"] = "kept" };
        }
        refresh.InvokeCallbacks();
        var refreshed = await cache.GetCacheEntryAsync<string>(Key, Policy, Ct);
        refreshed.Expiration.Should().Be(deadline);
        if (sendsMetadata)
        {
            refreshed.Metadata.Should().BeSameAs(refresh.Metadata);
        }

        static Task<GeneratorResult<string>> Confirm(int _, GeneratorContext<string> context, CancellationToken token)
        {
            context.ETag.Should().Be("old-tag");
            return Task.FromResult(context.NotModified());
        }

        _clock.Advance(TimeSpan.FromSeconds(1));
        (await cache.GetOrAddAsync<string, int>(Key, 0, Confirm, Policy, Ct)).Should().Be("old");
        _telemetry.Events.Should().NotContain(e => e.Name == Triggered);

        _clock.Advance(TimeSpan.FromSeconds(8));
        (await cache.GetOrAddAsync<string, int>(Key, 0, Confirm, Policy, Ct)).Should().Be("old");
        await FinishedAsync();
    }

    [Fact]
    public async Task A_background_confirmation_from_another_context_leaves_the_entry_untouched()
    {
        await SeedAsync();
        var expiration = (await ReadAsync()).Expiration;
        Age();
        var saved = GeneratorContext<string>.WithPrevious("old", "old-tag").NotModified();

        (await RefreshConditionallyAsync((_, _) => Task.FromResult(saved))).Should().Be("old");
        await _telemetry.Signal.UntilAsync(() => _telemetry.Events.Any(e => e.Name is Succeeded or "uipath.caching.rehydrate.failed"), Ct);

        _telemetry.Events.Should().Contain(e => e.Name == "uipath.caching.rehydrate.failed");
        (await ReadAsync()).Expiration.Should().Be(expiration);
    }

    [Fact]
    public async Task A_failed_background_conditional_refresh_leaves_the_entry_until_it_expires()
    {
        await SeedAsync();
        Age();

        (await RefreshConditionallyAsync(Fail)).Should().Be("old");
        await FinishedAsync("uipath.caching.rehydrate.failed");
        (await ReadAsync()).Value.Should().Be("old");

        _clock.Advance(TimeSpan.FromMinutes(7));
        var expired = async () => await RefreshConditionallyAsync(Fail);
        await expired.Should().ThrowAsync<InvalidOperationException>().WithMessage("origin failed");

        static Task<GeneratorResult<string>> Fail(GeneratorContext<string> _, CancellationToken token) =>
            Task.FromException<GeneratorResult<string>>(new InvalidOperationException("origin failed"));
    }

    [Fact]
    public async Task A_hit_before_the_threshold_starts_nothing()
    {
        await SeedAsync();
        _clock.Advance(TimeSpan.FromMinutes(47));

        (await RefreshConditionallyAsync(static (_, _) => throw new InvalidOperationException("unexpected generator"))).Should().Be("old");
        _telemetry.Events.Should().NotContain(e => e.Name == Triggered);
    }

    [Fact]
    public async Task A_background_NotModified_after_a_removal_stores_nothing()
    {
        await WhileGeneratingAsync(confirm: true, async () => await _cache.RemoveAsync<string>(Key, Ct));

        (await ReadAsync()).Found.Should().BeFalse();
    }

    [Fact]
    public async Task A_background_NotModified_after_a_write_keeps_the_written_value()
    {
        await WhileGeneratingAsync(confirm: true, async () => { await _cache.SetAsync(Key, "peer", Policy, Ct); });

        (await ReadAsync()).Value.Should().Be("peer");
    }

    [Fact]
    public async Task A_background_Modified_after_a_removal_stores_as_it_does_today()
    {
        await WhileGeneratingAsync(confirm: false, async () => await _cache.RemoveAsync<string>(Key, Ct));

        (await ReadAsync()).Value.Should().Be("new");
    }

    public void Dispose() => _services.Dispose();

    private async Task WhileGeneratingAsync(bool confirm, Func<Task> change)
    {
        await SeedAsync();
        Age();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            await RefreshConditionallyAsync(async (context, token) =>
            {
                entered.SetResult();
                await release.Task.WaitAsync(token);
                return confirm ? context.NotModified() : context.Modified("new");
            });
            _telemetry.Events.Should().Contain(e => e.Name == Triggered);
            await entered.Task.WaitAsync(Ct);
            await change();
        }
        finally
        {
            release.SetResult();
        }

        await FinishedAsync();
    }

    private ValueTask<string?> SeedAsync(DateTimeOffset? expiration = null) =>
        RefreshConditionallyAsync((context, _) => Task.FromResult(context.Modified("old", "old-tag", _clock.GetUtcNow(), expiration)));

    private ValueTask<string?> RefreshConditionallyAsync(Func<GeneratorContext<string>, CancellationToken, Task<GeneratorResult<string>>> generator) =>
        _cache.GetOrAddAsync<string, Func<GeneratorContext<string>, CancellationToken, Task<GeneratorResult<string>>>>(
            Key, generator, static (run, context, token) => run(context, token), Policy, Ct);

    private ValueTask<ICacheEntry<string?>> ReadAsync() => _cache.GetCacheEntryAsync<string>(Key, Policy, Ct);

    private void Age() => _clock.Advance(TimeSpan.FromMinutes(54));

    private Task FinishedAsync(string name = Succeeded)
    {
        _telemetry.Events.Should().Contain(e => e.Name == Triggered);
        return _telemetry.Signal.UntilAsync(() => _telemetry.Events.Any(e => e.Name == name), Ct);
    }
}
