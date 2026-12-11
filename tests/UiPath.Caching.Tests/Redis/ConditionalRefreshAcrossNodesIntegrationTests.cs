using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Broadcast;
using UiPath.Caching.Locking;
using UiPath.Caching.Redis;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Redis;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class ConditionalRefreshAcrossNodesIntegrationTests(RedisContainerFixture fixture) : IAsyncDisposable
{
    private const string Tag = "tag-from-a";
    private const string NewTag = "new-tag-from-a";
    private static readonly TimeSpan Life = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan Second = TimeSpan.FromSeconds(1);
    private static readonly CachePolicy Policy = new() { DistributedExpiration = Life };
    private static readonly CachePolicy FailSafe = FrameWriteRig.Windowed(distributed: Life);

    private readonly FrameWriteRig _rig = new(fixture);
    private readonly RecordingTelemetryProvider _telemetry = new();
    private readonly CacheKey _key = new($"validators-peer:{Guid.NewGuid():N}");

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public ValueTask DisposeAsync() => _rig.DisposeAsync();

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_second_node_gets_the_validators_with_the_value(bool readerWritesFrames, bool windowed)
    {
        var a = await NodeAsync();
        var b = await NodeAsync(readerWritesFrames);
        var policy = windowed ? FailSafe : Policy;
        var modified = DateTimeOffset.FromUnixTimeMilliseconds(_rig.Manual.GetUtcNow().ToUnixTimeMilliseconds());
        await SeedAsync(a.Layered, policy, modified: modified);

        await AssertLocallyAdoptedAsync(b.Layered, policy);
        EntryValidators.Of((await b.Layered.GetCacheEntryAsync<string>(_key, policy, Ct)).Metadata)!.LastModified.Should().Be(modified);
    }

    [Fact]
    public async Task A_second_node_refreshes_conditionally_in_the_background_with_the_first_nodes_ETag()
    {
        ControlTtl();
        var (a, b) = await NodesAsync();
        var policy = Rehydrating(Life);
        await SeedAsync(a, policy);
        await AssertLocallyAdoptedAsync(b, policy);
        Age(TimeSpan.FromSeconds(9), Second);

        await AssertBackgroundContextAsync(b, policy);
    }

    [Fact]
    public async Task A_background_refresh_uses_the_newer_ETag_for_the_same_payload()
    {
        ControlTtl();
        var (a, b) = await NodesAsync();
        var policy = Rehydrating(Life);
        await SeedAsync(a, policy);
        await AssertLocallyAdoptedAsync(b, policy);
        await ReplaceTagAsync();
        Age(TimeSpan.FromSeconds(9), Second);

        await AssertBackgroundContextAsync(b, policy, NewTag);
    }

    [Fact]
    public async Task A_short_generated_expiration_does_not_trigger_an_immediate_conditional_refresh_on_the_second_node()
    {
        ControlTtl();
        var (a, b) = await NodesAsync();
        var policy = Rehydrating(TimeSpan.FromHours(1));
        await SeedAsync(a, policy, _rig.Manual.GetUtcNow() + Life);
        Age(Second, TimeSpan.FromSeconds(9));

        (await RefreshConditionallyAsync(b, policy, UnexpectedGenerator)).Should().Be("value");
        _telemetry.Events.Should().NotContain(e => e.Name == "uipath.caching.rehydrate.triggered");

        Age(Second, TimeSpan.FromSeconds(8));
        (await RefreshConditionallyAsync(b, policy, UnexpectedGenerator)).Should().Be("value");
        _telemetry.Events.Should().NotContain(e => e.Name == "uipath.caching.rehydrate.triggered");

        Age(TimeSpan.FromSeconds(7), Second);
        await AssertBackgroundContextAsync(b, policy);
    }

    [Fact]
    public async Task A_second_node_uses_the_policy_duration_for_an_adopted_value_without_validators()
    {
        ControlTtl();
        var (a, b) = await NodesAsync();
        var policy = Rehydrating(TimeSpan.FromHours(1));
        (await a.SetAsync(_key, "value", Life, policy, Ct)).Should().BeTrue();
        (await b.GetAsync<string>(_key, policy, Ct)).Should().Be("value");
        (await b.GetCacheEntryAsync<string>(_key, policy, Ct)).Metadata.Should().BeNull();

        await AssertBackgroundContextAsync(b, policy, expectedTag: null);
    }

    [Fact]
    public async Task A_cold_node_uses_the_Redis_copy_for_conditional_refresh()
    {
        var (a, b) = await NodesAsync(readerHearsPeers: true);
        await SeedAsync(a, FailSafe);
        _rig.Manual.Advance(Life + Second);
        var deadline = _rig.Manual.GetUtcNow() + Life;
        GeneratorContext<string> seen = default;

        (await RefreshConditionallyAsync(b, FailSafe, (context, _) =>
        {
            seen = context;
            return Task.FromResult(context.NotModified(deadline));
        })).Should().Be("value");

        AssertContext(seen, Tag);
        var (bytes, _) = await _rig.ReadRawAsync(_key.Name);
        EntryFrame.TryRead(bytes, out var frame).Should().BeTrue();
        frame.Expiration.Should().Be(DateTimeOffset.FromUnixTimeMilliseconds(deadline.ToUnixTimeMilliseconds()));
        frame.ETag.Should().Be(Tag);
    }

    [Fact]
    public async Task A_cold_node_whose_conditional_refresh_fails_serves_the_Redis_copy()
    {
        var (a, b) = await NodesAsync(readerHearsPeers: true);
        await SeedAsync(a, FailSafe);
        _rig.Manual.Advance(Life + Second);
        GeneratorContext<string> seen = default;

        (await RefreshConditionallyAsync(b, FailSafe, (context, _) =>
        {
            seen = context;
            return Task.FromException<GeneratorResult<string>>(new InvalidOperationException("source unavailable"));
        })).Should().Be("value");

        AssertContext(seen, Tag);
        _telemetry.Events.Should().Contain(e => e.Name == "uipath.caching.fail_safe.served" && e.Properties!["source"] == "redis");
    }

    [Fact]
    public async Task A_peer_refresh_keeps_the_validators()
    {
        var redisA = await NodeAsync();
        var redisB = await NodeAsync();
        var bus = new EntryFrameRefreshEventIntegrationTests.Bus();
        using var a = bus.Add("a", redisA, _rig);
        using var b = bus.Add("b", redisB, _rig);
        await SeedAsync(a.Cache, Policy);
        (await b.Cache.GetAsync<string>(_key, Policy, Ct)).Should().Be("value");
        b.Holds(_key).Should().BeTrue();

        (await a.Cache.RefreshAsync<string>(_key, TimeSpan.FromMinutes(5), Policy, Ct)).Should().BeTrue();
        b.Holds(_key).Should().BeFalse();
        await AssertLocallyAdoptedAsync(b.Cache, Policy);
    }

    [Fact]
    public async Task A_queued_peer_reread_keeps_the_new_frames_validators()
    {
        ControlTtl();
        var redisA = await NodeAsync();
        var redisB = await NodeAsync();
        var bus = new EntryFrameRefreshEventIntegrationTests.Bus();
        using var a = bus.Add("a", redisA, _rig);
        using var b = bus.Add("b", redisB, _rig, _telemetry);
        await SeedAsync(a.Cache, Policy);
        await AssertLocallyAdoptedAsync(b.Cache, Policy);

        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        b.Cache.PeerRefreshHold = release.Task;
        try
        {
            await ReplaceTagAsync();
            await bus.PublishAsync(new CacheEvent
            {
                Id = Guid.NewGuid().ToString(),
                Source = new Uri("urn:node:a"),
                Type = KnownEventTypes.CacheSet,
                Data = new CacheEventData(_key.Name),
            });
            b.Holds(_key).Should().BeTrue("the peer keeps its held copy while the reread is queued");
            b.Cache.RunsInFlight.Should().Be(1, "the peer write queued a reread");
        }
        finally
        {
            release.SetResult();
        }

        await _telemetry.Signal.UntilAsync(
            () => _telemetry.Metrics.Any(m => m.Name is "uipath.caching.peer_refresh.kept" or "uipath.caching.peer_refresh.dropped" or "uipath.caching.peer_refresh.discarded"),
            Ct);
        _telemetry.Metrics.Should().Contain(m => m.Name == "uipath.caching.peer_refresh.kept");
        _rig.Log.Take();
        var entry = await b.Cache.GetCacheEntryAsync<string>(_key, Policy, Ct);
        entry.Value.Should().Be("value");
        entry.Metadata.Should().Contain(EntryValidators.ETagKey, NewTag);
        _rig.Log.Take().Should().BeEmpty("the queued reread already installed the replacement");
    }

    [Fact]
    public async Task A_second_node_reads_the_validators_of_a_value_with_no_expiry()
    {
        var (a, b) = await NodesAsync();
        var policy = Rehydrating(Life);
        await SeedAsync(a, policy, DateTimeOffset.MaxValue);
        await AssertLocallyAdoptedAsync(b, policy);
        (await b.GetCacheEntryAsync<string>(_key, policy, Ct)).Expiration.Should().Be(DateTimeOffset.MaxValue);

        // Give the local copy a finite deadline so that it can trigger rehydration, then persist the Redis copy before the stamped read.
        (await b.RefreshAsync<string>(_key, Life, policy, Ct)).Should().BeTrue();
        // The server counts the key's TTL on real time, so the read is given the full life for the fake clock to use up.
        _rig.ReadTtl = static () => Life;
        (await b.GetAsync<string>(_key, policy, Ct)).Should().Be("value");
        _rig.ReadTtl = null;
        (await _rig.Db.KeyPersistAsync(_rig.Raw(_key.Name))).Should().BeTrue();
        _rig.Manual.Advance(TimeSpan.FromSeconds(9));

        await AssertBackgroundContextAsync(b, policy);
    }

    [Fact]
    public async Task A_fill_that_loses_to_a_fresh_frame_adopts_the_value_without_validators()
    {
        var (a, b) = await NodesAsync();
        (await RefreshConditionallyAsync(b, Policy, async (context, _) =>
        {
            await SeedAsync(a, Policy);
            return context.Modified("loser", "tag-from-b");
        })).Should().Be("value");

        (await b.GetCacheEntryAsync<string>(_key, Policy, Ct)).Metadata.Should().BeNull();
    }

    private static CachePolicy Rehydrating(TimeSpan life) =>
        new() { DistributedExpiration = life, RehydrateEnabled = true, Rehydrate = new RehydrateOptions { Threshold = 0.8 } };

    private static void AssertContext(GeneratorContext<string> context, string? expectedTag)
    {
        context.HasPreviousValue.Should().BeTrue();
        context.PreviousValue.Should().Be("value");
        context.ETag.Should().Be(expectedTag);
    }

    private static Task<GeneratorResult<string>> UnexpectedGenerator(GeneratorContext<string> context, CancellationToken token) =>
        throw new InvalidOperationException("The value is below its conditional refresh threshold.");

    private async Task AssertLocallyAdoptedAsync(ICache cache, CachePolicy policy)
    {
        (await cache.GetAsync<string>(_key, policy, Ct)).Should().Be("value");
        var entry = await cache.GetCacheEntryAsync<string>(_key, policy, Ct);
        entry.Value.Should().Be("value");
        entry.Metadata.Should().Contain(EntryValidators.ETagKey, Tag);
    }

    private async Task AssertBackgroundContextAsync(ICache cache, CachePolicy policy, string? expectedTag = Tag)
    {
        GeneratorContext<string> seen = default;
        (await RefreshConditionallyAsync(cache, policy, (context, _) =>
        {
            seen = context;
            return Task.FromResult(context.NotModified());
        })).Should().Be("value");
        _telemetry.Events.Should().Contain(e => e.Name == "uipath.caching.rehydrate.triggered");
        await _telemetry.Signal.UntilAsync(
            () => _telemetry.Events.Any(e => e.Name is "uipath.caching.rehydrate.succeeded" or "uipath.caching.rehydrate.failed" or "uipath.caching.rehydrate.adopted"),
            Ct);
        _telemetry.Events.Should().Contain(e => e.Name == "uipath.caching.rehydrate.succeeded");
        AssertContext(seen, expectedTag);
    }

    private void ControlTtl()
    {
        _rig.KeepWrittenKeysAlive();
        _rig.ReadTtl = static () => Life;
    }

    private void Age(TimeSpan elapsed, TimeSpan keyLife)
    {
        _rig.Manual.Advance(elapsed);
        _rig.ReadTtl = () => keyLife;
    }

    private async Task ReplaceTagAsync()
    {
        var (bytes, _) = await _rig.ReadRawAsync(_key.Name);
        EntryFrame.TryRead(bytes, out var previous).Should().BeTrue();
        var replacement = EntryFrame.Write(previous.Inner.Span, previous.Expiration, previous.Window, EntryValidators.From(NewTag, null));
        (await _rig.Db.StringSetAsync(_rig.Raw(_key.Name), replacement, TimeSpan.FromHours(1))).Should().BeTrue();
    }

    private Task<FrameWriteRig.Node> NodeAsync(bool metadata = true, bool hearsPeers = false) =>
        _rig.NodeAsync(
            configure: options => options.AwaitRefresh = true,
            metadata: metadata,
            services: collection => collection.AddSingleton<IDistributedLock>(NullDistributedLock.Instance)
                .AddSingleton<ICachingTelemetryProvider>(_telemetry),
            layered: options =>
            {
                options.BroadcastEnable = hearsPeers;
                options.ClearLocalOnReconnect = false;
            });

    // Keep the seed write from racing the cold reader's stale admission. The reader still subscribes when fail-safe requires it.
    private async Task<(ICache A, ICache B)> NodesAsync(bool readerHearsPeers = false) =>
        ((await NodeAsync()).Layered, (await NodeAsync(hearsPeers: readerHearsPeers)).Layered);

    private async Task SeedAsync(ICache cache, CachePolicy policy, DateTimeOffset? expiration = null, DateTimeOffset? modified = null) =>
        (await RefreshConditionallyAsync(cache, policy, (context, _) => Task.FromResult(context.Modified("value", Tag, modified, expiration)))).Should().Be("value");

    private ValueTask<string?> RefreshConditionallyAsync(ICache cache, CachePolicy policy, Func<GeneratorContext<string>, CancellationToken, Task<GeneratorResult<string>>> generator) =>
        cache.GetOrAddAsync<string, Func<GeneratorContext<string>, CancellationToken, Task<GeneratorResult<string>>>>(
            _key, generator, static (run, context, token) => run(context, token), policy, Ct);
}
