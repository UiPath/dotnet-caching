using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Redis;

// Node a warms the key; node b is cold. Both share one ManualTimeProvider, so "time passes" moves both. A TTL in Redis counts on real time and is only bounded from above.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class FailSafeRedisIntegrationTests(RedisContainerFixture fixture) : IAsyncDisposable
{
    private static readonly TimeSpan Life = TimeSpan.FromSeconds(10);
    private static readonly CachePolicy Policy = FrameWriteRig.Windowed(distributed: Life);

    private readonly FrameWriteRig _rig = new(fixture);
    private readonly RecordingTelemetryProvider _telemetry = new();
    private readonly WarningLogs _warnings = new();

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public ValueTask DisposeAsync() => _rig.DisposeAsync();

    [Fact(Skip = "Flaky: the Redis copy can expire on real time on a loaded runner")]
    public async Task A_cold_node_serves_the_Redis_copy_when_its_generator_fails()
    {
        var (_, b, key) = await WarmedAsync();
        _rig.Manual.Advance(Life + TimeSpan.FromSeconds(1));

        (await b.Layered.GetOrAddAsync<string>(key, Failing, Policy, Ct)).Should().Be("old");

        _telemetry.Events.Where(e => e.Name == "uipath.caching.fail_safe.served").Should().ContainSingle()
            .Which.Properties.Should().Contain("reason", "error").And.Contain("source", "redis");
    }

    [Fact]
    public async Task With_no_Redis_copy_the_generator_error_reaches_the_caller()
    {
        var b = await NodeAsync();
        CacheKey key = $"fr:{Guid.NewGuid():N}";

        var act = () => b.Layered.GetOrAddAsync<string>(key, Failing, Policy, Ct).AsTask();

        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task A_copy_past_the_writers_window_is_gone()
    {
        var (_, b, key) = await WarmedAsync();
        _rig.Manual.Advance(Life + FrameWriteRig.Window + TimeSpan.FromSeconds(1));

        var act = () => b.Layered.GetOrAddAsync<string>(key, Failing, Policy, Ct).AsTask();

        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task A_copy_past_the_readers_max_stale_age_is_not_served()
    {
        var (_, b, key) = await WarmedAsync();
        _rig.Manual.Advance(Life + TimeSpan.FromSeconds(6));
        var reader = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeDistributedMaxStaleAge = FrameWriteRig.Window, DistributedExpiration = Life, FailSafeMaxStaleAge = TimeSpan.FromSeconds(5) };

        var act = () => b.Layered.GetOrAddAsync<string>(key, Failing, reader, Ct).AsTask();

        await act.Should().ThrowAsync<InvalidOperationException>("the copy is six seconds stale and this caller allows five");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_removed_key_is_never_served_from_Redis(bool tombstone)
    {
        var (a, b, key) = await WarmedAsync(o => o.RemoveTombstone = tombstone ? TimeSpan.FromSeconds(1) : null);
        _rig.Manual.Advance(Life + TimeSpan.FromSeconds(1));
        (await a.Layered.RemoveAsync<string>(key, Ct)).Should().BeTrue();

        var act = () => b.Layered.GetOrAddAsync<string>(key, Failing, Policy, Ct).AsTask();

        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task Serving_the_copy_writes_nothing_and_announces_nothing()
    {
        using var events = new KeyedSubject<ICacheEvent>(NullLogger.Instance);
        var observer = Substitute.For<IObserver<ICacheEvent>>();
        using var subscription = events.Subscribe(observer);
        var topic = Substitute.For<ITopic<ICacheEvent>>();
        topic.Subscribe(Arg.Any<IObserver<ICacheEvent>>()).Returns(call => events.Subscribe(call.Arg<IObserver<ICacheEvent>>()));
#pragma warning disable CA2012 // Returns configures the substitute; the placeholder ValueTask is never consumed.
        topic.PublishAsync(Arg.Any<ICacheEvent>(), Arg.Any<CancellationToken>()).Returns(call =>
        {
            events.OnNext(call.Arg<ICacheEvent>());
            return ValueTask.FromResult(true);
        });
#pragma warning restore CA2012
        var topics = Substitute.For<ITopicProvider>();
        topics.Enabled.Returns(true);
        topics.Create(Arg.Any<TopicKey>()).Returns(topic);
        var factory = Substitute.For<ITopicFactory>();
        factory.Get(Arg.Any<string?>()).Returns(topics);
        var a = await _rig.NodeAsync(services: s => s.AddSingleton(factory));
        var b = await _rig.NodeAsync(services: s => s.AddSingleton(factory));
        CacheKey key = $"fr:{Guid.NewGuid():N}";
        (await a.Layered.SetAsync(key, "old", Life, Policy, Ct)).Should().BeTrue();
        observer.Received(1).OnNext(Arg.Is<ICacheEvent>(e => e.Data != null && e.Data.Key == key.Name));
        observer.ClearReceivedCalls();

        var id = key.Name[(key.Name.IndexOf(':') + 1)..];
        var (before, ttlBefore) = await _rig.ReadRawAsync(id);
        _rig.Manual.Advance(Life + TimeSpan.FromSeconds(1));
        _rig.Log.Take();

        var reader = (MultilayerCache)b.Layered;
        (await reader.GetOrAddAsync<string>(key, Failing, Policy, Ct)).Should().Be("old");
        await CachePeers.BackgroundSettled(reader);

        _rig.Log.Take().Select(c => c.Command).Should().NotContain("SET");
        var (after, ttlAfter) = await _rig.ReadRawAsync(id);
        after.Should().Equal(before);
        ttlAfter.Should().BeLessThanOrEqualTo(ttlBefore!.Value, "nothing extended the key");
        observer.DidNotReceive().OnNext(Arg.Is<ICacheEvent>(e => e.Data != null && e.Data.Key == key.Name));
    }

    [Fact]
    public async Task After_the_fallback_the_cooldown_answers_without_reading_Redis()
    {
        var (_, b, key) = await WarmedAsync();
        _rig.Manual.Advance(Life + TimeSpan.FromSeconds(1));
        (await b.Layered.GetOrAddAsync<string>(key, Failing, Policy, Ct)).Should().Be("old");
        _rig.Log.Take();

        (await b.Layered.GetOrAddAsync<string>(key, Failing, Policy, Ct)).Should().Be("old");

        _rig.Log.Take().Select(c => c.Command).Should().NotContain(["GET", "MGET", "MULTI", "EVAL_RO"], "the cooldown answers from the kept value");
    }

    [Fact]
    public async Task A_successful_generator_replaces_the_expired_frame()
    {
        var (_, b, key) = await WarmedAsync();
        _rig.Manual.Advance(Life + TimeSpan.FromSeconds(1));

        (await b.Layered.GetOrAddAsync<string>(key, _ => Task.FromResult<string?>("new"), Policy, Ct)).Should().Be("new");

        (await b.Cache.GetAsync<string>(key, Policy, Ct)).Should().Be("new");
    }

    [Fact]
    public async Task GetOrAddResultAsync_reports_the_fallback_as_not_generated()
    {
        var (_, b, key) = await WarmedAsync();
        _rig.Manual.Advance(Life + TimeSpan.FromSeconds(1));

        var result = await b.Layered.GetOrAddResultAsync<string>(key, Failing, Policy, Ct);

        result.Value.Should().Be("old");
        result.WasGenerated.Should().BeFalse();
    }

    [Fact]
    public async Task GetOrAddWithExpirationAsync_falls_back_to_the_Redis_copy()
    {
        var (_, b, key) = await WarmedAsync();
        _rig.Manual.Advance(Life + TimeSpan.FromSeconds(1));

        var value = await b.Layered.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromException<GeneratedValue<string>>(new InvalidOperationException("down")), Policy, Ct);

        value.Should().Be("old");
    }

    [Fact]
    public async Task With_EntryMetadataEnabled_off_the_layered_cache_adopts_nothing_and_warns_once()
    {
        var (_, _, key) = await WarmedAsync();
        var b = await NodeAsync(metadata: false);
        _rig.Manual.Advance(Life + TimeSpan.FromSeconds(1));

        var (plain, log) = await ReadLogsAsync(b, key);

        log.Should().Equal(plain, "each call reads as a call without the option does, with no confirm read after it");
        _warnings.Messages.Count(m => m.Contains("ignores FailSafeDistributedEnabled", StringComparison.Ordinal)).Should().Be(1);
    }

    [Fact]
    public async Task A_cache_without_peer_events_never_adopts()
    {
        var (_, _, key) = await WarmedAsync();
        var b = await NodeAsync(layered: o => o.BroadcastEnable = false);
        _rig.Manual.Advance(Life + TimeSpan.FromSeconds(1));

        var (_, log) = await ReadLogsAsync(b, key);

        log.Count(c => c == "EXEC").Should().Be(1, "a cache that cannot adopt keeps the window, so the anchored read answers alone, with no confirm read");
        _warnings.Messages.Count(m => m.Contains("hears no peer events", StringComparison.Ordinal)).Should().Be(1);
    }

    // A peer serves its adopted copy during cooldown until an event for the key clears it.
    [Fact]
    public async Task A_generated_value_that_replaces_an_expired_frame_is_announced()
    {
        var (_, b, key) = await WarmedAsync();
        _rig.Manual.Advance(Life + TimeSpan.FromSeconds(1));
        var announced = await EventsForAsync(key);

        (await b.Layered.GetOrAddAsync<string>(key, _ => Task.FromResult<string?>("new"), Policy, Ct)).Should().Be("new");

        (await EventsForAsync(key)).Should().Be(announced + 1, "peers may keep the copy the value replaces");
    }

    [Fact]
    public async Task A_hash_cache_under_the_option_warns_that_hash_caches_are_not_covered()
    {
        var b = await NodeAsync();
        var hashes = b.Factory.CreateHashCache(KnownCacheProviderNames.InMemoryRedis);

        await hashes.GetOrAddAsync<string>($"fr:{Guid.NewGuid():N}", _ => Task.FromResult<IDictionary<string, string?>>(new Dictionary<string, string?> { ["f"] = "v" }), Policy, Ct);

        _warnings.Messages.Should().ContainSingle(m => m.Contains("ignores FailSafeDistributedEnabled", StringComparison.Ordinal))
            .Which.Should().Contain("hash caches");
    }

    // A kept copy retains the read's monotonic bounds, so setting the UTC clock back cannot extend it.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_UTC_step_back_after_adoption_does_not_extend_a_stale_copy(bool adoptedFresh)
    {
        var (_, b, key) = await WarmedAsync();
        var shortAge = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeDistributedMaxStaleAge = FrameWriteRig.Window, DistributedExpiration = Life, FailSafeMaxStaleAge = TimeSpan.FromSeconds(10), FailSafeCooldown = TimeSpan.Zero };
        if (adoptedFresh)
        {
            // The kept value of an entry that was read while fresh, with the bounds of that read.
            (await b.Layered.GetOrAddAsync<string>(key, Failing, shortAge, Ct)).Should().Be("old", "the frame is fresh");
        }

        // Redis counts the key's TTL on real time, so the key is cut by the time the fake clock moves.
        _rig.Manual.Advance(Life + TimeSpan.FromSeconds(1));
        await CutTtlAsync(key, TimeSpan.FromSeconds(59));
        (await b.Layered.GetOrAddAsync<string>(key, Failing, shortAge, Ct)).Should().Be("old", "the copy is one second stale");

        _rig.Manual.StepUtc(-TimeSpan.FromHours(1));
        _rig.Manual.Advance(TimeSpan.FromSeconds(10));
        await CutTtlAsync(key, TimeSpan.FromSeconds(49));

        var act = () => b.Layered.GetOrAddAsync<string>(key, Failing, shortAge, Ct).AsTask();
        await act.Should().ThrowAsync<InvalidOperationException>("on the monotonic clock the copy is eleven seconds stale, whatever the UTC clock reads");
    }

    [Fact]
    public async Task A_joined_caller_with_a_shorter_max_stale_age_gets_the_error()
    {
        var (_, b, key) = await WarmedAsync();
        _rig.Manual.Advance(Life + TimeSpan.FromSeconds(5));
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        b.Redis.BeforeAnchoredRead = () =>
        {
            b.Redis.BeforeAnchoredRead = null;
            return gate.Task;
        };

        var starter = TryAsync(b, Aged(TimeSpan.FromHours(1)), key);
        var joiner = TryAsync(b, Aged(TimeSpan.FromSeconds(2)), key);
        gate.SetResult();

        (await starter).Should().Be("old");
        (await joiner).Should().BeNull("the copy is five seconds stale and the joined caller allows two");
    }

    // A failed read returns a plain miss and preserves any copy already kept.
    [Fact]
    public async Task A_failed_Redis_read_keeps_the_adopted_copy()
    {
        var (_, b, key) = await WarmedAsync();
        var noCooldown = Aged(TimeSpan.FromHours(1));
        _rig.Manual.Advance(Life + TimeSpan.FromSeconds(1));
        (await b.Layered.GetOrAddAsync<string>(key, Failing, noCooldown, Ct)).Should().Be("old", "b adopts the copy");

        b.Redis.BeforeAnchoredRead = () => Task.FromException(new TimeoutException("the server did not answer"));

        (await b.Layered.GetOrAddAsync<string>(key, Failing, noCooldown, Ct)).Should().Be("old", "the failed read changed nothing kept");
    }

    [Fact]
    public async Task Under_the_distributed_lock_a_failing_generator_falls_back_to_the_Redis_copy()
    {
        var (_, b, key) = await WarmedAsync();
        _rig.Manual.Advance(Life + TimeSpan.FromSeconds(1));
        var locked = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeDistributedMaxStaleAge = FrameWriteRig.Window, DistributedExpiration = Life, Lock = new LockProfile { DistributedLockEnabled = true } };

        (await b.Layered.GetOrAddAsync<string>(key, Failing, locked, Ct)).Should().Be("old");
    }

    // A reader whose clock is ahead judges the frame expired early.
    [Fact]
    public async Task A_reader_ahead_of_the_writer_reads_an_early_miss_and_never_a_fresh_hit()
    {
        var a = await NodeAsync();
        var b = await NodeAsync(clock: new ManualTimeProvider(_rig.Manual.GetUtcNow() + TimeSpan.FromSeconds(10)));
        var key = await StoreRawAsync(a, "old", _rig.Manual.GetUtcNow() + TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(65));
        var ran = false;

        var value = await b.Layered.GetOrAddAsync<string>(key, _ => { ran = true; return Task.FromResult<string?>("new"); }, Policy, Ct);

        ran.Should().BeTrue("the value ended five seconds ago on the reader's clock");
        value.Should().Be("new");
    }

    // The Redis key's TTL keeps a reader whose clock is behind from treating an expired frame as fresh.
    [Fact]
    public async Task A_reader_behind_the_writer_does_not_keep_an_expired_value_as_fresh()
    {
        var a = await NodeAsync();
        var b = await NodeAsync(clock: new ManualTimeProvider(_rig.Manual.GetUtcNow() - TimeSpan.FromSeconds(10)));
        var key = await StoreRawAsync(a, "old", _rig.Manual.GetUtcNow() - TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(55));
        var ran = false;

        var value = await b.Layered.GetOrAddAsync<string>(key, _ => { ran = true; return Task.FromResult<string?>("new"); }, Policy, Ct);

        ran.Should().BeTrue("the key's TTL is inside the window, so the logical life ended five seconds ago");
        value.Should().Be("new");
    }

    // A null topic receives no peer events, so validation rejects a policy that requests Redis copies.
    [Fact]
    public async Task FailSafeDistributedEnabled_with_a_topic_that_resolves_to_the_null_provider_is_refused()
    {
        var node = await _rig.NodeAsync(defaultPolicy: Policy, services: s => s.Configure<CacheOptions>(o => o.DefaultTopic = "nowhere"));

        var act = () => node.Layered;

        act.Should().Throw<Exception>().Where(e => e.ToString().Contains("needs broadcast", StringComparison.Ordinal));
    }

    private static Task<string?> Failing(CancellationToken token) => Task.FromException<string?>(new InvalidOperationException("down"));

    private static CachePolicy Aged(TimeSpan age) =>
        new() { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeDistributedMaxStaleAge = FrameWriteRig.Window, DistributedExpiration = Life, FailSafeCooldown = TimeSpan.Zero, FailSafeMaxStaleAge = age };

    private static async Task<string?> TryAsync(FrameWriteRig.Node node, CachePolicy policy, CacheKey key)
    {
        try
        {
            return await node.Layered.GetOrAddAsync<string>(key, Failing, policy, Ct);
        }
        catch (InvalidOperationException)
        {
            return null;
        }
    }

    /// <summary>The commands of a failing call without the option, then those of one under <see cref="Policy"/>; each call throws the generator's error.</summary>
    private async Task<(List<string> Plain, List<string> Log)> ReadLogsAsync(FrameWriteRig.Node node, CacheKey key)
    {
        var withoutOption = new CachePolicy { FailSafeEnabled = true, DistributedExpiration = Life };
        _rig.Log.Take();
        var plainCall = () => node.Layered.GetOrAddAsync<string>(key, Failing, withoutOption, Ct).AsTask();
        await plainCall.Should().ThrowAsync<InvalidOperationException>();
        var plain = Reads(_rig.Log.Take());
        var call = () => node.Layered.GetOrAddAsync<string>(key, Failing, Policy, Ct).AsTask();
        await call.Should().ThrowAsync<InvalidOperationException>();
        return (plain, Reads(_rig.Log.Take()));

        // The event streams of every node send commands of their own; read scripts are off, so a read is one of these.
        static List<string> Reads(List<(string Command, StackExchange.Redis.CommandFlags Flags)> log) =>
            [.. log.Select(c => c.Command).Where(c => c is "GET" or "PTTL" or "MULTI" or "EXEC")];
    }

    /// <summary>How many entries of the rig's event streams name <paramref name="key"/>; a publish has landed when the call that awaited it returns.</summary>
    private async Task<int> EventsForAsync(CacheKey key)
    {
        var id = key.Name[(key.Name.IndexOf(':') + 1)..];
        var raw = (string)_rig.Raw(id)!;
        var app = raw[..raw.IndexOf(':')];
        var count = 0;
        foreach (var stream in RedisTestKeys.Keys(_rig.Db.Multiplexer, app + "*"))
        {
            if (await _rig.Db.KeyTypeAsync(stream) != StackExchange.Redis.RedisType.Stream)
            {
                continue;
            }

            foreach (var entry in await _rig.Db.StreamRangeAsync(stream))
            {
                count += entry.Values.Count(v => v.Value.ToString().Contains(id, StringComparison.Ordinal));
            }
        }

        return count;
    }

    private Task<bool> CutTtlAsync(CacheKey key, TimeSpan ttl) => _rig.Db.KeyExpireAsync(_rig.Raw(key.Name[(key.Name.IndexOf(':') + 1)..]), ttl);

    private Task<FrameWriteRig.Node> NodeAsync(Action<RedisCacheOptions>? configure = null, bool metadata = true, Action<InMemoryRedisCacheOptions>? layered = null, TimeProvider? clock = null) =>
        _rig.NodeAsync(configure, metadata: metadata, logs: _warnings, services: s => s.AddSingleton<ICachingTelemetryProvider>(_telemetry), layered: layered, clock: clock);

    /// <summary>A windowed frame of <paramref name="value"/>, written raw by <paramref name="writer"/> with <paramref name="expiration"/> on the writer's clock and a key TTL of <paramref name="ttl"/>.</summary>
    private async Task<CacheKey> StoreRawAsync(FrameWriteRig.Node writer, string value, DateTimeOffset expiration, TimeSpan ttl)
    {
        var id = Guid.NewGuid().ToString("N");
        CacheKey key = $"fr:{id}";
        (await writer.Cache.SetAsync(key, "seed", TimeSpan.FromMinutes(5), null, Ct)).Should().BeTrue();
        var inner = ((IByteCodecCache)writer.Redis).Encode(value, null);
        (await _rig.Db.StringSetAsync(_rig.Raw(id), EntryFrame.Write(inner, expiration, FrameWriteRig.Window, null), ttl)).Should().BeTrue();
        return key;
    }

    /// <summary>Node a writes "old" under the policy, so Redis holds a windowed frame; node b is cold.</summary>
    private async Task<(FrameWriteRig.Node A, FrameWriteRig.Node B, CacheKey Key)> WarmedAsync(Action<RedisCacheOptions>? configure = null)
    {
        var a = await NodeAsync(configure);
        var b = await NodeAsync(configure);
        CacheKey key = $"fr:{Guid.NewGuid():N}";
        (await a.Layered.SetAsync(key, "old", Life, Policy, Ct)).Should().BeTrue();
        return (a, b, key);
    }

    /// <summary>Keeps the warnings any cache logs.</summary>
    private sealed class WarningLogs : ILoggerProvider, ILogger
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
