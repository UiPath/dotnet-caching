using System.Globalization;
using System.Net;
using System.Reflection;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Redis;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Broadcast;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class RedisStreamHealthMaintainerIntegrationTests(RedisContainerFixture fixture)
{
    private static readonly ManualTimeProvider Clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));

    // A mocked IServer cannot model how StackExchange.Redis builds the message, which is where this failed.
    [Fact]
    public async Task A_stream_is_discovered_through_the_per_primary_scan()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.StreamsUsable, RedisContainerFixture.StreamsSkipReason);

        var cacheOptions = new CacheOptions { Enabled = true, KeyNamespace = $"it{Guid.NewGuid():N}"[..10] };
        var streamKey = new PrefixStrategy(RedisKeyspaces.Streams, cacheOptions).GetRedisKey("topic");
        var telemetry = new RecordingTelemetryProvider();

        using var connector = NewConnector();
        await connector.ConnectAsync(TestContext.Current.CancellationToken);
        await connector.Database.StreamAddAsync(streamKey, "field", "value");

        try
        {
            connector.GetPrimaries().Should().NotBeEmpty("the per-primary path is the one under test");

            var maintainer = new RedisStreamHealthMaintainer(
                connector,
                telemetry,
                Options.Create(new RedisStreamsTopicOptions { TrackStatistics = true, MaintainerEnabled = true }),
                Options.Create(new RedisCacheOptions { Enabled = true }),
                Options.Create(cacheOptions),
                NullLogger<RedisStreamHealthMaintainer>.Instance,
                Clock);

            maintainer.Initialize();
            await maintainer.CheckStreamsAsync(TestContext.Current.CancellationToken);

            telemetry.Metrics
                .Where(metric => metric.Name == Metrics.StreamLength)
                .Should().Contain(metric => metric.Properties!["stream"] == streamKey.ToString());
        }
        finally
        {
            await connector.Database.KeyDeleteAsync(streamKey);
        }
    }

    [Theory]
    [InlineData(false, "{{{0}}}:")]
    [InlineData(true, "{{{0}}}:")]
    public async Task A_stream_under_the_connector_prefix_is_discovered_when_KeyPrefix_is_not_set(bool decorated, string prefixFormat)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.StreamsUsable, RedisContainerFixture.StreamsSkipReason);

        // decorated hides the StackExchange.Redis wrapper from the reflection read, leaving only the probe.
        var cacheOptions = new CacheOptions { Enabled = true, KeyNamespace = $"it{Guid.NewGuid():N}"[..10] };
        var streamKey = new PrefixStrategy(RedisKeyspaces.Streams, cacheOptions).GetRedisKey("topic");
        var telemetry = new RecordingTelemetryProvider();

        using var inner = NewConnector();
        await inner.ConnectAsync(TestContext.Current.CancellationToken);
        using var connector = new PrefixingConnector(inner, string.Format(CultureInfo.InvariantCulture, prefixFormat, cacheOptions.KeyNamespace), decorated);
        await connector.Database.StreamAddAsync(streamKey, "field", "value");

        try
        {
            var maintainer = new RedisStreamHealthMaintainer(
                connector,
                telemetry,
                Options.Create(new RedisStreamsTopicOptions { TrackStatistics = true, MaintainerEnabled = true }),
                Options.Create(new RedisCacheOptions { Enabled = true }),
                Options.Create(cacheOptions),
                NullLogger<RedisStreamHealthMaintainer>.Instance,
                Clock);

            maintainer.Initialize();
            await maintainer.CheckStreamsAsync(TestContext.Current.CancellationToken);

            telemetry.Metrics
                .Where(metric => metric.Name == Metrics.StreamLength)
                .Should().Contain(metric => metric.Properties!["stream"] == streamKey.ToString());
        }
        finally
        {
            await connector.Database.KeyDeleteAsync(streamKey);
        }
    }

    // Proves the fix only against a cluster connection string: on a standalone server the routed SCAN already reaches every key.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Every_stream_is_discovered_through_a_connector_that_does_not_implement_GetPrimaries(bool decorated)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.StreamsUsable, RedisContainerFixture.StreamsSkipReason);

        var cacheOptions = new CacheOptions { Enabled = true, KeyNamespace = $"it{Guid.NewGuid():N}"[..10] };
        var keyStrategy = new PrefixStrategy(RedisKeyspaces.Streams, cacheOptions);
        var streamKeys = Enumerable.Range(0, 12).Select(i => keyStrategy.GetRedisKey($"topic{i}")).ToArray();
        var telemetry = new RecordingTelemetryProvider();

        using var inner = NewConnector();
        await inner.ConnectAsync(TestContext.Current.CancellationToken);
        using var connector = new PrefixingConnector(inner, $"{cacheOptions.KeyNamespace}:", decorated, exposePrimaries: false);
        foreach (var streamKey in streamKeys)
        {
            await connector.Database.StreamAddAsync(streamKey, "field", "value");
        }

        try
        {
            connector.GetPrimaries().Should().BeEmpty("the multiplexer fallback is the path under test");

            var maintainer = new RedisStreamHealthMaintainer(
                connector,
                telemetry,
                Options.Create(new RedisStreamsTopicOptions { TrackStatistics = true, MaintainerEnabled = true }),
                Options.Create(new RedisCacheOptions { Enabled = true }),
                Options.Create(cacheOptions),
                NullLogger<RedisStreamHealthMaintainer>.Instance,
                Clock);

            maintainer.Initialize();
            await maintainer.CheckStreamsAsync(TestContext.Current.CancellationToken);

            telemetry.Metrics
                .Where(metric => metric.Name == Metrics.StreamLength)
                .Select(metric => metric.Properties!["stream"])
                .Should().BeEquivalentTo(streamKeys.Select(key => key.ToString()));
        }
        finally
        {
            foreach (var streamKey in streamKeys)
            {
                await connector.Database.KeyDeleteAsync(streamKey);
            }
        }
    }

    // The routed SCAN ran in the connector's database; a per-primary SCAN must not fall back to the default one.
    [Fact]
    public async Task A_stream_in_a_non_default_database_is_discovered_through_a_connector_that_does_not_implement_GetPrimaries()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.StreamsUsable, RedisContainerFixture.StreamsSkipReason);

        var cacheOptions = new CacheOptions { Enabled = true, KeyNamespace = $"it{Guid.NewGuid():N}"[..10] };
        var streamKey = new PrefixStrategy(RedisKeyspaces.Streams, cacheOptions).GetRedisKey("topic");
        var telemetry = new RecordingTelemetryProvider();

        using var inner = NewConnector();
        await inner.ConnectAsync(TestContext.Current.CancellationToken);
        Assert.SkipWhen(
            inner.Database.Multiplexer.GetServers().Any(server => server.ServerType == ServerType.Cluster),
            "A cluster has only database 0.");
        using var connector = new PrefixingConnector(inner, $"{cacheOptions.KeyNamespace}:", decorated: false, exposePrimaries: false, database: 3);
        await connector.Database.StreamAddAsync(streamKey, "field", "value");

        try
        {
            var maintainer = new RedisStreamHealthMaintainer(
                connector,
                telemetry,
                Options.Create(new RedisStreamsTopicOptions { TrackStatistics = true, MaintainerEnabled = true }),
                Options.Create(new RedisCacheOptions { Enabled = true }),
                Options.Create(cacheOptions),
                NullLogger<RedisStreamHealthMaintainer>.Instance,
                Clock);

            maintainer.Initialize();
            await maintainer.CheckStreamsAsync(TestContext.Current.CancellationToken);

            telemetry.Metrics
                .Where(metric => metric.Name == Metrics.StreamLength)
                .Should().Contain(metric => metric.Properties!["stream"] == streamKey.ToString());
        }
        finally
        {
            await connector.Database.KeyDeleteAsync(streamKey);
        }
    }

    [Fact]
    public async Task On_a_quiet_stream_a_caught_up_group_is_kept_and_a_group_behind_is_deleted()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.StreamsUsable, RedisContainerFixture.StreamsSkipReason);

        var cacheOptions = new CacheOptions { Enabled = true, KeyNamespace = $"it{Guid.NewGuid():N}"[..10] };
        var streamKey = new PrefixStrategy(RedisKeyspaces.Streams, cacheOptions).GetRedisKey("topic");
        var streamOptions = new RedisStreamsTopicOptions { MaintainerEnabled = true };
        var quiet = Clock.GetUtcNow().Subtract(streamOptions.MaintainerTrimInterval).Subtract(TimeSpan.FromMinutes(5));

        using var connector = NewConnector();
        await connector.ConnectAsync(TestContext.Current.CancellationToken);
        var db = connector.Database;
        await db.StreamAddAsync(streamKey, "field", "value", $"{quiet.ToUnixTimeMilliseconds()}-0");
        await db.StreamAddAsync(streamKey, "field", "value", $"{quiet.ToUnixTimeMilliseconds()}-1");
        await db.StreamCreateConsumerGroupAsync(streamKey, "caught-up", "0-0");
        await db.StreamReadGroupAsync(streamKey, "caught-up", "pod", StreamPosition.NewMessages);
        await db.StreamCreateConsumerGroupAsync(streamKey, "behind", "0-0");
        await db.StreamReadGroupAsync(streamKey, "behind", "pod", StreamPosition.NewMessages, count: 1);
        var maintainer = new RedisStreamHealthMaintainer(
            connector,
            NullTelemetryProvider.Instance,
            Options.Create(streamOptions),
            Options.Create(new RedisCacheOptions { Enabled = true }),
            Options.Create(cacheOptions),
            NullLogger<RedisStreamHealthMaintainer>.Instance,
            Clock);
        maintainer.Initialize();
        var quarantineKey = maintainer.QuarantineKey(streamKey);

        try
        {
            var elapsed = Clock.GetUtcNow().Subtract(streamOptions.MaintainerQuarantineInterval).Subtract(TimeSpan.FromMinutes(1)).ToString("O");
            await db.HashSetAsync(quarantineKey, [new("caught-up", elapsed), new("behind", elapsed)]);

            await maintainer.CheckStreamsAsync(TestContext.Current.CancellationToken);

            (await db.StreamGroupInfoAsync(streamKey)).Select(g => g.Name).Should().Equal("caught-up");
        }
        finally
        {
            await db.KeyDeleteAsync(quarantineKey);
            await db.KeyDeleteAsync(streamKey);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_maintainer_with_its_lock_scoped_to_the_namespace_deletes_an_old_empty_stream_only_where_scripts_run(bool refuseScripts)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.StreamsUsable, RedisContainerFixture.StreamsSkipReason);

        var cacheOptions = new CacheOptions { Enabled = true, KeyNamespace = $"it{Guid.NewGuid():N}"[..10] };
        var streamKey = new PrefixStrategy(RedisKeyspaces.Streams, cacheOptions).GetRedisKey("topic");
        using var inner = NewConnector();
        await inner.ConnectAsync(TestContext.Current.CancellationToken);
        using var connector = new PrefixingConnector(inner, string.Format(CultureInfo.InvariantCulture, "{{{0}}}:", cacheOptions.KeyNamespace), decorated: false, refuseScripts: refuseScripts);
        await connector.Database.StreamAddAsync(streamKey, "field", "value", "1-1");
        await connector.Database.StreamDeleteAsync(streamKey, ["1-1"]);

        try
        {
            var maintainer = new RedisStreamHealthMaintainer(
                connector,
                NullTelemetryProvider.Instance,
                Options.Create(new RedisStreamsTopicOptions { MaintainerEnabled = true }),
                Options.Create(new RedisCacheOptions { Enabled = true }),
                Options.Create(cacheOptions),
                NullLogger<RedisStreamHealthMaintainer>.Instance,
                Clock)
            {
                ScopeLockToNamespace = true,
            };
            maintainer.Initialize();

            await maintainer.CheckStreamsAsync(TestContext.Current.CancellationToken);

            (await connector.Database.KeyExistsAsync(streamKey)).Should().Be(refuseScripts, "without scripts the quarantine and the stream are left alone, and with them the old empty stream is deleted");
        }
        finally
        {
            await connector.Database.KeyDeleteAsync(streamKey);
        }
    }
    [Fact]
    public async Task A_quarantine_hash_of_a_scoped_maintainer_keeps_a_lifetime_shorter_than_a_second()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.StreamsUsable, RedisContainerFixture.StreamsSkipReason);

        var cacheOptions = new CacheOptions { Enabled = true, KeyNamespace = $"it{Guid.NewGuid():N}"[..10] };
        var streamKey = new PrefixStrategy(RedisKeyspaces.Streams, cacheOptions).GetRedisKey("topic");
        using var inner = NewConnector();
        await inner.ConnectAsync(TestContext.Current.CancellationToken);
        var db = inner.Database;

        // The lifetime is read in the transaction of the script that sets it, so no wait between the two can end the hash first.
        var lifetimes = new List<TimeSpan?>();
        async Task<RedisResult> ExpireAndReadAsync(string script, RedisKey[] keys, RedisValue[] values)
        {
            var transaction = db.CreateTransaction();
            var expired = transaction.ScriptEvaluateAsync(script, keys, values);
            var lifetime = transaction.KeyTimeToLiveAsync(keys[0]);
            (await transaction.ExecuteAsync()).Should().BeTrue();
            lifetimes.Add(await lifetime);
            return await expired;
        }

        var connector = new InterceptingConnector(inner, before: (method, args) =>
            method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args is [string script, RedisKey[] keys, RedisValue[] values, ..] && values.Contains("expire")
                ? (true, ExpireAndReadAsync(script, keys, values))
                : (false, null));
        await db.StreamAddAsync(streamKey, "field", "value");
        await db.StreamCreateConsumerGroupAsync(streamKey, "group", "0-0");
        await db.StreamReadGroupAsync(streamKey, "group", "pod", StreamPosition.NewMessages);
        var maintainer = new RedisStreamHealthMaintainer(
            connector,
            NullTelemetryProvider.Instance,
            Options.Create(new RedisStreamsTopicOptions { MaintainerEnabled = true, MaintainerCheckInterval = TimeSpan.FromMilliseconds(50), MaintainerQuarantineInterval = TimeSpan.FromMilliseconds(50) }),
            Options.Create(new RedisCacheOptions { Enabled = true }),
            Options.Create(cacheOptions),
            NullLogger<RedisStreamHealthMaintainer>.Instance,
            Clock)
        {
            ScopeLockToNamespace = true,
        };
        maintainer.Initialize();
        var quarantineKey = maintainer.QuarantineKey(streamKey);

        try
        {
            await db.HashSetAsync(quarantineKey, RedisStreamHealthMaintainer.OwnerField, RedisStreamHealthMaintainer.OwnerValue);

            await maintainer.CheckStreamsAsync(TestContext.Current.CancellationToken);

            // Ten times 50 ms is half a second, which a whole-second expiry reads as none and deletes the hash at once.
            lifetimes.Should().ContainSingle().Which.Should().BeGreaterThan(TimeSpan.Zero).And.BeLessThanOrEqualTo(TimeSpan.FromMilliseconds(500));
        }
        finally
        {
            await db.KeyDeleteAsync(quarantineKey);
            await db.KeyDeleteAsync(streamKey);
        }
    }

    [Fact]
    public async Task A_quarantine_hash_expires_from_the_pass_that_makes_it()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.StreamsUsable, RedisContainerFixture.StreamsSkipReason);

        var cacheOptions = new CacheOptions { Enabled = true, KeyNamespace = $"it{Guid.NewGuid():N}"[..10] };
        var streamOptions = new RedisStreamsTopicOptions { MaintainerEnabled = true };
        var streamKey = new PrefixStrategy(RedisKeyspaces.Streams, cacheOptions).GetRedisKey("topic");
        using var connector = NewConnector();
        await connector.ConnectAsync(TestContext.Current.CancellationToken);
        var db = connector.Database;
        await db.StreamAddAsync(streamKey, "field", "value");
        await db.StreamCreateConsumerGroupAsync(streamKey, "group", "0-0");
        var maintainer = NewMaintainer(connector, NullTelemetryProvider.Instance, streamOptions, cacheOptions, Clock);
        var quarantineKey = maintainer.QuarantineKey(streamKey);

        try
        {
            await maintainer.CheckStreamsAsync(TestContext.Current.CancellationToken);

            (await db.HashExistsAsync(quarantineKey, "group")).Should().BeTrue();
            (await db.KeyTimeToLiveAsync(quarantineKey)).Should().BeCloseTo(streamOptions.MaintainerQuarantineInterval.Multiply(10), TimeSpan.FromMinutes(1));
        }
        finally
        {
            await db.KeyDeleteAsync(quarantineKey);
            await db.KeyDeleteAsync(streamKey);
            await db.KeyDeleteAsync(maintainer.LockKey);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_quarantine_hash_outlives_the_check_interval_when_the_quarantine_is_shorter(bool scoped)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.StreamsUsable, RedisContainerFixture.StreamsSkipReason);

        var cacheOptions = new CacheOptions { Enabled = true, KeyNamespace = $"it{Guid.NewGuid():N}"[..10] };
        var streamOptions = new RedisStreamsTopicOptions { MaintainerEnabled = true, MaintainerQuarantineInterval = TimeSpan.FromMinutes(1) };
        var streamKey = new PrefixStrategy(RedisKeyspaces.Streams, cacheOptions).GetRedisKey("topic");
        using var connector = NewConnector();
        await connector.ConnectAsync(TestContext.Current.CancellationToken);
        var db = connector.Database;
        await db.StreamAddAsync(streamKey, "field", "value");
        await db.StreamCreateConsumerGroupAsync(streamKey, "group", "0-0");
        var maintainer = new RedisStreamHealthMaintainer(
            connector,
            NullTelemetryProvider.Instance,
            Options.Create(streamOptions),
            Options.Create(new RedisCacheOptions { Enabled = true }),
            Options.Create(cacheOptions),
            NullLogger<RedisStreamHealthMaintainer>.Instance,
            Clock)
        {
            ScopeLockToNamespace = scoped,
        };
        maintainer.Initialize();
        var quarantineKey = maintainer.QuarantineKey(streamKey);

        try
        {
            await maintainer.CheckStreamsAsync(TestContext.Current.CancellationToken);

            // The pass that removes the group reads the time in the hash, one check interval later.
            (await db.KeyTimeToLiveAsync(quarantineKey)).Should().NotBeNull().And.BeGreaterThan(streamOptions.MaintainerCheckInterval);
        }
        finally
        {
            await db.KeyDeleteAsync(quarantineKey);
            await db.KeyDeleteAsync(streamKey);
            await db.KeyDeleteAsync(maintainer.LockKey);
        }
    }

    [Fact]
    public async Task Two_maintainers_swapping_the_lock_never_both_report()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.StreamsUsable, RedisContainerFixture.StreamsSkipReason);

        var clock = new ManualTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        var cacheOptions = new CacheOptions { Enabled = true, KeyNamespace = $"it{Guid.NewGuid():N}"[..10] };
        var streamKey = new PrefixStrategy(RedisKeyspaces.Streams, cacheOptions).GetRedisKey("topic");
        var streamOptions = new RedisStreamsTopicOptions { TrackStatistics = true, MaintainerEnabled = true, MaintainerCheckInterval = TimeSpan.FromMinutes(1) };

        using var connector = NewConnector();
        await connector.ConnectAsync(TestContext.Current.CancellationToken);
        var db = connector.Database;
        await db.StreamAddAsync(streamKey, "field", "value");
        await db.StreamCreateConsumerGroupAsync(streamKey, "group", "0-0");
        await db.StreamReadGroupAsync(streamKey, "group", "consumer", ">");

        var first = new GaugeCollector();
        var second = new GaugeCollector();
        var maintainerA = NewMaintainer(connector, first, streamOptions, cacheOptions, clock);
        var maintainerB = NewMaintainer(connector, second, streamOptions, cacheOptions, clock);

        try
        {
            await maintainerA.CheckStreamsAsync(TestContext.Current.CancellationToken);
            await maintainerB.CheckStreamsAsync(TestContext.Current.CancellationToken);

            first.Read(Metrics.StreamLength).Should().NotBeNull();
            second.Read(Metrics.StreamLength).Should().BeNull("the node without the lock has not sampled");

            // The fake clock does not move the server's TTL, so the lock is released as its lease would end.
            clock.Advance(streamOptions.MaintainerCheckInterval);
            await db.KeyDeleteAsync(maintainerA.LockKey);
            await maintainerB.CheckStreamsAsync(TestContext.Current.CancellationToken);

            first.Read(Metrics.StreamLength).Should().BeNull("the first node's lease has ended");
            second.Read(Metrics.StreamLength).Should().NotBeNull();
            second.Read(Metrics.StreamGroupPendingMessageCount, "group").Should().NotBeNull();
            first.Read(Metrics.StreamGroupPendingMessageCount, "group").Should().BeNull();
        }
        finally
        {
            await maintainerA.StopAsync(CancellationToken.None);
            await maintainerB.StopAsync(CancellationToken.None);
            await db.KeyDeleteAsync(maintainerA.LockKey);
            await db.KeyDeleteAsync(maintainerA.QuarantineKey(streamKey));
            await db.KeyDeleteAsync(streamKey);
        }
    }

    private static RedisStreamHealthMaintainer NewMaintainer(RedisConnector connector, ICachingTelemetryProvider telemetry, RedisStreamsTopicOptions streamOptions, CacheOptions cacheOptions, TimeProvider clock)
    {
        var maintainer = new RedisStreamHealthMaintainer(
            connector,
            telemetry,
            Options.Create(streamOptions),
            Options.Create(new RedisCacheOptions { Enabled = true }),
            Options.Create(cacheOptions),
            NullLogger<RedisStreamHealthMaintainer>.Instance,
            clock);
        maintainer.Initialize();
        return maintainer;
    }

    private RedisConnector NewConnector()
    {
        var options = Options.Create(new RedisConnectionOptions { ConnectionString = fixture.ConnectionString, EnableHangDetection = false });
        var optionsProvider = new RedisConfigurationOptionsProvider(NullLoggerFactory.Instance, options);
        var factory = new ConnectionMultiplexerFactory(options, NullRedisProfiler.Instance);
        return new RedisConnector(NullTelemetryProvider.Instance, optionsProvider, factory, options);
    }

    /// <summary>A decorator of the kind an application wraps around its database, e.g. for telemetry.</summary>
    public class ForwardingDatabase : DispatchProxy
    {
        private IDatabase _inner = default!;

        public static IDatabase Wrap(IDatabase inner)
        {
            var proxy = Create<IDatabase, ForwardingDatabase>();
            ((ForwardingDatabase)(object)proxy)._inner = inner;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            try
            {
                return targetMethod!.Invoke(_inner, args);
            }
            catch (TargetInvocationException ex) when (ex.InnerException is not null)
            {
                ExceptionDispatchInfo.Capture(ex.InnerException).Throw();
                throw;
            }
        }
    }

    /// <summary>A database of a server that refuses every script, as one with scripting disabled for the user does.</summary>
    public class ScriptRefusingDatabase : DispatchProxy
    {
        private IDatabase _inner = default!;

        public static IDatabase Wrap(IDatabase inner)
        {
            var proxy = Create<IDatabase, ScriptRefusingDatabase>();
            ((ScriptRefusingDatabase)(object)proxy)._inner = inner;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            if (targetMethod!.Name.StartsWith("ScriptEvaluate", StringComparison.Ordinal))
            {
                throw new RedisCommandException("The command is not available: EVAL");
            }

            try
            {
                return targetMethod.Invoke(_inner, args);
            }
            catch (TargetInvocationException ex) when (ex.InnerException is not null)
            {
                ExceptionDispatchInfo.Capture(ex.InnerException).Throw();
                throw;
            }
        }
    }
    /// <summary>Keeps the gauge callbacks it is given so a test can read them.</summary>
    private sealed class GaugeCollector : ICachingTelemetryProvider, IObservableTelemetryProvider
    {
        private readonly Dictionary<string, Func<double?>> _readers = [];

        public double? Read(string name, string? group = null) => _readers.TryGetValue(group is null ? name : $"{name}|{group}", out var read) ? read() : null;

        public IDisposable RegisterObservableGauge(string name, Func<double?> read, TelemetryTags<string> tags = default)
        {
            _readers[tags.FirstOrDefault(tag => tag.Key == "group").Value is { } group ? $"{name}|{group}" : name] = read;
            return Disposable.Empty;
        }

        public IDisposable RegisterObservableCounter(string name, Func<long?> read, TelemetryTags<string> tags = default) => Disposable.Empty;

        public void TrackMetric(string name, double value, TelemetryTags<string> properties = default)
        {
        }

        public void TrackException(Exception ex, TelemetryTags<string> properties = default, TelemetryTags<double> metrics = default)
        {
        }

        public void TrackEvent(string eventName, TelemetryTags<string> properties = default, TelemetryTags<double> metrics = default)
        {
        }

        public void TrackDependency(string type, string target, string name, string data, DateTimeOffset startTime, TimeSpan duration, string resultCode, bool success, TelemetryTags<string> properties = default, TelemetryTags<double> metrics = default)
        {
        }
    }

    /// <summary>What an application's own connector does: every command goes through a <c>WithKeyPrefix</c> database.</summary>
    private sealed class PrefixingConnector(RedisConnector inner, string prefix, bool decorated, bool exposePrimaries = true, int? database = null, bool refuseScripts = false) : IRedisConnector
    {
        public event EventHandler? OnConnectionFailed
        {
            add => inner.OnConnectionFailed += value;
            remove => inner.OnConnectionFailed -= value;
        }

        public event EventHandler? OnConnectionRestored
        {
            add => inner.OnConnectionRestored += value;
            remove => inner.OnConnectionRestored -= value;
        }

        public event EventHandler? OnReconnected
        {
            add => inner.OnReconnected += value;
            remove => inner.OnReconnected -= value;
        }

        public bool IsConnected => inner.IsConnected;

        public Version Version => inner.Version;

        public IDatabase Database => refuseScripts
            ? ScriptRefusingDatabase.Wrap(Selected.WithKeyPrefix(prefix))
            : decorated
                ? ForwardingDatabase.Wrap(Selected.WithKeyPrefix(prefix))
                : Selected.WithKeyPrefix(prefix);

        public ISubscriber Subscriber => inner.Subscriber;

        private IDatabase Selected => database is { } db ? inner.Database.Multiplexer.GetDatabase(db) : inner.Database;

        public void ForceReconnect() => inner.ForceReconnect();

        public EndPoint[] GetEndPoints(bool configuredOnly = false) => inner.GetEndPoints(configuredOnly);

        // Without exposePrimaries, as empty as the default a connector that does not implement it inherits.
        public IEnumerable<IServer> GetPrimaries() => exposePrimaries ? inner.GetPrimaries() : [];

        public void Dispose()
        {
        }
    }
}
