using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests;

[Collection("RedisIntegration")]
public sealed class RegistrationTests(RedisFixture fixture)
{
    private const string ReplicasSetting = "Router:KeyMove:ExpectedReplicasPerMaster";
    private const string PolicySetting = "Router:KeyMove:EvictionPolicy";
    private const string SkewSetting = "Router:KeyMove:ClockSkewBound";
    private const string EvidenceSetting = "Router:KeyMove:FailoverEvidence";

    /// <summary>Every option and default of the library that the router's stack inherits; a new option or a changed default fails here, so decide whether <see cref="RegistrationValidator"/> needs a rule for it, then update this list.</summary>
    private static readonly string[] Defaults =
    [
        "Redis.AwaitRefresh=false", "Redis.CacheKeyStrategy=none", "Redis.CacheNullValues=false", "Redis.ConnectionMonitorEnabled=none",
        "Redis.DefaultExpiration=01:00:00", "Redis.DisconnectedWriteReplayLimit=0", "Redis.Enabled=true", "Redis.EntryFactory=none", "Redis.EntryMetadataEnabled=false", "Redis.FormatNegotiation=FormatNegotiationOptions", "Redis.FrameClock=Server",
        "Redis.HashFieldBatchSize=1000", "Redis.KeyFormat=none", "Redis.KeyPrefix=", "Redis.KeyReadTelemetryEnabled=false", "Redis.MasterReadWindow=00:00:01",
        "Redis.PipelinedHashMerges=false", "Redis.ReadFrom=Master", "Redis.ReadScriptsEnabled=true", "Redis.RedisKeyStrategyFactory=none", "Redis.RemoveTombstone=none", "Redis.RemoveUnreadable=true", "Redis.ScriptedHashMerges=false", "Redis.WriteStamp=false",
        "Redis.FormatNegotiation.AdvertiseInterval=00:00:15", "Redis.FormatNegotiation.AssumeAllNodesCanRead=false", "Redis.FormatNegotiation.LivenessWindow=00:02:00",
        "Redis.FormatNegotiation.MaxViewAge=00:02:00", "Redis.FormatNegotiation.Mode=Auto", "Redis.FormatNegotiation.UpgradeHold=01:00:00",
        "Redis.FormatNegotiation.ViewInterval=00:00:15",
        "Caching.AppShortName=none", "Caching.AuditEnabled=true", "Caching.BroadcastEnabled=true", "Caching.ConnectionMonitorEnabled=true",
        "Caching.DefaultCache=InMemoryRedis", "Caching.DefaultCachePolicy=none", "Caching.DefaultTopic=RedisStreams", "Caching.DisabledProviderFallback=none",
        "Caching.DistributedLockMaxPollInterval=00:00:00.5000000", "Caching.DistributedLockPollInterval=00:00:00.0500000", "Caching.Enabled=true",
        "Caching.KeyCasing=Insensitive", "Caching.KeyNamespace=none", "Caching.LargeValueThreshold=20000", "Caching.Policies=0 entries", "Caching.Separator=:", "Caching.ShardKeyEnabled=false",
        "Caching.StartupWarmUp=Background", "Caching.TelemetryEnabled=true",
        "Policy.BackgroundDistributedWrite=none", "Policy.DistributedExpiration=none", "Policy.FactoryTimeout=none", "Policy.FailSafeAllowStaleReads=none", "Policy.FailSafeCooldown=none", "Policy.FailSafeDistributedEnabled=none", "Policy.FailSafeDistributedMaxStaleAge=none", "Policy.FailSafeDistributedReadTimeout=none",
        "Policy.FailSafeEnabled=none", "Policy.FailSafeMaxStaleAge=none", "Policy.FailSafeTimeout=none", "Policy.JitterMaxDuration=none", "Policy.LocalExpiration=none",
        "Policy.LocalExpirationDisconnected=none", "Policy.LocalExpirationOnRead=none", "Policy.LocalJitterMaxDuration=none", "Policy.Lock=none", "Policy.RefreshLocalOnPeerWrite=none", "Policy.RefreshLocalRetryWindow=none",
        "Policy.Rehydrate=none", "Policy.RehydrateEnabled=none", "Policy.Serializer=none",
    ];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public void Every_library_option_and_default_is_pinned()
    {
        var actual = RegistrationValidator.Values("Redis", new RedisCacheOptions())
            .Concat(RegistrationValidator.Values("Redis.FormatNegotiation", new FormatNegotiationOptions()))
            .Concat(RegistrationValidator.Values("Caching", new CacheOptions()).Where(value => !value.StartsWith("Caching.SourceUri=", StringComparison.Ordinal)))
            .Concat(RegistrationValidator.Values("Policy", new CachePolicy()));

        actual.Should().Equal(Defaults, "a library option was added or a default changed: decide whether RegistrationValidator needs a rule, then update this list");
    }

    [Fact]
    public void The_router_stack_as_built_breaks_no_rule()
    {
        var stack = new RedisCacheOptions();
        RouterServiceCollectionExtensions.ConfigureStackRedis(stack);
        RegistrationValidator.Violations(new CacheOptions(), stack).Should().BeEmpty("a library default that breaks a rule would show here");
    }

    [Fact]
    public void EntryMetadataEnabled_is_refused_on_the_router_stack()
    {
        var stack = new RedisCacheOptions();
        RouterServiceCollectionExtensions.ConfigureStackRedis(stack);
        stack.EntryMetadataEnabled = true;

        var act = () => RegistrationValidator.ThrowIfInvalid(new CacheOptions(), stack);

        act.Should().Throw<InvalidOperationException>().WithMessage("*Redis.EntryMetadataEnabled*");
    }

    [Fact]
    public void Pipelined_hash_merges_are_refused_on_the_router_stack()
    {
        var stack = new RedisCacheOptions();
        RouterServiceCollectionExtensions.ConfigureStackRedis(stack);
        stack.PipelinedHashMerges = true;

        var act = () => RegistrationValidator.ThrowIfInvalid(new CacheOptions(), stack);

        act.Should().Throw<InvalidOperationException>().WithMessage("*Redis.PipelinedHashMerges*");
    }

    [Fact]
    public void A_stack_wide_stamp_or_tombstone_is_refused_since_the_router_frames_per_call()
    {
        var stack = new RedisCacheOptions();
        RouterServiceCollectionExtensions.ConfigureStackRedis(stack);
        stack.WriteStamp = true;
        stack.RemoveTombstone = TimeSpan.FromSeconds(30);

        var violations = RegistrationValidator.Violations(new CacheOptions(), stack);

        violations.Should().HaveCount(2);
        violations.Should().ContainSingle(v => v.Contains(nameof(RedisCacheOptions.WriteStamp), StringComparison.Ordinal));
        violations.Should().ContainSingle(v => v.Contains(nameof(RedisCacheOptions.RemoveTombstone), StringComparison.Ordinal));
    }

    [Fact]
    public void The_replay_limit_gives_the_stack_frames_only_for_a_group_that_writes_the_library_format()
    {
        var stack = new RedisCacheOptions();
        RouterServiceCollectionExtensions.ConfigureStackRedis(stack, replayLimit: 3, groupsCanCutOver: true);

        stack.DisconnectedWriteReplayLimit.Should().Be(3);
        stack.LibraryFrames.Should().NotBeNull();
        stack.LibraryFrames!.When(WriteFormats.MessagePackPolicy).Should().BeTrue();
        stack.LibraryFrames.When(WriteFormats.Envelope).Should().BeFalse("a group before its cutover writes the source's bytes");
        stack.LibraryFrames.When(null).Should().BeFalse();
        stack.LibraryFrames.When(new CachePolicy()).Should().BeFalse();
        stack.EntryMetadataEnabled.Should().BeFalse("nothing is framed for the whole stack");
        stack.WriteStamp.Should().BeFalse();
        stack.RemoveTombstone.Should().BeNull();
        RegistrationValidator.Violations(new CacheOptions(), stack).Should().BeEmpty();
    }

    [Theory]
    [InlineData(0, true)]
    [InlineData(0, false)]
    public void With_the_limit_off_the_stack_has_no_frame_rule_and_so_no_cost(int limit, bool groupsCanCutOver)
    {
        var stack = new RedisCacheOptions();
        RouterServiceCollectionExtensions.ConfigureStackRedis(stack, limit, groupsCanCutOver);

        stack.LibraryFrames.Should().BeNull();
        stack.FramesInUse.Should().BeFalse();
        RegistrationValidator.Violations(new CacheOptions(), stack).Should().BeEmpty();
    }

    [Fact]
    public void A_replay_limit_with_no_group_that_can_write_the_library_format_is_refused()
    {
        var stack = new RedisCacheOptions();
        RouterServiceCollectionExtensions.ConfigureStackRedis(stack, replayLimit: 3, groupsCanCutOver: false);

        RegistrationValidator.Violations(new CacheOptions(), stack).Should().ContainSingle()
            .Which.Should().Contain(nameof(RedisCacheOptions.DisconnectedWriteReplayLimit)).And.Contain("UseWriteFormatWhen");
    }

    [Fact]
    public void A_negative_replay_limit_is_refused()
    {
        var stack = new RedisCacheOptions();
        RouterServiceCollectionExtensions.ConfigureStackRedis(stack, replayLimit: -1, groupsCanCutOver: true);

        RegistrationValidator.Violations(new CacheOptions(), stack).Should().ContainSingle()
            .Which.Should().Contain(nameof(RedisCacheOptions.DisconnectedWriteReplayLimit)).And.Contain("0 (off) or more");
    }

    [Fact]
    public async Task A_router_with_the_replay_limit_set_and_no_write_format_fails_creation()
    {
        await using var provider = Build(("Caching:Redis:DisconnectedWriteReplayLimit", "3"));

        var act = () => provider.GetRequiredService<IRouter>();

        act.Should().Throw<InvalidOperationException>().WithMessage("*DisconnectedWriteReplayLimit*UseWriteFormatWhen*");
    }

    [Fact]
    public void FrameClock_Client_is_refused_on_the_router_stack()
    {
        var stack = new RedisCacheOptions();
        RouterServiceCollectionExtensions.ConfigureStackRedis(stack);
        stack.FrameClock = FrameClock.Client;

        var act = () => RegistrationValidator.ThrowIfInvalid(new CacheOptions(), stack);

        act.Should().Throw<InvalidOperationException>().WithMessage("*Redis.FrameClock is Client*");
    }

    [Fact]
    public async Task The_router_stack_refuses_a_registered_policy_that_allows_stale_reads()
    {
        await using var provider = Build(
            ("Caching:DefaultCachePolicy:FailSafeEnabled", "true"),
            ("Caching:DefaultCachePolicy:FailSafeDistributedEnabled", "true"),
            ("Caching:DefaultCachePolicy:FailSafeAllowStaleReads", "true"));

        var act = () => RouterCache(provider);

        act.Should().Throw<OptionsValidationException>().WithMessage("*FailSafeDistributedEnabled*EntryMetadataEnabled*");
    }

    [Fact]
    public async Task A_call_site_policy_that_allows_stale_reads_reads_a_miss_through_the_router()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 and REDIS_CONNECTION_STRING to run.");
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch + TimeSpan.FromDays(1));
        await using var provider = BuildWithClock(clock, ("Caching:Connections:Redis:ConnectionString", fixture.ConnectionString));
        var cache = RouterCache(provider);
        var connector = provider.GetRequiredService<IRedisConnector>();
        await connector.ConnectAsync(Ct);
        var key = $"router-stale-read:{Guid.NewGuid():N}";
        var db = connector.Database;
        var window = TimeSpan.FromMinutes(1);
        var policy = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeAllowStaleReads = true };
        var bytes = ((IByteCodecCache)cache).Encode("old", null);
        var freshLife = TimeSpan.FromSeconds(1);
        var frame = EntryFrame.Write(bytes, clock.GetUtcNow() + freshLife, window, null);
        (await db.StringSetAsync(key, frame, window + window)).Should().BeTrue();
        try
        {
            (await cache.GetAsync<string>(CacheKey.Verbatim(key), null, Ct)).Should().Be("old");
            clock.Advance(freshLife + freshLife);

            (await cache.GetAsync<string>(CacheKey.Verbatim(key), policy, Ct)).Should().BeNull();
            var entry = await cache.GetCacheEntryAsync<string>(CacheKey.Verbatim(key), policy, Ct);
            entry.Found.Should().BeFalse();
            entry.IsStale.Should().BeFalse();
        }
        finally
        {
            await db.KeyDeleteAsync(key);
        }
    }

    [Fact]
    public void Each_setting_that_changes_what_the_source_sees_is_named()
    {
        var stack = new RedisCacheOptions
        {
            RedisKeyStrategyFactory = new DefaultRedisKeyStrategyFactory(),
            CacheKeyStrategy = new PrefixCacheKeyStrategy("x"),
            EntryFactory = new CacheEntryFactory(),
            RemoveUnreadable = true,
            ReadFrom = RedisReadFrom.Replica,
            KeyFormat = RedisKeyFormat.Dollar,
        };
        var cache = new CacheOptions
        {
            DefaultCachePolicy = new CachePolicy { Serializer = new SerializerPolicy() },
        };

        var violations = RegistrationValidator.Violations(cache, stack);

        violations.Should().HaveCount(7);
        string[] named =
        [
            nameof(RedisCacheOptions.RedisKeyStrategyFactory), nameof(RedisCacheOptions.CacheKeyStrategy), nameof(RedisCacheOptions.EntryFactory),
            nameof(RedisCacheOptions.RemoveUnreadable), nameof(RedisCacheOptions.ReadFrom), nameof(CachePolicy.Serializer), nameof(RedisCacheOptions.KeyFormat),
        ];
        foreach (var name in named)
        {
            violations.Should().ContainSingle(v => v.Contains(name, StringComparison.Ordinal), name);
        }
    }

    [Fact]
    public async Task An_inherited_setting_that_breaks_a_rule_fails_router_creation()
    {
        await using var provider = Build(("Caching:DefaultCachePolicy:Serializer:Write", "msgpack"));

        var act = () => provider.GetRequiredService<IRouter>();

        act.Should().Throw<InvalidOperationException>().WithMessage("*Serializer*envelope*");
    }

    [Fact]
    public void An_inherited_read_timeout_without_FailSafeTimeout_is_a_violation()
    {
        var cache = new CacheOptions { DefaultCachePolicy = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedReadTimeout = TimeSpan.FromMilliseconds(500) } };
        var withTimeout = new CacheOptions { DefaultCachePolicy = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedReadTimeout = TimeSpan.FromMilliseconds(500), FailSafeTimeout = TimeSpan.FromSeconds(2) } };

        var stack = new RedisCacheOptions();
        RouterServiceCollectionExtensions.ConfigureStackRedis(stack);

        RegistrationValidator.Violations(cache, stack).Should().ContainSingle()
            .Which.Should().Contain($"{nameof(CachePolicy.FailSafeDistributedReadTimeout)} needs {nameof(CachePolicy.FailSafeTimeout)}");
        RegistrationValidator.Violations(withTimeout, stack).Should().BeEmpty();
    }

    [Fact]
    public async Task A_host_whose_policy_only_affects_layered_caches_still_builds_the_router()
    {
        await using var provider = Build(
            ("Caching:DefaultCachePolicy:FailSafeEnabled", "true"),
            ("Caching:DefaultCachePolicy:JitterMaxDuration", "00:00:05"),
            ("Caching:DefaultCachePolicy:BackgroundDistributedWrite", "true"));

        provider.GetRequiredService<IRouter>().Should().NotBeNull();
    }

    [Fact]
    public void The_version_is_read_once_and_that_value_names_the_events()
    {
        var calls = 0;
        var registration = new RouterCacheRegistration<Item>
        {
            Name = "items",
            Group = "g",
            Source = new FakeBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch)),
            RedisKey = key => TestNode.Versions.Format(key, SegmentVersionFormat.Of("v1")),
            Version = () => ++calls == 1 ? "v1" : "v2",
            StandardKeyFormat = TestNode.Versions,
        };
        var builder = new RouterBuilder().Add(registration);
        var core = new RouterCore(new ManualTimeProvider(DateTimeOffset.UnixEpoch), TestSettings.Of(_ => true), NullLogger.Instance);

        var (_, _, cache) = builder.Registrations.Single()(core);

        calls.Should().Be(1);
        ((RoutedCache<Item>)cache).EventName.Should().Be("items@v1");
    }

    [Fact]
    public void An_excluded_cache_is_named_and_asking_for_it_fails_with_the_reason()
    {
        var builder = new RouterBuilder().Exclude("locks", "distributed locks differ between the two clients");
        RouterBanner.Describe(builder, "p").Should().Contain("excluded=locks (distributed locks differ between the two clients)");

        var router = new Router(new RouterCore(new ManualTimeProvider(DateTimeOffset.UnixEpoch), TestSettings.Of(_ => true), NullLogger.Instance), Array.Empty<(string, Type, object)>(), builder.Excluded);
        var act = () => router.Get<Item>("locks");

        act.Should().Throw<InvalidOperationException>().WithMessage("*'locks' is excluded*distributed locks differ*");
    }

    [Fact]
    public void A_cache_is_either_registered_or_excluded()
    {
        var source = new FakeBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        var registration = new RouterCacheRegistration<Item> { Name = "items", Group = "g", Source = source, RedisKey = key => key };

        var registerExcluded = () => new RouterBuilder().Exclude("items", "r").Add(registration);
        registerExcluded.Should().Throw<ArgumentException>().WithMessage("*excluded*");
        var excludeRegistered = () => new RouterBuilder().Add(registration).Exclude("items", "r");
        excludeRegistered.Should().Throw<ArgumentException>().WithMessage("*registered*");
        var twice = () => new RouterBuilder().Exclude("a", "r").Exclude("a", "r");
        twice.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void Key_move_server_facts_are_read_from_the_router_section_over_the_setup()
    {
        var config = Settings((ReplicasSetting, " 1 "), (PolicySetting, " volatile-lru "));
        var setup = new KeyMoveStateOptions { ExpectedReplicasPerMaster = 2, EvictionPolicy = "noeviction", MarkerLimit = 7 };

        var configured = RouterServiceCollectionExtensions.ReadKeyMoveState(setup, config.GetSection("Router"));
        var unset = RouterServiceCollectionExtensions.ReadKeyMoveState(setup, config.GetSection("Other"));
        var defaults = RouterServiceCollectionExtensions.ReadKeyMoveState(new KeyMoveStateOptions(), config.GetSection("Other"));

        configured.ExpectedReplicasPerMaster.Should().Be(1);
        configured.ExpectedReplicasFromSettings.Should().BeTrue();
        configured.EvictionPolicy.Should().Be("volatile-lru");
        configured.MarkerLimit.Should().Be(7, "a setting changes only the server fact it names");
        unset.Should().Be(setup);
        defaults.ExpectedReplicasPerMaster.Should().BeNull();
        defaults.ExpectedReplicasFromSettings.Should().BeFalse();
        defaults.EvictionPolicy.Should().BeNull();
    }

    [Theory]
    [InlineData("0", "noeviction")]
    [InlineData("1", "NoEviction")]
    [InlineData("12", "volatile-lru")]
    [InlineData("3", "allkeys-lfu")]
    [InlineData("", "")]
    [InlineData(null, "volatile-ttl")]
    public void Valid_key_move_server_facts_pass_startup_validation(string? replicas, string? policy)
    {
        var config = Settings((ReplicasSetting, replicas), (PolicySetting, policy));

        RegistrationValidator.KeyMoveViolations(config.GetSection("Router:KeyMove")).Should().BeEmpty();
    }

    [Theory]
    [InlineData("-1", null, "ExpectedReplicasPerMaster")]
    [InlineData("1.5", null, "ExpectedReplicasPerMaster")]
    [InlineData("two", null, "ExpectedReplicasPerMaster")]
    [InlineData(null, "lru", "EvictionPolicy")]
    [InlineData(null, "volatile-", "EvictionPolicy")]
    [InlineData(null, "allkeys-lru;", "EvictionPolicy")]
    [InlineData(null, "no eviction", "EvictionPolicy")]
    public void An_invalid_key_move_server_fact_fails_startup_and_names_the_setting(string? replicas, string? policy, string setting)
    {
        var config = Settings((ReplicasSetting, replicas), (PolicySetting, policy));

        var read = () => RouterServiceCollectionExtensions.ReadKeyMoveState(new KeyMoveStateOptions(), config.GetSection("Router"));

        RegistrationValidator.KeyMoveViolations(config.GetSection("Router:KeyMove")).Should().ContainSingle().Which.Should().StartWith($"Router:KeyMove:{setting} must");
        read.Should().Throw<InvalidOperationException>().WithMessage($"Router:KeyMove:{setting} must*");
    }

    [Theory]
    [InlineData("00:00:05", 5_000)]
    [InlineData(" 00:00:00.250 ", 250)]
    [InlineData("-00:00:00.001", -1)]
    public void The_server_clock_bound_is_read_from_the_router_section(string value, int milliseconds)
    {
        var config = Settings((SkewSetting, value));

        var state = RouterServiceCollectionExtensions.ReadKeyMoveState(new KeyMoveStateOptions(), config.GetSection("Router"));

        state.ClockSkewBound.Should().Be(TimeSpan.FromMilliseconds(milliseconds));
        state.ClockSkewChecked.Should().Be(milliseconds > 0, "the infinite bound turns the server clock check off");
        RouterServiceCollectionExtensions.ReadKeyMoveState(new KeyMoveStateOptions(), Settings().GetSection("Router")).ClockSkewBound.Should().Be(TimeSpan.FromSeconds(2), "an unset bound keeps the default");
    }

    [Theory]
    [InlineData("0")]
    [InlineData("00:00:00")]
    [InlineData("-00:00:01")]
    [InlineData("two seconds")]
    public void An_invalid_server_clock_bound_fails_startup_and_names_the_setting(string value)
    {
        var config = Settings((SkewSetting, value));

        var read = () => RouterServiceCollectionExtensions.ReadKeyMoveState(new KeyMoveStateOptions(), config.GetSection("Router"));

        read.Should().Throw<InvalidOperationException>().WithMessage("Router:KeyMove:ClockSkewBound must*");
    }

    [Theory]
    [InlineData(null, "Strong")]
    [InlineData("Strong", "Strong")]
    [InlineData(" simple ", "Simple")]
    public void The_failover_evidence_is_read_from_the_router_section(string? value, string expected)
    {
        var config = Settings((EvidenceSetting, value));

        var state = RouterServiceCollectionExtensions.ReadKeyMoveState(new KeyMoveStateOptions(), config.GetSection("Router"));

        state.FailoverEvidence.ToString().Should().Be(expected);
        RouterServiceCollectionExtensions.ReadKeyMoveState(new KeyMoveStateOptions { FailoverEvidence = FailoverEvidence.Simple }, Settings().GetSection("Router"))
            .FailoverEvidence.Should().Be(FailoverEvidence.Simple, "an unset setting keeps the value of the setup");
    }

    [Theory]
    [InlineData(EvidenceSetting, "")]
    [InlineData(EvidenceSetting, " ")]
    [InlineData(EvidenceSetting, "Weak")]
    [InlineData(EvidenceSetting, "1")]
    [InlineData(EvidenceSetting + ":Mode", "Simple")]
    public void An_invalid_failover_evidence_fails_startup_and_names_the_setting(string key, string value)
    {
        var config = Settings((key, value));

        var read = () => RouterServiceCollectionExtensions.ReadKeyMoveState(new KeyMoveStateOptions(), config.GetSection("Router"));

        read.Should().Throw<InvalidOperationException>().WithMessage("Router:KeyMove:FailoverEvidence must be Strong or Simple*");
    }

    [Fact]
    public void Both_invalid_key_move_server_facts_are_reported_at_once()
    {
        var config = Settings((ReplicasSetting, "-1"), (PolicySetting, "lru"));

        var read = () => RouterServiceCollectionExtensions.ReadKeyMoveState(new KeyMoveStateOptions(), config.GetSection("Router"));

        read.Should().Throw<InvalidOperationException>().WithMessage("*ExpectedReplicasPerMaster must*EvictionPolicy must*");
    }

    private static IConfigurationRoot Settings(params (string Key, string? Value)[] values) =>
        new ConfigurationBuilder().AddInMemoryCollection(values.Where(value => value.Value is not null).ToDictionary(value => value.Key, value => value.Value)).Build();

    private static ICache RouterCache(ServiceProvider provider) =>
        provider.GetRequiredKeyedService<ICacheFactory>(RouterServiceCollectionExtensions.StackName).CreateCache(KnownCacheProviderNames.Redis);

    private static ServiceProvider Build(params (string Key, string Value)[] extra) =>
        BuildWithClock(new ManualTimeProvider(DateTimeOffset.UnixEpoch), extra);

    private static ServiceProvider BuildWithClock(ManualTimeProvider clock, params (string Key, string Value)[] extra)
    {
        var app = $"rg{Guid.NewGuid():N}"[..10];
        var settings = new Dictionary<string, string?>
        {
            ["Caching:KeyNamespace"] = app,
            ["Caching:DefaultCache"] = KnownCacheProviderNames.Redis,
            ["Caching:Connections:Redis:ConnectionString"] = "127.0.0.1:1,abortConnect=false,connectTimeout=100",
            ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
            ["Caching:Connections:Redis:PlannedMaintenanceEnabled"] = "false",
        };
        foreach (var (key, value) in extra)
        {
            settings[key] = value;
        }

        var configuration = new ConfigurationBuilder().AddInMemoryCollection(settings).Build();
        var source = new FakeBackend([], clock);
        var services = new ServiceCollection().AddLogging().AddSingleton<TimeProvider>(clock);
        services.AddCaching(configuration, builder => builder.AddRedisConnection());
        services.AddCachingRouter(
            configuration,
            router => router
                .Add(new RouterCacheRegistration<Item> { Name = "items", Group = "g", Source = source, RedisKey = key => key })
                .UseLibraryWhen(_ => false)
                .UseEnvelope(new InPlaceEnvelopeProxy())
                .UseLibrarySettleBound(TimeSpan.FromSeconds(5)));
        _ = Ct;
        return services.BuildServiceProvider();
    }
}
