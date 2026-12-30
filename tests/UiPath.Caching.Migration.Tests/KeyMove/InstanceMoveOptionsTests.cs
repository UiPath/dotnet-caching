using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>The public instance move options, its router-wide pause settings and the streams its groups hold.</summary>
public sealed class InstanceMoveOptionsTests
{
    private const string Group = "g1";
    private const string Pause = "Router:KeyMove:Pause";

    [Theory]
    [InlineData("Streams", "Streams")]
    [InlineData("PubSub", "PubSub")]
    [InlineData("Disabled", "Disabled")]
    public void Two_stacks_on_the_same_transport_pass_the_one_transport_check(string source, string destination)
    {
        var check = () => RouterServiceCollectionExtensions.RequireOneTransport(Enum.Parse<InstanceBroadcast>(source), Enum.Parse<InstanceBroadcast>(destination));

        check.Should().NotThrow();
    }

    [Theory]
    [InlineData("PubSub", "Disabled", "Pub/Sub", "broadcast off")]
    [InlineData("Disabled", "PubSub", "broadcast off", "Pub/Sub")]
    [InlineData("Streams", "PubSub", "Redis Streams", "Pub/Sub")]
    [InlineData("PubSub", "Streams", "Pub/Sub", "Redis Streams")]
    [InlineData("Streams", "Disabled", "Redis Streams", "broadcast off")]
    [InlineData("Unknown", "Unknown", "an unknown transport", "an unknown transport")]
    [InlineData("Unknown", "PubSub", "an unknown transport", "Pub/Sub")]
    public void Two_stacks_on_different_or_unknown_transports_refuse_the_attempt_and_name_both(string source, string destination, string sourceName, string destinationName)
    {
        var check = () => RouterServiceCollectionExtensions.RequireOneTransport(Enum.Parse<InstanceBroadcast>(source), Enum.Parse<InstanceBroadcast>(destination));

        check.Should().Throw<InvalidOperationException>().WithMessage($"*the source uses {sourceName} while the destination uses {destinationName}*");
    }
    [Theory]
    [InlineData(false, null)]
    [InlineData(true, "app:maint:*")]
    public void The_public_options_reach_the_registered_move(bool slotIndependent, string? maintainer)
    {
        var options = new InstanceMoveOptions { Source = Connector(), StageSource = Stages(), Groups = [Group], ClockRegressionBound = TimeSpan.FromSeconds(3), SlotIndependent = slotIndependent, SourceMaintainerSearchPattern = maintainer };
        var builder = new RouterBuilder().Add(Cache("items"));

        builder.UseInstanceMove(options, moves => moves.UseLibraryKeyPrefix("lib:").AddGroup(Group));

        var move = builder.InstanceMove!;
        move.Groups.Should().Equal(Group);
        move.Source.Should().BeSameAs(options.Source);
        move.StageSource.Should().BeSameAs(options.StageSource);
        move.ClockRegressionBound.Should().Be(TimeSpan.FromSeconds(3));
        move.SlotIndependent.Should().Be(slotIndependent);
        move.SourceMaintainerSearchPattern.Should().Be(maintainer);
    }

    [Fact]
    public void An_instance_move_with_no_group_is_refused_at_registration()
    {
        var builder = new RouterBuilder().Add(Cache("items"));

        var act = () => builder.UseInstanceMove(new InstanceMoveOptions { Source = Connector(), StageSource = Stages(), Groups = [], ClockRegressionBound = TimeSpan.Zero }, _ => { });

        act.Should().Throw<InvalidOperationException>().WithMessage("*lists no group*");
    }

    [Fact]
    public void An_instance_move_with_null_groups_is_refused_as_a_null_argument()
    {
        var builder = new RouterBuilder().Add(Cache("items"));

        var act = () => builder.UseInstanceMove(new InstanceMoveOptions { Source = Connector(), StageSource = Stages(), Groups = null!, ClockRegressionBound = TimeSpan.Zero }, _ => { });

        act.Should().Throw<ArgumentNullException>().WithParameterName("options.Groups");
    }

    [Fact]
    public void The_pause_settings_are_read_from_the_router_section()
    {
        var config = Config(("FailureLimit", "5"), ("FailureWindow", "00:20:00"), ("ResumeSoak", "00:00:10"), ("HoldAlertAfter", "00:45:00"), ("MaxReadingAge", "00:01:00"));

        var settings = Reader(config)();

        settings.FailureLimit.Should().Be(5);
        settings.Window.Should().Be(TimeSpan.FromMinutes(20));
        settings.Soak.Should().Be(TimeSpan.FromSeconds(10));
        settings.AlertAfter.Should().Be(TimeSpan.FromMinutes(45));
        settings.ReadingAge.Should().Be(TimeSpan.FromMinutes(1));
    }

    [Fact]
    public void Unset_pause_settings_keep_the_defaults()
    {
        var settings = Reader(Config())();
        var defaults = new InstanceMovePauseSettings();

        settings.Should().BeEquivalentTo(new { defaults.FailureLimit, defaults.Window, defaults.Soak, defaults.AlertAfter, defaults.ReadingAge });
    }

    [Theory]
    [InlineData("FailureLimit", "0")]
    [InlineData("FailureWindow", "00:00:00")]
    [InlineData("ResumeSoak", "-00:00:01")]
    [InlineData("HoldAlertAfter", "-00:01:00")]
    [InlineData("MaxReadingAge", "00:00:00")]
    public async Task A_pause_setting_out_of_range_fails_the_start(string setting, string value)
    {
        var config = Config((setting, value));
        using var host = new HostBuilder().ConfigureServices(services => InstanceMovePauseOptions.Register(services, config.GetSection(Pause))).Build();

        var start = () => host.StartAsync(TestContext.Current.CancellationToken);

        await start.Should().ThrowAsync<OptionsValidationException>().WithMessage("*KeyMove:Pause*");
    }

    [Fact]
    public void A_reload_out_of_range_keeps_the_last_valid_pause_settings_and_a_valid_one_applies()
    {
        var config = Config(("FailureLimit", "4"));
        using var provider = Provider(config);
        var read = InstanceMovePauseOptions.Reader(provider.GetRequiredService<IOptionsMonitor<InstanceMovePauseOptions>>());
        read().FailureLimit.Should().Be(4);

        config[$"{Pause}:FailureLimit"] = "0";

        // The options monitor validates as the section reloads, and throws to whoever raised the reload.
        _ = Record.Exception(config.Reload);
        read().FailureLimit.Should().Be(4, "a refused reload keeps the last valid settings");
        config[$"{Pause}:FailureLimit"] = "many";
        _ = Record.Exception(config.Reload);
        read().FailureLimit.Should().Be(4, "a value the binder cannot read is refused like one out of range");

        config[$"{Pause}:FailureLimit"] = "6";
        config.Reload();
        read().FailureLimit.Should().Be(6);
    }

    [Fact]
    public void A_group_holds_and_exempts_the_streams_of_its_caches_that_have_a_topic_only()
    {
        var builder = new RouterBuilder()
            .Add(Cache("items"))
            .AddHash(new RouterHashCacheRegistration<Item> { Name = "rows", Group = Group, WithoutSource = true, RedisKey = key => key })
            .AddSet(new RouterSetCacheRegistration { Name = "queue", Group = Group, Cache = new RecordingSetCache(), RedisKey = key => key });

        var streams = InstanceStreams.Of([Group], RouterServiceCollectionExtensions.RoutedWithTopics(builder), new CacheOptions { KeyNamespace = "app" });

        streams.Caches.Should().Equal("items");
        streams.KeysOf(Group).Should().ContainSingle().Which.Should().EndWith("router:items", "a stream named for a hash or set cache is another writer's");
    }
    [Theory]
    [InlineData("app")]
    [InlineData("a[b")]
    [InlineData("a*b")]
    public void A_destination_with_no_maintainer_names_the_stream_namespace_itself_whatever_glob_characters_it_has(string keyNamespace)
    {
        var builder = new RouterBuilder().Add(Cache("orders"));
        var streams = InstanceStreams.Of([Group], builder.Routed, new CacheOptions { KeyNamespace = keyNamespace });
        var options = new InstanceHostOptions(new InstanceMoveSpec([Group], null!, new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0))), Substitute.For<IRedisConnector>(), RedisReadFrom.Master, "app", Substitute.For<ITopicProvider>(), Substitute.For<ITopicProvider>(), NullLogger.Instance);

        InstanceMoveHost.MaintainerOf(options, streams, (string.Empty, string.Empty))(Group).CheckDestination().Should().BeNull();
    }
    [Fact]
    public void A_group_holds_the_topic_stream_of_each_moved_cache_and_not_the_streams_that_share_its_prefix()
    {
        var builder = new RouterBuilder().Add(Cache("orders"));
        var streams = InstanceStreams.Of([Group], builder.Routed, new CacheOptions { KeyNamespace = "app" });

        streams.Rearm();

        var topic = streams.KeysOf(Group).Should().ContainSingle().Which;
        streams.Hold.HoldsStream(topic).Should().BeTrue();
        streams.Hold.HoldsStream(topic + "@v2").Should().BeFalse("a stream of an unrelated topic that shares the prefix is not the move's to hold back from cleanup");
    }
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_start_holds_the_streams_only_when_a_stack_publishes_over_them(bool selected)
    {
        var builder = new RouterBuilder().Add(Cache("orders"));
        var streams = InstanceStreams.Of([Group], builder.Routed, new CacheOptions { KeyNamespace = "app" });
        var topic = streams.KeysOf(Group)[0];

        streams.Select(selected);
        streams.Rearm();

        streams.Hold.HoldsStream(topic).Should().Be(selected);
    }

    [Fact]
    public void With_no_stack_publishing_over_streams_a_stream_of_a_cache_name_is_neither_exempted_nor_drained()
    {
        var builder = new RouterBuilder().Add(Cache("orders"));
        var streams = InstanceStreams.Of([Group], builder.Routed, new CacheOptions { KeyNamespace = "app" });

        streams.Select(false);

        streams.KeysOf(Group).Should().BeEmpty("a stream of the name belongs to another writer, which the drain would otherwise retire");
        streams.Caches.Should().Equal("orders");
        streams.StreamsWritten.Should().BeFalse();

        streams.Select(true);

        streams.KeysOf(Group).Should().ContainSingle();
        streams.Caches.Should().Equal("orders");
    }

    [Fact]
    public void A_pubsub_retry_leaves_the_hold_an_earlier_streams_attempt_took_until_the_state_confirms_its_release()
    {
        var builder = new RouterBuilder().Add(Cache("orders"));
        var streams = InstanceStreams.Of([Group], builder.Routed, new CacheOptions { KeyNamespace = "app" });
        var topic = streams.KeysOf(Group)[0];
        streams.Select(true);
        streams.Rearm();
        streams.Hold.HoldsStream(topic).Should().BeTrue();

        streams.Select(false);
        streams.Rearm();

        streams.Hold.HoldsStream(topic).Should().BeTrue("a hold is let go by the state-confirmed path only, never by an attempt that selects no streams");

        streams.Release(Group, 1);

        streams.Hold.HoldsStream(topic).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_group_holds_its_cache_streams_only_while_broadcast_is_on(bool broadcast)
    {
        var builder = new RouterBuilder().Add(Cache("items"));

        var streams = InstanceStreams.Of([Group], builder.Routed, new CacheOptions { BroadcastEnabled = broadcast, KeyNamespace = "app" });

        if (broadcast)
        {
            streams.KeysOf(Group).Should().NotBeEmpty();
            streams.Caches.Should().Equal("items");
        }
        else
        {
            streams.KeysOf(Group).Should().BeEmpty("no invalidation reaches a stream with broadcast off, so the group drains as a plain cache");
            streams.Caches.Should().BeEmpty();
        }
    }

    [Fact]
    public async Task With_an_instance_move_a_source_connection_carries_no_node_entry_of_the_destination()
    {
        var section = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { ["Caching:KeyNamespace"] = "app" }).Build().GetSection("Caching");
        var destination = Marker();
        var oldClient = Marker();
        var sourceInstance = Marker();
        var root = new ServiceCollection()
            .AddSingleton<IOptions<RedisCacheOptions>>(Options.Create(new RedisCacheOptions { KeyPrefix = "svc:" }))
            .AddSingleton(ConnectorOf(destination))
            .BuildServiceProvider();
        var name = RouterServiceCollectionExtensions.NodeListKey(new CacheOptions(), new RedisCacheOptions { RedisKeyStrategyFactory = PassThroughKeyStrategyFactory.Instance }).ToString();
        var builder = new RouterBuilder().Add(Cache("items")).UseSourceConnection(() => oldClient);
        builder.UseInstanceMove(new InstanceMoveOptions { Source = ConnectorOf(sourceInstance), StageSource = Stages(), Groups = [Group], ClockRegressionBound = TimeSpan.Zero }, moves => moves.UseLibraryKeyPrefix("lib:").AddGroup(Group));

        var setup = AdvertisementSetup.TryCreate(root, builder, "p1", section, NullLogger.Instance)!;

        // The old client's database is on the move's source instance; the router's own entry and its cutover records go through the destination's connector, which prefixes by itself.
        setup.Store.Key.ToString().Should().Be(name);
        (await setup.Store.DatabaseAsync(TestContext.Current.CancellationToken)).Should().BeSameAs(destination);
        setup.CutoverStore.Should().BeOfType<RedisCutoverStore>().Which.StateKey("g").ToString().Should().NotStartWith("svc:");

        // The move's source connector prepends its own prefix, which is not the destination's.
        setup.SourceStore!.Key.ToString().Should().Be(name);
        (await setup.SourceStore.DatabaseAsync(TestContext.Current.CancellationToken)).Should().BeSameAs(sourceInstance);
    }

    /// <summary>A process of each move holds up the other through the node list of the source, so both have to name it the same, and so does the pick.</summary>
    [Theory]
    [InlineData(":")]
    [InlineData("/")]
    public void A_router_with_key_moves_and_one_with_an_instance_move_use_the_same_node_list_on_the_source(string separator)
    {
        var section = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { ["Caching:KeyNamespace"] = "app", ["Caching:Separator"] = separator }).Build().GetSection("Caching");
        var root = new ServiceCollection().AddSingleton<IOptions<RedisCacheOptions>>(Options.Create(new RedisCacheOptions { KeyPrefix = "svc:" })).AddSingleton(Connector()).BuildServiceProvider();
        var keyMove = new RouterBuilder().Add(Cache("items")).UseKeyMove(Stages(), moves => moves.UseLibraryKeyPrefix("lib:").AddGroup(Group));
        var keyMoveOnSource = new RouterBuilder().Add(Cache("items")).UseSourceConnection(Marker).UseKeyMove(Stages(), moves => moves.UseLibraryKeyPrefix("lib:").AddGroup(Group));
        var instanceMove = new RouterBuilder().Add(Cache("items"))
            .UseInstanceMove(new InstanceMoveOptions { Source = Connector(), StageSource = Stages(), Groups = [Group], ClockRegressionBound = TimeSpan.Zero }, moves => moves.UseLibraryKeyPrefix("lib:").AddGroup(Group));

        var name = Setup(instanceMove).SourceStore!.Key.ToString();

        name.Should().Be($"caching{separator}nodes");
        Setup(keyMove).Store.Key.ToString().Should().Be(name);
        Setup(keyMoveOnSource).Store.Key.ToString().Should().Be("svc:" + name, "this connection adds no prefix, and the one of the instance move does");
        AdvertisementSetup.NodeListOf(new CacheOptions { Separator = separator[0] }).ToString().Should().Be(name, "the pick writes and reads there");

        AdvertisementSetup Setup(RouterBuilder builder) => AdvertisementSetup.TryCreate(root, builder, "p1", section, NullLogger.Instance)!;
    }

    [Fact]
    public void The_destination_only_records_of_an_instance_move_are_those_of_the_groups_outside_the_move()
    {
        var builder = new RouterBuilder().Add(Cache("items")).Add(Cache("others", "g2"));
        builder.UseInstanceMove(new InstanceMoveOptions { Source = Connector(), StageSource = Stages(), Groups = [Group], ClockRegressionBound = TimeSpan.Zero }, moves => moves.UseLibraryKeyPrefix("lib:").AddGroup(Group));

        var outside = RouterServiceCollectionExtensions.GroupsOutsideMove(builder);
        var records = RouterServiceCollectionExtensions.RouterRecordsOf(outside, "app");

        // Every group's records go through the library connection, so the destination's inventory must know those of a group outside the move too.
        outside.Should().Equal("g2");
        records.Keys.Should().BeEquivalentTo(RedisCutoverStore.RecordNames("app", "g2"));
        records.Values.Should().BeEquivalentTo([RedisType.String, RedisType.Hash], "a switch record is a string and the acknowledgements are a hash");
    }

    private static IConfigurationRoot Config(params (string Key, string Value)[] values) =>
        new ConfigurationBuilder().AddInMemoryCollection(values.ToDictionary(value => $"{Pause}:{value.Key}", value => (string?)value.Value)).Build();

    private static ServiceProvider Provider(IConfigurationRoot config)
    {
        var services = new ServiceCollection();
        InstanceMovePauseOptions.Register(services, config.GetSection(Pause));
        return services.BuildServiceProvider();
    }

    private static Func<InstanceMovePauseSettings> Reader(IConfigurationRoot config)
    {
        var provider = Provider(config);
        return InstanceMovePauseOptions.Reader(provider.GetRequiredService<IOptionsMonitor<InstanceMovePauseOptions>>());
    }

    private static RouterCacheRegistration<Item> Cache(string name, string group = Group) =>
        new() { Name = name, Group = group, Source = new FakeBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch)), RedisKey = key => key };

    private static IntFlagStageSource Stages() => new((_, _, _) => ValueTask.FromResult(0));

    private static IRedisConnector Connector() => InterceptingProxy.Wrap<IRedisConnector>(null!, (_, _) => null);

    private static IDatabase Marker() => InterceptingProxy.Wrap<IDatabase>(null!, (_, _) => null);

    private static IRedisConnector ConnectorOf(IDatabase database) =>
        InterceptingProxy.Wrap<IRedisConnector>(null!, (method, _) => method.Name == "get_Database" ? database : method.Name == nameof(IRedisConnector.ConnectAsync) ? ValueTask.CompletedTask : null);
}
