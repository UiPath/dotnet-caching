using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// A router with an instance move: its own connection is the destination, the source stack runs on the move's connector, and an acknowledgement moves the group's listening.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveRouterRedisTests(TwoServerFixture fixture) : IAsyncLifetime
{
    private const string Group = "g1";
    private const string Section = "RouterCaching";
    private const string NotificationsSetting = "notify-keyspace-events";
    private const string GroupCreated = "xgroup-create";
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(3);

    // The routers of these rows advertise in the shared node list, which a later row on the same servers would read as other nodes.
    private static readonly RedisKey NodeList = RouterServiceCollectionExtensions.NodeListKey(new CacheOptions(), new RedisCacheOptions { RedisKeyStrategyFactory = PassThroughKeyStrategyFactory.Instance });

    private readonly string _id = Guid.NewGuid().ToString("N")[..8];
    private readonly List<ServiceProvider> _providers = [];
    private ConnectionMultiplexer? _src;
    private ConnectionMultiplexer? _dst;
    private InstanceMoveSpec? _move;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1, TWO_SERVER_SRC and TWO_SERVER_DST to run.");
        _src = await ConnectionMultiplexer.ConnectAsync($"{TwoServerFixture.Src},allowAdmin=true");
        _dst = await ConnectionMultiplexer.ConnectAsync($"{TwoServerFixture.Dst},allowAdmin=true");
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var provider in _providers)
        {
            await provider.DisposeAsync();
        }

        await DeleteAsync(_src);
        await DeleteAsync(_dst);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_host_publishes_the_source_topics_on_the_source_and_the_destination_topics_on_the_router_connection(bool onSource)
    {
        var provider = Router();
        var options = RouterServiceCollectionExtensions.InstanceHostOptionsOf(provider, _move!, provider.GetRequiredService<IRedisConnector>(), "imr");
        var topics = onSource ? options.SourceTopics : options.DestinationTopics;
        var events = provider.GetRequiredKeyedService<ICacheEventFactory>(RouterServiceCollectionExtensions.StackName);
        var topic = "t" + _id;

        (await topics.Create(new TopicKey(topic)).PublishAsync(events.Create("items", KnownEventTypes.CacheRemoved, new CacheEventData("k")), Ct)).Should().BeTrue();

        (await KeysAsync(_src!, topic)).Should().Be(onSource ? 1 : 0);
        (await KeysAsync(_dst!, topic)).Should().Be(onSource ? 0 : 1);
    }

    [Fact]
    public void An_acknowledgement_of_the_node_moves_the_listening_of_its_instance_move_group()
    {
        var router = (Router)Router().GetRequiredService<IRouter>();
        var listening = router.InstanceListening![Group];

        router.KeyMove!.Setup.BeforeAck!(Group, InstanceStates.Acted(KeyMoveStates.Preparing, 3)).Should().BeTrue();

        listening.Takes(RecordSide.Src).Should().BeTrue();
        listening.Takes(RecordSide.Dst).Should().BeFalse();
    }

    [Fact]
    public void The_router_reads_the_pause_settings_and_the_server_clock_bound_from_its_key_move_section()
    {
        var provider = Router(configure: settings =>
        {
            settings[$"{Section}:KeyMove:Pause:FailureLimit"] = "5";
            settings[$"{Section}:KeyMove:Pause:ResumeSoak"] = "00:00:10";
            settings[$"{Section}:KeyMove:ClockSkewBound"] = "00:00:07";
        });

        var setup = ((Router)provider.GetRequiredService<IRouter>()).KeyMove!.Setup;

        var pause = setup.PauseSettings!();
        pause.FailureLimit.Should().Be(5);
        pause.Soak.Should().Be(TimeSpan.FromSeconds(10));
        setup.State.ClockSkewBound.Should().Be(TimeSpan.FromSeconds(7));
    }

    [Fact]
    public async Task An_acknowledgement_holds_the_streams_of_the_group_and_of_any_version_until_its_move_is_closed()
    {
        var provider = Router();
        var router = (Router)provider.GetRequiredService<IRouter>();
        var own = await PublishedStreamAsync(provider, "items");
        var version = await PublishedStreamAsync(provider, "items@v7");
        var other = await PublishedStreamAsync(provider, "itemsx");

        router.KeyMove!.Setup.BeforeAck!(Group, InstanceStates.Acted(KeyMoveStates.Preparing, 3));
        var held = new[] { own, version, other }.Select(router.InstanceStreams!.Hold.HoldsStream).ToArray();
        router.KeyMove.Setup.BeforeAck(Group, InstanceStates.Acted(KeyMoveStates.Done, 9));

        held.Should().Equal(true, true, false);
        router.InstanceStreams.Hold.HoldsStream(own).Should().BeFalse();
        router.InstanceStreams.Hold.HoldsStream(version).Should().BeFalse();
    }

    [Fact]
    public void The_stream_maintainer_on_the_router_connection_takes_the_hold_at_registration()
    {
        var provider = Router();
        var streams = ((Router)provider.GetRequiredService<IRouter>()).InstanceStreams!;

        provider.GetServices<IHostedService>().OfType<RedisStreamHealthMaintainer>().Should().ContainSingle().Which.GroupHold.Should().BeSameAs(streams.Hold);
    }

    [Fact]
    public void The_source_stack_runs_no_stream_maintainer_since_the_retire_and_the_stream_cap_bound_its_streams()
    {
        var provider = Router();
        _ = provider.GetRequiredService<IRouter>();

        provider.GetRequiredKeyedService<StackServices>(RouterServiceCollectionExtensions.SourceStackName).HostedServices.OfType<RedisStreamHealthMaintainer>().Should().BeEmpty();
        new RedisStreamsTopicOptions().MaxLength.Should().BePositive("every entry a source stream takes is capped while its retire waits");
    }

    [Fact]
    public void A_version_stream_is_not_retired_so_it_stays_on_the_source_and_holds_the_source_retired_report()
    {
        var streams = ((Router)Router().GetRequiredService<IRouter>()).InstanceStreams!;
        var released = new StateRecord(KeyMoveStates.Done, MoverPasses.Forward, 5, "id-1", true, 1, string.Empty, 7, string.Empty, string.Empty, "id-1", Swept: "id-1", Claim: string.Empty, Release: "released");
        var inventory = new InstanceInventory(0, 0, [], new Dictionary<int, long>(), []) { Streams = 1 };
        NodeAdvert[] retired = [new("a", TimeSpan.Zero, ["km", NodeAdvert.SourceRetired(Group)])];

        streams.KeysOf(Group).Should().NotBeEmpty().And.NotContain(key => key.Contains('@'), "the retire takes each cache's own topic, not the topics of its versions");
        new InstanceDecommission(Group, InstanceDecommission.DefaultRetireSoak, new ManualTimeProvider(DateTimeOffset.UnixEpoch)).Observe(released, retired, inventory, [])
            .Waiting.Should().Contain(InstanceDecommission.StreamsLeft, "a version stream left on the source keeps the inventory from being clean");
    }

    [Fact]
    public async Task The_host_opens_each_instance_on_its_own_server_with_separate_reads_and_effects()
    {
        var provider = Router();
        var router = (Router)provider.GetRequiredService<IRouter>();
        var tag = $"{{s{_id}}}:";
        var connects = 0;
        var source = InterceptingProxy.Wrap<IRedisConnector>(new PrefixingConnector(_src!, tag), (method, _) =>
        {
            if (method.Name == nameof(IRedisConnector.ConnectAsync))
            {
                connects++;
            }

            return InterceptingProxy.Proceed;
        });
        var move = _move! with { Source = source };
        var options = RouterServiceCollectionExtensions.InstanceHostOptionsOf(provider, move, provider.GetRequiredService<IRedisConnector>(), "imr" + _id);
        var host = await InstanceMoveHost.OpenAsync(options, router.KeyMove!, router.InstanceListening!, new ManualTimeProvider(DateTimeOffset.UnixEpoch), Ct);
        IConnectionMultiplexer[] opened;
        try
        {
            connects.Should().Be(1, "the host connects a connector of any kind before it reads it");
            await host.DataOf(RecordSide.Src).Db.StringSetAsync("k" + _id, "s");
            await host.DataOf(RecordSide.Dst).Db.StringSetAsync("k" + _id, "d");

            (await _src!.GetDatabase().StringGetAsync(tag + "k" + _id)).ToString().Should().Be("s");
            (await _dst!.GetDatabase().StringGetAsync("k" + _id)).ToString().Should().Be("d");
            Port(host.Witness.ConnectionOf(RecordSide.Src)).Should().Be(Port(_src));
            Port(host.Witness.ConnectionOf(RecordSide.Dst)).Should().Be(Port(_dst!));
            opened = [host.Witness.ConnectionOf(RecordSide.Src), host.Witness.ConnectionOf(RecordSide.Dst), host.Writer.ScriptsOf(RecordSide.Src).Multiplexer, host.Writer.ScriptsOf(RecordSide.Dst).Multiplexer];
            opened.Distinct().Should().HaveCount(4);
            host.For(Group).Should().BeSameAs(host);
            host.Transport(Group)!.Source.Should().BeSameAs(options.SourceTopics);
            host.For("other").Should().BeNull();
            host.Transport("other").Should().BeNull();
            await _src!.GetDatabase().StringSetAsync(tag + "lib:n:items:a" + _id, "s");
            await _dst!.GetDatabase().StringSetAsync("lib:n:items:b" + _id, "d");
            (await ScanAsync(host, RecordSide.Src)).Should().ContainSingle().Which.Should().EndWith("a" + _id);
            (await ScanAsync(host, RecordSide.Dst)).Should().ContainSingle().Which.Should().EndWith("b" + _id);
            host.Writer.ReplicaWait.Should().BeOfType<InstanceDurableWait>();
            host.NodeParts.Movers!.Witness.ConnectionOf(RecordSide.Src).Should().BeSameAs(host.Writer.ScriptsOf(RecordSide.Src).Multiplexer, "the mover writes through the effect connections");
            host.NodeParts.Movers.EffectChanges.Should().NotBeSameAs(host.NodeParts.Views.Changes, "a promotion unit watches the connections its effects go on");
        }
        finally
        {
            await host.DisposeAsync();
        }

        opened.Should().OnlyContain(mux => !mux.IsConnected);
    }

    [Fact]
    public async Task A_read_through_the_host_before_the_node_has_any_answer_reads_the_state_and_fails_closed_when_that_read_fails()
    {
        // The router's own start refuses its source, so the host below is the only one on the node.
        var provider = Router(source: SourceTheRouterRefuses("imr" + _id));
        var router = (Router)provider.GetRequiredService<IRouter>();
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var options = RouterServiceCollectionExtensions.InstanceHostOptionsOf(provider, TaggedSource(), provider.GetRequiredService<IRedisConnector>(), "imr" + _id);
        var host = await InstanceMoveHost.OpenAsync(options, router.KeyMove!, router.InstanceListening!, clock, Ct);
        try
        {
            var monitor = router.KeyMove!.Monitor;
            monitor.Register(router.KeyMove.Setup.Groups);
            var client = new InstanceMoveClient<Item>(Group, new InstanceMoveCacheRequirements("items"), key => "lib:n:items:" + key, ItemCodec.Instance, host, clock, () => InstanceMoveRig.Settle);
            host.Unanswered(Group).Should().BeTrue();

            (await client.ReadAsync("a" + _id, Ct)).Kind.Should().Be(ReadOutcome.Unavailable, "the node's state connection is not up yet");

            host.Unanswered(Group).Should().BeFalse("the node tried to read the state");
            monitor.HasRead(Group).Should().BeFalse();
        }
        finally
        {
            await host.DisposeAsync();
        }
    }

    [Fact]
    public async Task A_named_destination_takes_the_router_and_leaves_the_application_caches_on_the_application_connector()
    {
        // The application's connector stays on the source server, as an application with caches outside the move keeps it.
        var app = "imr" + _id;
        var destination = ConnectorOn(TwoServerFixture.Dst!, app);
        var provider = Router(SourceConnector(app), applicationEndpoint: TwoServerFixture.Src, destination: destination);
        try
        {
            var router = (Router)provider.GetRequiredService<IRouter>();
            var direct = provider.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis);
            var routed = provider.GetRequiredKeyedService<ICacheFactory>(RouterServiceCollectionExtensions.StackName).CreateCache(KnownCacheProviderNames.Redis);

            await direct.SetAsync("direct" + _id, "a", TimeSpan.FromMinutes(1), Ct);
            await routed.SetAsync("routed" + _id, "r", TimeSpan.FromMinutes(1), Ct);

            router.Connector.Should().BeSameAs(destination);
            (await KeysAsync(_src!, "direct" + _id)).Should().Be(1, "a cache outside the move stays on the application's connector");
            (await KeysAsync(_dst!, "direct" + _id)).Should().Be(0);
            (await KeysAsync(_dst!, "routed" + _id)).Should().Be(1, "the router's stack writes through the destination");
            (await KeysAsync(_src!, "routed" + _id)).Should().Be(0);
        }
        finally
        {
            // The router leads the group on the destination; its lease would stay for the next row, whose gate counts it as a key of the group.
            _providers.Remove(provider);
            await provider.DisposeAsync();
            await _src!.GetDatabase().KeyDeleteAsync($"lib:mg:{{{Group}}}:lead");
            await _dst!.GetDatabase().KeyDeleteAsync($"lib:mg:{{{Group}}}:lead");
        }
    }

    [Fact]
    public void An_instance_move_refuses_one_connector_as_its_source_and_destination()
    {
        var connector = SourceConnector("imr" + _id);
        var move = new InstanceMoveOptions { Source = connector, Destination = connector, StageSource = new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)), Groups = [Group], ClockRegressionBound = Bound };

        FluentActions.Invoking(() => move.ToSpec().Validate(RedisReadFrom.Master, RedisReadFrom.Master, keyMoveConfigured: false))
            .Should().Throw<InvalidOperationException>().WithMessage("*separate connectors*");
    }

    [Fact]
    public async Task The_host_keeps_the_destination_prefix_on_the_data_scans_and_records_of_the_destination()
    {
        var provider = Router();
        var router = (Router)provider.GetRequiredService<IRouter>();
        var tag = $"{{d{_id}}}:";
        var options = RouterServiceCollectionExtensions.InstanceHostOptionsOf(provider, TaggedSource(), new PrefixingConnector(_dst!, tag), "imr" + _id);
        var host = await InstanceMoveHost.OpenAsync(options, router.KeyMove!, router.InstanceListening!, new ManualTimeProvider(DateTimeOffset.UnixEpoch), Ct);
        try
        {
            host.NodeParts.Placement.Names(RecordSide.Dst).ConnectorPrefix.Should().Be(tag);
            await host.DataOf(RecordSide.Dst).Db.StringSetAsync("k" + _id, "data");
            await host.NodeParts.Connections.Barrier(RecordSide.Dst).StringSetAsync("r" + _id, "record");
            await _dst!.GetDatabase().StringSetAsync(tag + "lib:n:items:b" + _id, "d");
            await _dst.GetDatabase().StringSetAsync("lib:n:items:c" + _id, "d");

            (await _dst.GetDatabase().StringGetAsync(tag + "k" + _id)).ToString().Should().Be("data");
            (await _dst.GetDatabase().StringGetAsync(tag + "r" + _id)).ToString().Should().Be("record");
            (await ScanAsync(host, RecordSide.Dst)).Should().ContainSingle().Which.Should().EndWith("b" + _id);
        }
        finally
        {
            await host.DisposeAsync();
        }
    }

    [Fact]
    public async Task The_router_writes_its_node_entry_on_the_source_of_an_instance_move_too()
    {
        var advertiser = ((Router)Router().GetRequiredService<IRouter>()).Advertiser!;
        var key = advertiser.Mirror!.Key;
        try
        {
            (await advertiser.WriteAsync(Ct)).Should().BeTrue();

            (await _src!.GetDatabase().HashExistsAsync(key, advertiser.Field)).Should().BeTrue();
            (await _dst!.GetDatabase().HashExistsAsync(key, advertiser.Field)).Should().BeTrue();
        }
        finally
        {
            await _src!.GetDatabase().HashDeleteAsync(key, advertiser.Field);
            await _dst!.GetDatabase().HashDeleteAsync(key, advertiser.Field);
        }
    }

    [Fact]
    public async Task A_mirror_that_cannot_be_written_leaves_the_node_entry_written()
    {
        var key = new RedisKey("nodes" + _id);
        var down = new InvalidOperationException("source down");
        var logger = new LevelLogger();
        using var advertiser = new RouterAdvertiser(
            new RouterAdvertisementStore(_ => ValueTask.FromResult<IDatabase>(_dst!.GetDatabase()), key),
            "n" + _id,
            "b",
            [],
            TimeSpan.FromSeconds(1),
            TimeSpan.FromSeconds(1),
            new ManualTimeProvider(DateTimeOffset.UnixEpoch),
            logger)
        {
            Mirror = new RouterAdvertisementStore(_ => ValueTask.FromException<IDatabase>(down), key),
        };

        (await advertiser.WriteAsync(Ct)).Should().BeTrue();

        (await _dst!.GetDatabase().HashExistsAsync(key, advertiser.Field)).Should().BeTrue();
        logger.Levels.Should().Equal(LogLevel.Warning);
    }

    [Fact]
    public async Task A_mirror_that_hangs_is_given_up_after_one_interval_and_leaves_the_node_entry_written()
    {
        var key = new RedisKey("nodes" + _id);
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var capped = false;
        var hanging = new TaskCompletionSource<IDatabase>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var advertiser = new RouterAdvertiser(
            new RouterAdvertisementStore(_ => ValueTask.FromResult<IDatabase>(_dst!.GetDatabase()), key),
            "n" + _id,
            "b",
            [],
            TimeSpan.FromSeconds(1),
            TimeSpan.FromSeconds(1),
            clock,
            NullLogger.Instance)
        {
            Mirror = new RouterAdvertisementStore(
                token =>
                {
                    token.Register(() => capped = true);
                    reached.TrySetResult();
                    return new ValueTask<IDatabase>(hanging.Task);
                },
                key),
        };

        try
        {
            var write = advertiser.WriteAsync(Ct);
            await reached.Task.WaitAsync(Ct);
            write.IsCompleted.Should().BeFalse("the mirror has not answered");

            // The store's write goes to a live server and may be in flight still, and the clock ends its cap too. The mirror's cap exists already and the store's follows, so one timer
            // left of two means the store's write is over and its cap is disposed; the entry on the server alone would not say so, as the write can still be on its way back to the advertiser.
            await clock.WaitForTimersAsync(() => clock.TimersCreated >= 2 && clock.TimerCount == 1);
            clock.Advance(TimeSpan.FromSeconds(1));

            // The cap's timer runs inside Advance, so an uncapped write fails here and never waits.
            capped.Should().BeTrue("the mirror write is given up after one interval");
            (await write.WaitAsync(Ct)).Should().BeTrue();
            (await _dst!.GetDatabase().HashExistsAsync(key, advertiser.Field)).Should().BeTrue();
        }
        finally
        {
            hanging.TrySetCanceled(Ct);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void The_broadcast_kind_of_each_side_is_the_kind_of_its_own_registered_topic(bool pubSub)
    {
        var provider = Router(configure: pubSub ? PubSub : null);
        var router = (Router)provider.GetRequiredService<IRouter>();
        var options = RouterServiceCollectionExtensions.InstanceHostOptionsOf(provider, _move!, provider.GetRequiredService<IRedisConnector>(), "imr" + _id);
        var kind = pubSub ? InstanceBroadcast.PubSub : InstanceBroadcast.Streams;

        var parts = InstanceMoveHost.GatesOf(
            options with { SourceTopics = new UnknownTopics() },
            router.InstanceGates!,
            router.KeyMove!.Setup.KeySpace,
            (string.Empty, string.Empty),
            (null!, null!),
            new CapabilitySnapshot(null, null!, null!),
            _ => throw new InvalidOperationException("no probe in this row"));

        parts.Broadcast.Source.Should().Be(InstanceBroadcast.Unknown);
        parts.Broadcast.Destination.Should().Be(kind);
        InstanceMoveHost.BroadcastOf(options.SourceTopics).Should().Be(kind);
    }

    [Theory]
    [InlineData("redis_only", false)]
    [InlineData("layered", true)]
    [InlineData("layered_without_clear", false)]
    [InlineData("layered_and_memory_only", false)]
    public void The_host_reads_whether_the_destination_clears_on_a_reconnect_gap_from_its_caches(string caches, bool clears)
    {
        Action<ICachingBuilder>? caching = caches switch
        {
            "layered" => builder => builder.AddInMemoryRedis(_ => { }),
            "layered_without_clear" => builder => builder.AddInMemoryRedis(options => options.ClearLocalOnReconnect = false),
            "layered_and_memory_only" => builder => builder.AddInMemoryRedis(_ => { }).AddMemory(_ => { }),
            _ => null,
        };
        var provider = Router(caching: caching);

        var options = RouterServiceCollectionExtensions.InstanceHostOptionsOf(provider, _move!, provider.GetRequiredService<IRedisConnector>(), "imr" + _id);

        options.DestinationClearsOnGap.Should().Be(clears);
    }

    [Fact]
    public void The_router_reads_the_gate_settings_and_the_destination_opt_in_from_its_section()
    {
        var provider = Router(configure: settings =>
        {
            settings[$"{Section}:InstanceMove:CapacityGrowthFactor"] = "2";
            settings[$"{Section}:InstanceMove:DestinationPubSub"] = "true";
        });

        var gates = ((Router)provider.GetRequiredService<IRouter>()).InstanceGates!;

        gates.Settings.CapacityGrowthFactor.Should().Be(2);
        gates.DestinationPubSubOptIn.Should().BeTrue();
    }

    [Fact]
    public async Task The_host_hands_its_node_the_gate_facts_of_the_router_and_the_generations_of_its_probes()
    {
        var provider = Router();
        var router = (Router)provider.GetRequiredService<IRouter>();
        var gates = router.InstanceGates!;
        var options = RouterServiceCollectionExtensions.InstanceHostOptionsOf(provider, TaggedSource(), provider.GetRequiredService<IRedisConnector>(), "imr" + _id) with { Gates = gates };
        var host = await InstanceMoveHost.OpenAsync(options, router.KeyMove!, router.InstanceListening!, new ManualTimeProvider(DateTimeOffset.UnixEpoch), Ct);
        try
        {
            var parts = host.NodeParts.Gates!;

            parts.Capabilities.Generations.Should().Be(await host.NodeParts.Generations.ReadPairAsync(Ct)).And.NotBeNull();
            parts.SourceAdverts.Should().BeSameAs(gates.SourceAdverts);
            parts.Registration.NodeListKey.Should().Be(router.Advertiser!.Mirror!.Key.ToString());
            parts.Broadcast.Should().Be(new InstanceMoveBroadcast(InstanceBroadcast.Streams, InstanceBroadcast.Streams, false, false));
            parts.ClockRegressionBound.Should().Be(Bound);
            parts.Groups.Should().Equal(Group);
            parts.ReceivingStreams(Group).Should().NotBeEmpty().And.Equal(router.InstanceStreams!.KeysOf(Group));
            parts.StreamCaches.Should().Equal("items");
            parts.Maintainer(Group).Check().Should().BeNull();
        }
        finally
        {
            await host.DisposeAsync();
        }
    }

    [Fact]
    public void The_router_counts_the_keys_its_instance_mover_moves_on_the_router_meter()
    {
        var provider = Router();
        var router = (Router)provider.GetRequiredService<IRouter>();

        router.KeyMove!.CountMoved.Should().Be((Action<string, string>)RouterTelemetry.CountMoverMoved);
    }

    [Fact]
    public async Task A_router_with_broadcast_off_hands_its_gates_a_disabled_broadcast_and_no_stream_cache()
    {
        var provider = Router(configure: settings => settings[$"{Section}:BroadcastEnabled"] = "false");
        var router = (Router)provider.GetRequiredService<IRouter>();
        var options = RouterServiceCollectionExtensions.InstanceHostOptionsOf(provider, TaggedSource(), provider.GetRequiredService<IRedisConnector>(), "imr" + _id) with { Gates = router.InstanceGates! };
        var host = await InstanceMoveHost.OpenAsync(options, router.KeyMove!, router.InstanceListening!, new ManualTimeProvider(DateTimeOffset.UnixEpoch), Ct);
        try
        {
            var parts = host.NodeParts.Gates!;

            parts.Broadcast.Should().Be(new InstanceMoveBroadcast(InstanceBroadcast.Disabled, InstanceBroadcast.Disabled, false, false));
            parts.StreamCaches.Should().BeEmpty();
            parts.ReceivingStreams(Group).Should().BeEmpty();
        }
        finally
        {
            await host.DisposeAsync();
        }
    }

    [Fact]
    public async Task The_host_refuses_a_router_key_prefix_that_differs_from_the_prefix_of_its_connection()
    {
        var provider = Router(redis: options => options.KeyPrefix = $"{{x{_id}}}:");
        var router = (Router)provider.GetRequiredService<IRouter>();
        var options = RouterServiceCollectionExtensions.InstanceHostOptionsOf(provider, TaggedSource(), provider.GetRequiredService<IRedisConnector>(), "imr" + _id);

        var open = () => InstanceMoveHost.OpenAsync(options, router.KeyMove!, router.InstanceListening!, new ManualTimeProvider(DateTimeOffset.UnixEpoch), Ct);

        await open.Should().ThrowAsync<InvalidOperationException>().WithMessage("*destination*could not be verified*");
    }

    [Fact]
    public async Task The_host_refuses_a_clustered_destination_whose_prefix_has_no_hash_tag_before_it_probes()
    {
        var provider = Router();
        var router = (Router)provider.GetRequiredService<IRouter>();
        var real = new PrefixingConnector(_dst!, $"d{_id}:");
        var configurationReads = 0;
        var server = InterceptingProxy.Wrap(_dst!.GetServer(_dst.GetEndPoints()[0]), (method, _) => method.Name == "get_ServerType" ? ServerType.Cluster : InterceptingProxy.Proceed);
        var mux = InterceptingProxy.Wrap<IConnectionMultiplexer>(_dst, (method, _) =>
        {
            if (method.Name == "get_Configuration")
            {
                configurationReads++;
            }

            return method.Name == nameof(IConnectionMultiplexer.GetServers) ? new[] { server } : InterceptingProxy.Proceed;
        });
        var database = InterceptingProxy.Wrap(real.Database, (method, _) => method.Name == "get_Multiplexer" ? mux : InterceptingProxy.Proceed);
        var destination = InterceptingProxy.Wrap<IRedisConnector>(real, (method, _) => method.Name == "get_Database" ? database : InterceptingProxy.Proceed);
        var options = RouterServiceCollectionExtensions.InstanceHostOptionsOf(provider, TaggedSource(), destination, "imr" + _id);

        var open = () => InstanceMoveHost.OpenAsync(options, router.KeyMove!, router.InstanceListening!, new ManualTimeProvider(DateTimeOffset.UnixEpoch), Ct);

        await open.Should().ThrowAsync<InvalidOperationException>().WithMessage("*destination*is a cluster*no hash tag*");
        configurationReads.Should().Be(0, "the refusal comes before the probe, which reads the connection's configuration");
    }

    [Fact]
    public async Task A_node_with_an_instance_move_starts_on_the_host_parts_with_the_instance_claim()
    {
        var router = (Router)Router(new PrefixingConnector(_src!, $"{{s{_id}}}:")).GetRequiredService<IRouter>();

        await RouterTestBase.WaitForLibraryAsync(router, Ct);

        router.Mode.Should().Be(RouterMode.Library);
        router.KeyMove!.InstanceParts.Should().NotBeNull();
        router.KeyMove.Claim.Should().BeOfType<AdmissionRecordingClaim>();
        router.KeyMove.ClaimConnection.Should().BeNull();
        router.KeyMove.MoverDrain.Should().BeOfType<InstanceMoverStatus>();
        var streams = router.KeyMove.InstanceParts!.Streams!;
        streams.StreamsOf(Group).Should().NotBeEmpty();
        streams.Hold.Should().NotBeNull();
        var departed = () => streams.DepartedNodes!(Ct);
        await departed.Should().NotThrowAsync();
        var dryRun = () => router.DryRunAsync(Group, cancellationToken: Ct);
        await dryRun.Should().ThrowAsync<InvalidOperationException>().WithMessage("*instance move*leader runs the dry run over the source*");
    }

    [Fact(Timeout = 60000)]
    public async Task The_start_gate_counts_the_routers_own_records_on_a_destination_with_broadcast_streams_as_the_groups_own()
    {
        var provider = Router(new PrefixingConnector(_src!, $"{{s{_id}}}:"));
        var server = _dst!.GetServer(_dst.GetEndPoints()[0]);
        var notifications = (await server.ConfigGetAsync(NotificationsSetting)).Single().Value;
        Router router;
        await server.ConfigSetAsync(NotificationsSetting, notifications + "Kt");
        try
        {
            // The group's reader makes the stream after the start, on its first read; the server's event is the row's signal.
            var channel = $"__keyspace@{provider.GetRequiredService<IRedisConnector>().Database.Database}__:{StreamOf(provider, RouterServiceCollectionExtensions.StackName)}";
            var stream = await _dst.GetSubscriber().SubscribeAsync(RedisChannel.Literal(channel));
            router = (Router)provider.GetRequiredService<IRouter>();
            await RouterTestBase.WaitForLibraryAsync(router, Ct);
            (await stream.ReadAsync(TestContext.Current.CancellationToken)).Message.Should().Be(GroupCreated);
        }
        finally
        {
            await server.ConfigSetAsync(NotificationsSetting, notifications);
        }

        var node = router.KeyMove!.InstanceParts!;
        var gates = node.Gates!;
        var acks = RedisCutoverStore.RecordNames(ScopeTokens.For("imrr" + _id), Group).Last();
        var names = node.Placement.Names(RecordSide.Dst);
        await node.Views.Destination.HashSetAsync(acks, "node", "1");

        // The router writes these before any pend: its slot control and the state's enrollment. Their names carry no test id, so the row removes them.
        RedisKey[] records = [names.Control(Group, 0), names.InstanceEnrollment(Group, RecordSide.Dst)];
        await node.Views.Destination.HashSetAsync(records[0], StateFields.State, KeyMoveStates.Off);
        await node.Views.Destination.HashSetAsync(records[1], MoveScripts.EnrollmentField, "e1");
        try
        {
            // The lease loop writes the lead record in the background; once an attempt of the row's own ended the record is there, whoever holds it.
            await router.KeyMove.HoldLeaseAsync(Group);
            var raw = node.Views.Raw(RecordSide.Dst);
            var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
            var scanner = new MasterScanner(raw.Multiplexer.GetServers, node.DestinationTopology, raw.Database, string.Empty, clock, TimeSpan.FromSeconds(1));
            var reader = new InstanceInventoryReader(scanner, gates.Destination, raw, gates.Registration, clock)
                .ForDestinationGate(node.Placement.Claim(RecordSide.Dst).Key.ToString(), gates.ReceivingStreams(Group));

            var inventory = await reader.ReadAsync(0, Ct);

            inventory.Classes.Should().Contain(new KeyValuePair<InstanceKeyClass, long>(InstanceKeyClass.RouterRecord, 1));
            inventory.ReceivingStreams.Should().Be(inventory.Streams).And.BePositive("the router created the group's broadcast stream at start");
            inventory.SlotControlsByGroup.Should().Contain(Group, 1);
            inventory.AdmissionControlsByGroup.Should().Contain(Group, 2, "the lead record and the state's enrollment");
            InstanceMoveGates.DestinationNotEmpty(inventory, Group, allowStreams: true).Should().BeNull();
        }
        finally
        {
            await node.Views.Destination.KeyDeleteAsync(records);
        }
    }

    [Fact]
    public void A_replica_read_on_the_router_connection_fails_the_host()
    {
        var provider = Router(redis: options => options.ReadFrom = RedisReadFrom.Replica);

        var act = () => provider.GetRequiredService<IRouter>();

        act.Should().Throw<InvalidOperationException>().WithMessage("*primary-only reads*");
    }

    [Fact]
    public async Task The_library_release_removes_the_topic_group_on_both_instances()
    {
        var provider = Router();
        var dst = provider.GetRequiredService<IRedisConnector>();
        var source = await StreamGroupAsync(provider, RouterServiceCollectionExtensions.SourceStackName, _src!);
        var destination = await StreamGroupAsync(provider, RouterServiceCollectionExtensions.StackName, _dst!);

        await RouterServiceCollectionExtensions.LibraryTopicRelease(provider, _move, dst)(RouterTopics.Of("items"), Ct);

        (await GroupsAsync(_src!, source.Stream)).Should().NotContain(source.Group);
        (await GroupsAsync(_dst!, destination.Stream)).Should().NotContain(destination.Group);
    }

    private static async Task<List<string>> ScanAsync(InstanceMoveHost host, RecordSide side)
    {
        var keys = new List<string>();
        await foreach (var key in ((IInstanceKeyScan)host).KeysAsync(Group, "items", side, Ct))
        {
            keys.Add(key);
        }

        return keys;
    }

    private static int Port(IConnectionMultiplexer mux) => mux.GetEndPoints()[0] switch
    {
        System.Net.IPEndPoint ip => ip.Port,
        System.Net.DnsEndPoint dns => dns.Port,
        var other => throw new InvalidOperationException($"Unexpected endpoint {other}."),
    };

    private static RedisKey StreamOf(IServiceProvider provider, string stack) =>
        new PrefixStrategy(RedisKeyspaces.Streams, provider.GetRequiredKeyedService<IOptions<CacheOptions>>(stack).Value).GetRedisKey(RouterTopics.Of("items"));

    private static async Task<(RedisKey Stream, string Group)> StreamGroupAsync(IServiceProvider provider, string stack, ConnectionMultiplexer mux)
    {
        var options = provider.GetRequiredKeyedService<IOptions<CacheOptions>>(stack).Value;
        var stream = StreamOf(provider, stack);
        var group = (options.SourceUri ?? CacheOptions.MachineUri).ToString().ToLowerInvariant();
        await mux.GetDatabase().ExecuteAsync("XGROUP", "CREATE", stream, group, "$", "MKSTREAM");
        (await GroupsAsync(mux, stream)).Should().Contain(group);
        return (stream, group);
    }

    private static async Task<string[]> GroupsAsync(ConnectionMultiplexer mux, RedisKey stream) =>
        [.. (await mux.GetDatabase().StreamGroupInfoAsync(stream)).Select(info => info.Name)];

    private static async Task<int> KeysAsync(ConnectionMultiplexer mux, string topic)
    {
        var count = 0;
        await foreach (var _ in mux.GetServer(mux.GetEndPoints()[0]).KeysAsync(pattern: $"*{topic}*"))
        {
            count++;
        }

        return count;
    }

    private static Dictionary<string, string?> Connection(string endpoint, string app) => new()
    {
        ["Caching:KeyNamespace"] = app,
        ["Caching:DefaultCache"] = KnownCacheProviderNames.Redis,
        ["Caching:Connections:Redis:ConnectionString"] = endpoint,
        ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
        ["Caching:Connections:Redis:PlannedMaintenanceEnabled"] = "false",
        ["Caching:DefaultTopic"] = KnownTopicNames.RedisStreams,
        ["Caching:Broadcast:RedisStreams:Enabled"] = "true",
        ["Caching:Broadcast:RedisPubSub:Enabled"] = "false",
    };

    private static void PubSub(Dictionary<string, string?> settings)
    {
        settings[$"{Section}:DefaultTopic"] = KnownTopicNames.RedisPubSub;
        settings[$"{Section}:Broadcast:RedisStreams:Enabled"] = "false";
        settings[$"{Section}:Broadcast:RedisPubSub:Enabled"] = "true";
    }

    // A source the router's own start refuses before it reads a state: it reports a cluster, and its prefix has no hash tag.
    private IRedisConnector SourceTheRouterRefuses(string app)
    {
        var real = SourceConnector(app);
        var server = InterceptingProxy.Wrap<IServer>(null!, (method, _) => method.Name == "get_ServerType" ? ServerType.Cluster : null);
        var multiplexer = InterceptingProxy.Wrap(real.Database.Multiplexer, (method, _) => method.Name == nameof(IConnectionMultiplexer.GetServers) ? new[] { server } : InterceptingProxy.Proceed);
        var database = InterceptingProxy.Wrap(real.Database, (method, _) => method.Name == "get_Multiplexer" ? multiplexer : InterceptingProxy.Proceed);
        return InterceptingProxy.Wrap(real, (method, _) => method.Name == "get_Database" ? database : InterceptingProxy.Proceed);
    }

    private InstanceMoveSpec TaggedSource() => _move! with { Source = new PrefixingConnector(_src!, $"{{s{_id}}}:") };

    private async Task<string> PublishedStreamAsync(IServiceProvider provider, string eventName)
    {
        var topics = RouterServiceCollectionExtensions.InstanceHostOptionsOf(provider, _move!, provider.GetRequiredService<IRedisConnector>(), "imr").DestinationTopics;
        var events = provider.GetRequiredKeyedService<ICacheEventFactory>(RouterServiceCollectionExtensions.StackName);
        (await topics.Create(RouterTopics.Of(eventName)).PublishAsync(events.Create("items", KnownEventTypes.CacheRemoved, new CacheEventData("k")), Ct)).Should().BeTrue();
        var keys = new List<string>();
        await foreach (var key in _dst!.GetServer(_dst.GetEndPoints()[0]).KeysAsync(pattern: $"*{_id}*router:{eventName}"))
        {
            keys.Add(key.ToString());
        }

        return keys.Should().ContainSingle().Subject;
    }

    private async Task DeleteAsync(ConnectionMultiplexer? mux)
    {
        if (mux is null)
        {
            return;
        }

        await foreach (var key in mux.GetServer(mux.GetEndPoints()[0]).KeysAsync(pattern: $"*{_id}*"))
        {
            await mux.GetDatabase().KeyDeleteAsync(key);
        }

        await mux.GetDatabase().KeyDeleteAsync(NodeList);
        await mux.DisposeAsync();
    }

    private IRedisConnector SourceConnector(string app) => ConnectorOn(TwoServerFixture.Src!, app);

    private IRedisConnector ConnectorOn(string endpoint, string app)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(Connection(endpoint, app)).Build();
        var provider = new ServiceCollection().AddLogging().AddCaching(configuration, builder => builder.AddRedisConnection()).BuildServiceProvider();
        _providers.Add(provider);
        return provider.GetRequiredService<IRedisConnector>();
    }

    private ServiceProvider Router(
        IRedisConnector? source = null,
        Action<RedisCacheOptions>? redis = null,
        Action<Dictionary<string, string?>>? configure = null,
        Action<ICachingBuilder>? caching = null,
        string? applicationEndpoint = null,
        IRedisConnector? destination = null)
    {
        var app = "imr" + _id;
        var settings = Connection(applicationEndpoint ?? TwoServerFixture.Dst!, app);
        settings[$"{Section}:KeyNamespace"] = "imrr" + _id;
        settings[$"{Section}:SourceUri"] = "urn:imr-" + _id;
        settings[$"{Section}:DefaultTopic"] = KnownTopicNames.RedisStreams;
        settings[$"{Section}:Broadcast:RedisStreams:Enabled"] = "true";
        settings[$"{Section}:Broadcast:RedisPubSub:Enabled"] = "false";
        configure?.Invoke(settings);
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(settings).Build();
        var move = new InstanceMoveOptions { Source = source ?? SourceConnector(app), StageSource = new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)), Groups = [Group], ClockRegressionBound = Bound, Destination = destination };
        _move = move.ToSpec();
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var services = new ServiceCollection().AddLogging().AddSingleton<TimeProvider>(clock);
        services.AddCaching(configuration, builder =>
        {
            builder.AddRedisConnection().AddRedis(options =>
            {
                options.RedisKeyStrategyFactory = PassThroughKeyStrategyFactory.Instance;
                redis?.Invoke(options);
            }).AddBroadcast();
            caching?.Invoke(builder);
        });
        services.AddSingleton<IEventFormatterProxy<ICacheEvent>, CacheEventFormatter>().AddSingleton<ICacheEventFactory, CacheEventFactory>();
        services.AddCachingRouter(
            configuration,
            router => router
                .UseLibraryWhen(_ => true)
                .UseNodeIdentity("imr" + _id)
                .Add(new RouterCacheRegistration<Item> { Name = "items", Group = Group, Source = new FakeBackend([], clock), RedisKey = key => key })
                .UseInstanceMove(move, moves => moves.UseLibraryKeyPrefix("lib:").AddGroup(Group).AddCache(new KeyMoveCacheRegistration
                {
                    Name = "items",
                    Group = Group,
                    InPlacePattern = "items:*",
                    ParseInPlaceKey = key => key,
                    StandardKeyFormat = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib:n", "items"),
                })),
            Section);
        var provider = services.BuildServiceProvider();
        _providers.Add(provider);
        return provider;
    }

    // The levels of the entries written, in order.
    private sealed class LevelLogger : ILogger
    {
        public List<LogLevel> Levels { get; } = [];

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) => Levels.Add(logLevel);
    }
}
