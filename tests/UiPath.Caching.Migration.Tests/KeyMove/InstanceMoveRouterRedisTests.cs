using System.Net;
using System.Runtime.CompilerServices;
using AwesomeAssertions.Execution;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using StackExchange.Redis.Profiling;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;
using UiPath.Caching.Negotiation;
using UiPath.Caching.Policies;
using UiPath.Caching.Telemetry;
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
    private ConnectionMultiplexer? _restricted;
    private InstanceMoveSpec? _move;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    // The key namespace of a maintainer a test builds alone, apart from any router.
    private string Ns => "mt" + _id;

    private string RestrictedUser => "norole" + _id;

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

        if (_restricted is not null)
        {
            await _restricted.DisposeAsync();
            await _src!.GetServers()[0].ExecuteAsync("ACL", "DELUSER", RestrictedUser);
            await _dst!.GetServers()[0].ExecuteAsync("ACL", "DELUSER", RestrictedUser);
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
    public async Task An_acknowledgement_holds_the_topic_stream_of_the_group_and_no_version_stream_until_its_move_is_closed()
    {
        var provider = Router();
        var router = (Router)provider.GetRequiredService<IRouter>();
        var own = await PublishedStreamAsync(provider, "items");
        var version = await PublishedStreamAsync(provider, "items@v7");
        var other = await PublishedStreamAsync(provider, "itemsx");

        router.KeyMove!.Setup.BeforeAck!(Group, InstanceStates.Acted(KeyMoveStates.Preparing, 3));
        var held = new[] { own, version, other }.Select(router.InstanceStreams!.Hold.HoldsStream).ToArray();
        router.KeyMove.Setup.BeforeAck(Group, InstanceStates.Acted(KeyMoveStates.Done, 9) with { Reads = long.MaxValue });

        held.Should().Equal(true, false, false);
        router.InstanceStreams.Hold.HoldsStream(own).Should().BeFalse();
        router.InstanceStreams.Hold.HoldsStream(version).Should().BeFalse();
    }

    [Fact]
    public async Task A_router_start_keeps_the_streams_held_until_the_node_has_read_the_state_of_its_own_attempt()
    {
        var provider = Router();
        var router = (Router)provider.GetRequiredService<IRouter>();
        var streams = router.InstanceStreams!;
        var own = await PublishedStreamAsync(provider, "items");
        var cached = router.KeyMove!.Monitor.StateReads(Group);
        var reads = cached;
        streams.ReadsOf!(Group).Should().BeGreaterThanOrEqualTo(cached, "the hold reads the node's own count of definitive reads");

        // A retried start: the hold is armed again while the monitor keeps the state an earlier attempt read.
        streams.ReadsOf = _ => reads;
        streams.Rearm();
        var done = InstanceStates.Acted(KeyMoveStates.Done, 9);
        var acknowledged = router.KeyMove.Setup.BeforeAck!(Group, done with { Reads = cached });
        router.KeyMove.Setup.NoMoveRecords!(Group, cached);

        acknowledged.Should().BeFalse("no read has been made since the start, so a cached state does not release");
        streams.Hold.HoldsStream(own).Should().BeTrue();

        reads++;

        router.KeyMove.Setup.BeforeAck(Group, done with { Reads = cached }).Should().BeFalse("the count has moved on, but the rules were evaluated before it");
        router.KeyMove.Setup.BeforeAck(Group, done with { Reads = reads }).Should().BeTrue();
        streams.Hold.HoldsStream(own).Should().BeFalse("a read of the new attempt lets them go");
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
        var inventory = new InstanceInventory(0, 0, [], []) { Streams = 1 };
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
            host.NodeParts.ReadingTaken.Should().NotBeNull("the leader's probes feed the writer's wait");
            host.NodeParts.ReadingTaken!.Target.Should().BeSameAs(host.Writer.ReplicaWait);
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
    public async Task A_probe_connection_that_never_opens_fails_the_host_open_and_the_next_open_finds_the_scripts()
    {
        var faults = new ConnectFaults();
        var provider = Router();
        var router = (Router)provider.GetRequiredService<IRouter>();
        var move = _move! with { Source = ConnectorOn(TwoServerFixture.Src!, "imr" + _id, services: services => services.AddSingleton<IRedisConnectionConfigurator>(faults)) };
        var options = RouterServiceCollectionExtensions.InstanceHostOptionsOf(provider, move, provider.GetRequiredService<IRedisConnector>(), "imr" + _id) with { Gates = router.InstanceGates! };
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        await move.Source.ConnectAsync(Ct);
        faults.Made = 0;
        await using (var healthy = await InstanceMoveHost.OpenAsync(options, router.KeyMove!, router.InstanceListening!, clock, Ct))
        {
            healthy.NodeParts.Source.Scripts.Should().BeTrue();
        }

        // The host configures the read and the effect connections after the probe's.
        faults.Failing = faults.Made - 2;
        faults.Made = 0;
        var opening = InstanceMoveHost.OpenAsync(options, router.KeyMove!, router.InstanceListening!, clock, Ct);
        while (!opening.IsCompleted)
        {
            await Task.WhenAny(opening, clock.WhenTimerScheduledAsync());
            clock.TryAdvanceToNextTimer();
        }

        await FluentActions.Awaiting(() => opening).Should().ThrowAsync<RedisConnectionException>();
        faults.Refused.Should().BeGreaterThanOrEqualTo(3, "the probe opens its connection three times");

        faults.Failing = 0;
        await using var host = await InstanceMoveHost.OpenAsync(options, router.KeyMove!, router.InstanceListening!, clock, Ct);
        host.NodeParts.Source.Scripts.Should().BeTrue();
    }

    [Fact]
    public async Task Only_the_start_of_the_host_asks_a_server_that_lists_no_replica_to_wait()
    {
        Assert.SkipUnless(TwoServerFixture.Replicas == "0", "A server that lists a replica is asked by every probe.");
        var provider = Router();
        var router = (Router)provider.GetRequiredService<IRouter>();
        var options = RouterServiceCollectionExtensions.InstanceHostOptionsOf(provider, TaggedSource(), provider.GetRequiredService<IRedisConnector>(), "imr" + _id) with { Gates = router.InstanceGates! };
        var before = await WaitsAsync(_dst!);
        var host = await InstanceMoveHost.OpenAsync(options, router.KeyMove!, router.InstanceListening!, new ManualTimeProvider(DateTimeOffset.UnixEpoch), Ct);
        try
        {
            var started = await WaitsAsync(_dst!);
            started.Should().BeGreaterThan(before);

            await host.NodeParts.Gates!.Reprobe(Ct);

            (await WaitsAsync(_dst!)).Should().Be(started);
        }
        finally
        {
            await host.DisposeAsync();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_start_of_the_host_sends_no_wait_on_the_application_connections_to_a_server_that_shows_no_replica(bool roleRefused)
    {
        Assert.SkipUnless(TwoServerFixture.Replicas == "0", "A server that lists a replica is asked on the application's connection.");
        var user = RestrictedUser;
        var (source, destinationEndpoint) = (_src!, TwoServerFixture.Dst!);
        if (roleRefused)
        {
            await _src!.GetServers()[0].ExecuteAsync("ACL", "SETUSER", user, "on", ">norolepw", "~*", "&*", "+@all", "-role");
            await _dst!.GetServers()[0].ExecuteAsync("ACL", "SETUSER", user, "on", ">norolepw", "~*", "&*", "+@all", "-role");
            source = _restricted = await ConnectionMultiplexer.ConnectAsync($"{TwoServerFixture.Src},user={user},password=norolepw");
            destinationEndpoint += $",user={user},password=norolepw";
        }

        var provider = Router(applicationEndpoint: destinationEndpoint);
        var router = (Router)provider.GetRequiredService<IRouter>();
        var destination = provider.GetRequiredService<IRedisConnector>();
        var move = _move! with { Source = new PrefixingConnector(source, $"{{s{_id}}}:") };
        var options = RouterServiceCollectionExtensions.InstanceHostOptionsOf(provider, move, destination, "imr" + _id);
        var application = new ProfilingSession();
        source.RegisterProfiler(() => application);
        destination.Database.Multiplexer.RegisterProfiler(() => application);
        var (srcBefore, dstBefore) = (await WaitsAsync(_src!), await WaitsAsync(_dst!));
        var keysBefore = await ProbeKeysAsync();

        await using var host = await InstanceMoveHost.OpenAsync(options, router.KeyMove!, router.InstanceListening!, new ManualTimeProvider(DateTimeOffset.UnixEpoch), Ct);

        var sent = application.FinishProfiling().Select(command => command.Command).ToArray();
        using var scope = new AssertionScope();
        sent.Should().Contain("HSETNX", "the profiler sees what the probe sends on the application's connections").And.NotContain("WAIT");
        (await WaitsAsync(_src!) - srcBefore).Should().Be(1);
        (await WaitsAsync(_dst!) - dstBefore).Should().Be(1);
        (await ProbeKeysAsync()).Except(keysBefore).Should().BeEmpty();

        async Task<string[]> ProbeKeysAsync()
        {
            var src = (string[])(await _src!.GetDatabase().ExecuteAsync("KEYS", "*probe:*"))!;
            var dst = (string[])(await _dst!.GetDatabase().ExecuteAsync("KEYS", "*probe:*"))!;
            return [.. src, .. dst];
        }
    }

    [Fact]
    public async Task The_start_of_the_host_takes_WAIT_from_a_primary_that_has_a_replica_and_hides_it()
    {
        Assert.SkipUnless(TwoServerFixture.Replicas != "0", "Only a server with a replica has one to hide.");
        var user = RestrictedUser;
        await _src!.GetServers()[0].ExecuteAsync("ACL", "SETUSER", user, "on", ">norolepw", "~*", "&*", "+@all", "-role");
        await _dst!.GetServers()[0].ExecuteAsync("ACL", "SETUSER", user, "on", ">norolepw", "~*", "&*", "+@all", "-role");
        _restricted = await ConnectionMultiplexer.ConnectAsync($"{TwoServerFixture.Src},user={user},password=norolepw");
        var provider = Router(applicationEndpoint: $"{TwoServerFixture.Dst},user={user},password=norolepw");
        var router = (Router)provider.GetRequiredService<IRouter>();
        var move = _move! with { Source = new PrefixingConnector(_restricted, $"{{s{_id}}}:") };
        var options = RouterServiceCollectionExtensions.InstanceHostOptionsOf(provider, move, provider.GetRequiredService<IRedisConnector>(), "imr" + _id);

        await using var host = await InstanceMoveHost.OpenAsync(options, router.KeyMove!, router.InstanceListening!, new ManualTimeProvider(DateTimeOffset.UnixEpoch), Ct);

        foreach (var side in new[] { host.NodeParts.Source, host.NodeParts.Destination })
        {
            side.Masters.Should().OnlyContain(master => master.Replicas == null, "the user may not list them");
            side.Wait.Should().BeTrue("the start asked the server to WAIT and its replica answered");
        }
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

    [Theory]
    [InlineData("tenant[1]:")]
    [InlineData("t*:")]
    [InlineData("t?:")]
    [InlineData("t\\:")]
    public async Task A_destination_key_prefix_with_a_scan_glob_character_is_refused_before_any_maintainer_scans_with_it(string glob)
    {
        var destination = new PrefixingConnector(_dst!, glob);

        var act = () => MoveViews.VerifiedPrefixAsync(destination, string.Empty, "destination", NullLogger.Instance, Ct);

        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("*could not be verified*");
    }

    [Fact]
    public async Task A_shared_destination_server_is_read_only_under_its_key_prefix_and_an_allowed_key_names_what_under_it_may_stay()
    {
        var tag = $"{{d{_id}}}:";
        var destination = new PrefixingConnector(_dst!, tag);
        var provider = Router(new PrefixingConnector(_src!, $"{{s{_id}}}:"), applicationEndpoint: TwoServerFixture.Src, destination: destination);
        var router = (Router)provider.GetRequiredService<IRouter>();
        await RouterTestBase.WaitForLibraryAsync(router, Ct);
        var node = router.KeyMove!.InstanceParts!;
        var database = _dst!.GetDatabase();
        RedisKey[] keys = [$"other{_id}:a", $"{{other{_id}}}:b", tag + "stray", tag + "router:inventory"];
        try
        {
            foreach (var key in keys)
            {
                await database.StringSetAsync(key, "1");
            }

            var gates = node.Gates!;
            var raw = node.Views.Raw(RecordSide.Dst);
            var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);

            InstanceInventoryReader ReaderOf(IReadOnlyList<string>? allowed) => new(
                new MasterScanner(raw.Multiplexer.GetServers, node.DestinationTopology, raw.Database, string.Empty, clock, TimeSpan.FromSeconds(1)),
                gates.Destination,
                raw,
                gates.Registration,
                clock,
                allowedKeys: allowed);

            var strict = await ReaderOf(null).ReadAsync(InstanceForeignSourceKeyListing.DefaultForeignSourceKeyListingMaxBytes, Ct);
            var allowedRouter = await ReaderOf(["router:inventory"]).ReadAsync(InstanceForeignSourceKeyListing.DefaultForeignSourceKeyListingMaxBytes, Ct);

            gates.Registration.AllowedKeyRefusal(gates.Destination, "router:inventory").Should().BeNull("the production registration refuses no key a cache could not own");
            strict.ForeignSourceKeys.Should().BeEquivalentTo([Convert.ToHexString(System.Text.Encoding.UTF8.GetBytes(tag + "stray")), Convert.ToHexString(System.Text.Encoding.UTF8.GetBytes(tag + "router:inventory"))]);
            allowedRouter.ForeignSourceKeys.Should().Equal(Convert.ToHexString(System.Text.Encoding.UTF8.GetBytes(tag + "stray")));
        }
        finally
        {
            await database.KeyDeleteAsync(keys);
        }
    }

    [Fact]
    public async Task A_named_destination_applies_its_own_key_prefix_and_reads_the_primary_whatever_the_application_options_say()
    {
        var app = "imr" + _id;
        var tag = $"{{d{_id}}}:";
        var destination = new PrefixingConnector(_dst!, tag);
        var provider = Router(
            new PrefixingConnector(_src!, $"{{s{_id}}}:"),
            options =>
            {
                options.KeyPrefix = $"{{s{_id}}}:";
                options.ReadFrom = RedisReadFrom.Replica;
            },
            applicationEndpoint: TwoServerFixture.Src,
            destination: destination);
        try
        {
            var router = (Router)provider.GetRequiredService<IRouter>();
            var options = RouterServiceCollectionExtensions.InstanceHostOptionsOf(provider, _move!, destination, app);
            var host = await InstanceMoveHost.OpenAsync(options, router.KeyMove!, router.InstanceListening!, new ManualTimeProvider(DateTimeOffset.UnixEpoch), Ct);
            try
            {
                options.DestinationReadFrom.Should().Be(RedisReadFrom.Master);
                host.NodeParts.Placement.Names(RecordSide.Dst).ConnectorPrefix.Should().Be(tag);
            }
            finally
            {
                await host.DisposeAsync();
            }
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Fact]
    public async Task A_named_destination_runs_a_stream_maintainer_for_the_stack_that_takes_the_hold_unless_the_application_turns_it_off()
    {
        var destination = ConnectorOn(TwoServerFixture.Dst!, "imr" + _id);
        var provider = Router(SourceConnector("imr" + _id), applicationEndpoint: TwoServerFixture.Src, destination: destination);
        var off = Router(SourceConnector("imr" + _id), configure: settings => settings["Caching:Broadcast:RedisStreams:MaintainerEnabled"] = "false", applicationEndpoint: TwoServerFixture.Src, destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id));
        var routerOff = Router(SourceConnector("imr" + _id), configure: settings => settings[Section + ":Broadcast:RedisStreams:MaintainerEnabled"] = "false", applicationEndpoint: TwoServerFixture.Src, destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id));
        try
        {
            var hold = ((Router)provider.GetRequiredService<IRouter>()).InstanceStreams!.Hold;

            var maintainer = provider.GetRequiredKeyedService<StackServices>(RouterServiceCollectionExtensions.StackName).HostedServices.OfType<RestartableHostedService>().Should().ContainSingle().Subject;

            // Resolving the router has started the stack's services.
            maintainer.Current.Should().BeOfType<RedisStreamHealthMaintainer>().Which.GroupHold.Should().BeSameAs(hold);

            provider.GetServices<IHostedService>().OfType<RedisStreamHealthMaintainer>().Should().ContainSingle().Which.GroupHold.Should().BeSameAs(hold, "the application's maintainer holds the move's streams for the whole move");
            _ = off.GetRequiredService<IRouter>();
            off.GetRequiredKeyedService<StackServices>(RouterServiceCollectionExtensions.StackName).HostedServices.OfType<RestartableHostedService>().Should().BeEmpty();
            _ = routerOff.GetRequiredService<IRouter>();
            routerOff.GetRequiredKeyedService<StackServices>(RouterServiceCollectionExtensions.StackName).HostedServices.OfType<RestartableHostedService>().Should().BeEmpty("the router's own switch holds when the application leaves its default");
        }
        finally
        {
            await ReleaseAsync(provider);
            await ReleaseAsync(off);
            await ReleaseAsync(routerOff);
        }
    }

    [Fact]
    public async Task A_named_destination_clears_on_a_gap_whatever_the_application_caches_layer_and_the_monitor_setting()
    {
        var destination = ConnectorOn(TwoServerFixture.Dst!, "imr" + _id);
        var plain = Router(SourceConnector("imr" + _id), applicationEndpoint: TwoServerFixture.Src, destination: destination);
        var plainMove = _move!;
        var unmonitoredDestination = ConnectorOn(TwoServerFixture.Dst!, "imr" + _id);
        var unmonitored = Router(SourceConnector("imr" + _id), configure: settings => settings[Section + ":ConnectionMonitorEnabled"] = "false", applicationEndpoint: TwoServerFixture.Src, destination: unmonitoredDestination);
        var unmonitoredMove = _move!;
        var shared = Router(caching: builder => builder.AddInMemoryRedis());
        var sharedMove = _move!;
        try
        {
            _ = plain.GetRequiredService<IRouter>();
            _ = unmonitored.GetRequiredService<IRouter>();
            _ = shared.GetRequiredService<IRouter>();

            RouterServiceCollectionExtensions.ClearsOnGap(plain).Should().BeFalse("the application's caches have no local tier");
            RouterServiceCollectionExtensions.InstanceHostOptionsOf(plain, plainMove, destination, "imr" + _id).DestinationClearsOnGap.Should().BeTrue("the router's caches clear on every sign of missed events, which a monitored connection reports");
            RouterServiceCollectionExtensions.InstanceHostOptionsOf(unmonitored, unmonitoredMove, unmonitoredDestination, "imr" + _id).DestinationClearsOnGap.Should().BeTrue("a Pub/Sub topic reports its own subscription gap from the connector, whatever the monitor setting");
            RouterServiceCollectionExtensions.InstanceHostOptionsOf(shared, sharedMove, shared.GetRequiredService<IRedisConnector>(), "imr" + _id).DestinationClearsOnGap.Should().BeTrue("without a destination the application's caches decide, as before");
        }
        finally
        {
            await ReleaseAsync(plain);
            await ReleaseAsync(unmonitored);
            await ReleaseAsync(shared);
        }
    }

    [Fact]
    public async Task The_keys_the_gates_take_for_the_maintainer_are_the_ones_its_lock_is_written_under()
    {
        var destination = ConnectorOn(TwoServerFixture.Dst!, "imr" + _id);
        var provider = Router(SourceConnector("imr" + _id), applicationEndpoint: TwoServerFixture.Src, destination: destination);
        try
        {
            _ = provider.GetRequiredService<IRouter>();
            var maintainer = provider.GetRequiredKeyedService<StackServices>(RouterServiceCollectionExtensions.StackName).HostedServices.OfType<RestartableHostedService>().Should().ContainSingle().Subject;
            var running = maintainer.Current.Should().BeOfType<RedisStreamHealthMaintainer>().Subject;

            var application = provider.GetServices<IHostedService>().OfType<RedisStreamHealthMaintainer>().Should().ContainSingle().Subject;
            application.Initialize();

            RouterServiceCollectionExtensions.StackMaintainerKeys(provider, ((Router)provider.GetRequiredService<IRouter>()).InstanceStreams!)!.LockKey.Should().Be(running.LockKey.ToString(), "the gates classify the stack's lock by the key its maintainer writes");
            RouterServiceCollectionExtensions.ApplicationMaintainerKeys(provider)!.LockKey.Should().Be(application.LockKey.ToString(), "and the application's by the key its own writes");
            application.LockKey.ToString().Should().NotBe(running.LockKey.ToString(), "each side's maintainer has its own key");
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Fact]
    public async Task The_lock_of_the_stack_maintainer_is_no_key_of_a_default_standard_format_cache_in_the_same_namespace()
    {
        var provider = Router(SourceConnector("imr" + _id), applicationEndpoint: TwoServerFixture.Src, destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id));
        try
        {
            var streams = ((Router)provider.GetRequiredService<IRouter>()).InstanceStreams!;
            var keys = RouterServiceCollectionExtensions.StackMaintainerKeys(provider, streams)!;
            var stackNamespace = provider.GetRequiredKeyedService<IOptions<CacheOptions>>(RouterServiceCollectionExtensions.StackName).Value.KeyNamespace;

            // The default string cache of the stack's own namespace owns everything under its standard prefix.
            var owned = new RedisStandardKeyFormat(RedisKeyFormat.Colon, stackNamespace, "s").Pattern(default);

            GlobPatterns.Matches(owned, keys.LockKey).Should().BeFalse($"the lock {keys.LockKey} must stay outside what a cache owns ({owned}), or the gate counts the maintainer's own lease as data");
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Fact]
    public async Task A_named_destination_exempts_only_the_quarantine_hashes_of_the_streams_its_written_scan_pattern_matches()
    {
        var provider = Router(SourceConnector("imr" + _id), configure: settings => settings[Section + ":Broadcast:RedisStreams:MaintainerSearchPattern"] = "*items@v*", applicationEndpoint: TwoServerFixture.Src, destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id));
        var matching = Router(SourceConnector("imr" + _id), configure: settings => settings[Section + ":Broadcast:RedisStreams:MaintainerSearchPattern"] = "*router:items", applicationEndpoint: TwoServerFixture.Src, destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id));
        try
        {
            var streams = ((Router)provider.GetRequiredService<IRouter>()).InstanceStreams!;
            var keys = RouterServiceCollectionExtensions.StackMaintainerKeys(provider, streams)!;
            var matchingStreams = ((Router)matching.GetRequiredService<IRouter>()).InstanceStreams!;
            var matchingKeys = RouterServiceCollectionExtensions.StackMaintainerKeys(matching, matchingStreams)!;

            matchingKeys.IsQuarantineKey(matchingKeys.QuarantineKeyOf(matchingStreams.Prefix + "router:items")).Should().BeTrue();
            keys.IsQuarantineKey(keys.QuarantineKeyOf(streams.Prefix + "router:items")).Should().BeFalse("the pattern never scans that stream, so the hash is another application's");
        }
        finally
        {
            await ReleaseAsync(provider);
            await ReleaseAsync(matching);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_side_whose_maintainer_is_turned_off_exempts_no_keys(bool application)
    {
        var key = application ? "Caching:Broadcast:RedisStreams:MaintainerEnabled" : Section + ":Broadcast:RedisStreams:MaintainerEnabled";
        var provider = Router(SourceConnector("imr" + _id), configure: settings => settings[key] = "false", applicationEndpoint: TwoServerFixture.Src, destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id));
        try
        {
            var streams = ((Router)provider.GetRequiredService<IRouter>()).InstanceStreams!;

            RouterServiceCollectionExtensions.StackMaintainerKeys(provider, streams).Should().BeNull("no maintainer of the stack runs, so no lock or hash is its own");
            (RouterServiceCollectionExtensions.ApplicationMaintainerKeys(provider) is null).Should().Be(application);
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Fact]
    public async Task An_application_maintainer_enabled_only_after_its_registration_exempts_no_keys()
    {
        var provider = Router(
            SourceConnector("imr" + _id),
            configure: settings => settings["Caching:Broadcast:RedisStreams:MaintainerEnabled"] = "false",
            applicationEndpoint: TwoServerFixture.Src,
            destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id),
            caching: builder => builder.Services.PostConfigure<RedisStreamsTopicOptions>(options => options.MaintainerEnabled = true));
        try
        {
            RouterServiceCollectionExtensions.ApplicationMaintainerKeys(provider).Should().BeNull("no maintainer was registered, whatever the final options say");
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Fact]
    public async Task An_application_maintainer_disabled_only_after_its_registration_still_exempts_its_keys()
    {
        var provider = Router(
            SourceConnector("imr" + _id),
            applicationEndpoint: TwoServerFixture.Src,
            destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id),
            caching: builder => builder.Services.PostConfigure<RedisStreamsTopicOptions>(options => options.MaintainerEnabled = false));
        try
        {
            RouterServiceCollectionExtensions.ApplicationMaintainerKeys(provider).Should().NotBeNull("the hosted maintainer is registered and runs, whatever the final options say");
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Fact]
    public async Task Stacks_of_two_namespaces_on_one_destination_connector_take_different_maintainer_locks()
    {
        var destination = ConnectorOn(TwoServerFixture.Dst!, "imr" + _id);
        var first = Router(SourceConnector("imr" + _id), applicationEndpoint: TwoServerFixture.Src, destination: destination);
        var second = Router(SourceConnector("imr" + _id), configure: settings => settings[Section + ":KeyNamespace"] = "other" + _id, applicationEndpoint: TwoServerFixture.Src, destination: destination);
        try
        {
            _ = first.GetRequiredService<IRouter>();
            _ = second.GetRequiredService<IRouter>();

            static RedisStreamHealthMaintainer Running(ServiceProvider provider) => provider.GetRequiredKeyedService<StackServices>(RouterServiceCollectionExtensions.StackName).HostedServices.OfType<RestartableHostedService>().Single().Current.Should().BeOfType<RedisStreamHealthMaintainer>().Subject;

            Running(first).LockKey.ToString().Should().NotBe(Running(second).LockKey.ToString());
        }
        finally
        {
            await ReleaseAsync(first);
            await ReleaseAsync(second);
        }
    }

    [Fact]
    public async Task A_named_destination_maintainer_starts_again_after_a_stop_so_a_retried_library_start_keeps_it_running()
    {
        var provider = Router(SourceConnector("imr" + _id), applicationEndpoint: TwoServerFixture.Src, destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id));
        try
        {
            _ = provider.GetRequiredService<IRouter>();
            var maintainer = provider.GetRequiredKeyedService<StackServices>(RouterServiceCollectionExtensions.StackName).HostedServices.OfType<RestartableHostedService>().Should().ContainSingle().Subject;
            var first = maintainer.Current;
            first.Should().NotBeNull("resolving the router started it");
            await maintainer.StopAsync(Ct);
            await maintainer.StartAsync(Ct);
            try
            {
                maintainer.Current.Should().BeOfType<RedisStreamHealthMaintainer>().Which.Task.IsCanceled.Should().BeFalse("a stopped maintainer's worker never runs again, so the start takes a new one");
                maintainer.Current.Should().NotBeSameAs(first);
            }
            finally
            {
                await maintainer.StopAsync(Ct);
            }
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Fact]
    public async Task A_destination_that_names_the_applications_own_connector_is_no_named_destination()
    {
        var provider = Router(caching: builder => builder.AddInMemoryRedis());
        var connector = provider.GetRequiredService<IRedisConnector>();
        var other = ConnectorOn(TwoServerFixture.Dst!, "imr" + _id);
        var shared = new InstanceMoveOptions { Source = SourceConnector("imr" + _id), StageSource = new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)), Groups = [Group], ClockRegressionBound = Bound, Destination = connector }.ToSpec();
        var named = new InstanceMoveOptions { Source = SourceConnector("imr" + _id), StageSource = new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)), Groups = [Group], ClockRegressionBound = Bound, Destination = other }.ToSpec();

        RouterServiceCollectionExtensions.NamedDestination(provider, shared).Should().BeNull("the application's connector is the router's own connection");
        RouterServiceCollectionExtensions.NamedDestination(provider, named).Should().BeSameAs(other);
        RouterServiceCollectionExtensions.InstanceHostOptionsOf(provider, shared, connector, "imr" + _id).DestinationClearsOnGap.Should().BeTrue("the application's caches decide, as with no destination");
        await ReleaseAsync(provider);
    }

    [Fact]
    public async Task The_quarantine_hashes_of_the_stack_maintainer_live_in_the_libraries_meta_keyspace_beside_its_lock()
    {
        var provider = Router(SourceConnector("imr" + _id), applicationEndpoint: TwoServerFixture.Src, destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id));
        try
        {
            var streams = ((Router)provider.GetRequiredService<IRouter>()).InstanceStreams!;
            var stackNamespace = provider.GetRequiredKeyedService<IOptions<CacheOptions>>(RouterServiceCollectionExtensions.StackName).Value.KeyNamespace;
            var keys = RouterServiceCollectionExtensions.StackMaintainerKeys(provider, streams)!;

            keys.QuarantineKeyOf(streams.Prefix + "router:items").Should().StartWith(stackNamespace + ":caching:meta:");
            keys.LockKey.Should().StartWith(stackNamespace + ":caching:meta:");
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Fact]
    public async Task A_cache_key_map_that_claims_a_key_the_stack_maintainer_writes_stops_the_library_from_starting()
    {
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "imrr" + _id, "caching");
        var provider = Router(SourceConnector("imr" + _id), applicationEndpoint: TwoServerFixture.Src, destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id), standardFormat: format, libraryPrefix: "imrr" + _id + ":");
        try
        {
            var router = (Router)provider.GetRequiredService<IRouter>();

            var wait = () => RouterTestBase.WaitForLibraryAsync(router, Ct);

            await wait.Should().ThrowAsync<InvalidOperationException>().WithMessage("*claims the key*");
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Fact]
    public async Task A_maintenance_pass_of_the_stack_leaves_a_stream_of_another_application_under_a_nested_namespace_untouched()
    {
        var destination = ConnectorOn(TwoServerFixture.Dst!, Ns);
        var own = StreamPrefixOf(Ns) + "router:items";
        var foreign = StreamPrefixOf(Ns) + "bar:st:topic";
        var database = destination.Database;
        foreach (var key in new[] { own, foreign })
        {
            await database.StreamAddAsync(key, "f", "v", messageId: "1-1");
            await database.StreamDeleteAsync(key, ["1-1"]);
        }

        var seen = new RecordingHold();
        var pass = OwnPass(destination, DateTimeOffset.UnixEpoch.AddDays(400), seen);
        await pass.CheckStreamsAsync(Ct);

        seen.Streams.Should().Contain(own, "the pass reached the stack's own empty stream");
        seen.Streams.Should().NotContain(foreign, "a stream the stack does not own is skipped, never looked at");
        (await database.KeyExistsAsync(foreign)).Should().BeTrue();
    }

    [Fact]
    public void The_stack_owns_the_streams_of_its_routed_topics_and_their_versions_and_no_other()
    {
        var options = new CacheOptions { KeyNamespace = "ns" };
        var owns = RouterServiceCollectionExtensions.OwnStreams(["items"], [("items", "v2")], options);
        var prefix = new PrefixStrategy(RedisKeyspaces.Streams, options).GetRedisKey(string.Empty).ToString();

        owns(prefix + "router:items").Should().BeTrue();
        owns(prefix + "router:items@v2").Should().BeTrue();
        owns(prefix + "router:items@v2:st:topic").Should().BeFalse("the rest of a version topic is one valid version value, so this belongs to the nested namespace router:items@v2");
        owns(prefix + "router:other").Should().BeFalse();
        owns(prefix + "bar:st:topic").Should().BeFalse("a nested namespace is another application's");
        owns(prefix + "RedisStreams").Should().BeFalse();
    }

    [Theory]
    [InlineData('.')]
    [InlineData('-')]
    public void The_stack_owns_exactly_the_version_topics_it_registers_whatever_the_separator_and_the_version_grammar(char separator)
    {
        var options = new CacheOptions { KeyNamespace = "ns", Separator = separator };
        var owns = RouterServiceCollectionExtensions.OwnStreams(["items", "plain"], [("items", "v-2"), ("items", "v1")], options);
        var prefix = new PrefixStrategy(RedisKeyspaces.Streams, options).GetRedisKey(string.Empty).ToString();

        owns(prefix + "router:items@v-2").Should().BeTrue("a version the grammar allows, with a dash in it, is the stack's own even when the separator is a dash");
        owns(prefix + "router:items@v1").Should().BeTrue("the previous version is registered too");
        owns(prefix + "router:items@v2" + separator + "st" + separator + "orders").Should().BeFalse("the nested namespace ns" + separator + "st" + separator + "router:items@v2 is another application's");
        owns(prefix + "router:items@v3").Should().BeFalse("a version the stack does not register is not its to trim");
        owns(prefix + "router:plain").Should().BeTrue();
        owns(prefix + "router:plain@v-2").Should().BeFalse("a cache with no version has no version topics");
    }
    [Fact]
    public void A_hash_or_set_cache_has_no_topic_so_the_stack_owns_no_stream_for_it()
    {
        var builder = new RouterBuilder()
            .Add(new RouterCacheRegistration<Item> { Name = "items", Group = Group, Source = new FakeBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch)), RedisKey = key => key })
            .AddHash(new RouterHashCacheRegistration<Item> { Name = "rows", Group = Group, WithoutSource = true, RedisKey = key => key })
            .AddSet(new RouterSetCacheRegistration { Name = "queue", Group = Group, Cache = Substitute.For<ISetCache>(), RedisKey = key => key });
        var options = new CacheOptions { KeyNamespace = "ns" };
        var prefix = new PrefixStrategy(RedisKeyspaces.Streams, options).GetRedisKey(string.Empty).ToString();

        var owns = RouterServiceCollectionExtensions.OwnStreams(RouterServiceCollectionExtensions.StreamCacheNames(builder), RouterServiceCollectionExtensions.StreamCacheVersions(builder), options);

        owns(prefix + "router:items").Should().BeTrue();
        owns(prefix + "router:rows").Should().BeFalse("a hash cache never uses a stream, so one of that name is another writer's");
        owns(prefix + "router:queue").Should().BeFalse("a set cache never uses a stream either");
    }

    [Fact]
    public async Task The_stack_hands_its_destination_maintainer_the_predicates_and_the_hold_of_the_move()
    {
        var provider = Router(SourceConnector("imr" + _id), applicationEndpoint: TwoServerFixture.Src, destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id));
        try
        {
            var router = (Router)provider.GetRequiredService<IRouter>();
            await RouterTestBase.WaitForLibraryAsync(router, Ct);
            var streams = router.InstanceStreams!;
            var maintainer = (RedisStreamHealthMaintainer)provider.GetRequiredKeyedService<StackServices>(RouterServiceCollectionExtensions.StackName).HostedServices.OfType<RestartableHostedService>().Single().Current!;
            streams.Claims = key => key == "claimed";

            maintainer.ScopeLockToNamespace.Should().BeTrue();
            maintainer.GroupHold.Should().BeSameAs(streams.Hold);
            maintainer.OwnsStream!(streams.Prefix + "router:items").Should().BeTrue();
            maintainer.OwnsStream(streams.Prefix + "bar:st:topic").Should().BeFalse();
            maintainer.MayWriteKey!("claimed").Should().BeFalse("the maintainer asks the move's claims at each write");
            maintainer.MayWriteKey("free").Should().BeTrue();
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_application_maintainer_holds_the_streams_of_a_move_whatever_server_its_connection_reaches(bool onAnotherServer)
    {
        var other = Environment.GetEnvironmentVariable("REDIS_CONNECTION_STRING");
        Assert.SkipWhen(onAnotherServer && (string.IsNullOrWhiteSpace(other) || other == TwoServerFixture.Src || other == TwoServerFixture.Dst), "Needs a third server in REDIS_CONNECTION_STRING.");
        var provider = Router(SourceConnector("imr" + _id), applicationEndpoint: onAnotherServer ? other : TwoServerFixture.Src, destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id));
        try
        {
            var router = (Router)provider.GetRequiredService<IRouter>();
            await RouterTestBase.WaitForLibraryAsync(router, Ct);
            await provider.GetRequiredService<IRedisConnector>().ConnectAsync(Ct);
            var hold = provider.GetRequiredService<IOptions<RedisStreamsTopicOptions>>().Value.GroupHold;

            hold.Should().BeSameAs(router.InstanceStreams!.Hold, "no proof about servers opens the hold: the application's maintainer leaves the move's streams alone for the whole move, even on a server the move never touches");
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Fact]
    public async Task A_stream_maintainer_of_the_application_beside_the_stacks_refuses_the_creation_without_the_assertion_and_is_not_probed()
    {
        var destination = ConnectorOn(TwoServerFixture.Dst!, "imr" + _id);
        var provider = Router(SourceConnector("imr" + _id), applicationEndpoint: TwoServerFixture.Src, destination: destination, isolated: false);
        try
        {
            var create = () => provider.GetRequiredService<IRouter>();

            create.Should().Throw<InvalidOperationException>().WithMessage("*DestinationIsolated*");
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Fact]
    public void A_destination_isolation_setting_that_is_not_a_boolean_breaks_no_router_that_has_no_named_destination()
    {
        var provider = Router(SourceConnector("imr" + _id), configure: settings => settings[Section + ":InstanceMove:DestinationIsolated"] = "perhaps", applicationEndpoint: TwoServerFixture.Src);

        var create = () => provider.GetRequiredService<IRouter>();

        create.Should().NotThrow();
        provider.GetRequiredService<IRouter>().Should().BeOfType<Router>();
    }
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_destination_scan_pattern_is_given_to_the_move_only_when_the_stack_runs_a_maintainer(bool streams)
    {
        var app = "imr" + _id;
        var destination = ConnectorOn(TwoServerFixture.Dst!, app);
        var provider = Router(SourceConnector(app), configure: settings => settings[Section + ":Broadcast:RedisStreams:MaintainerSearchPattern"] = "*elsewhere*", applicationEndpoint: TwoServerFixture.Src, destination: destination, more: builder =>
        {
            builder.StreamsSelected = _ => streams;
            return builder;
        });
        try
        {
            var options = RouterServiceCollectionExtensions.InstanceHostOptionsOf(provider, _move!, destination, app);

            options.DestinationStreamPattern.Should().Be(streams ? "*elsewhere*" : null, "a Pub/Sub stack runs no maintainer, so its pattern is unused");
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }
    [Fact]
    public async Task The_application_maintainers_pattern_is_given_to_the_move_when_the_destination_is_the_application_connector()
    {
        var app = "imr" + _id;
        var provider = Router(SourceConnector(app), configure: settings => settings["Caching:Broadcast:RedisStreams:MaintainerSearchPattern"] = "*", applicationEndpoint: TwoServerFixture.Src);
        try
        {
            var connector = provider.GetRequiredService<IRedisConnector>();

            var options = RouterServiceCollectionExtensions.InstanceHostOptionsOf(provider, _move!, connector, app);

            options.DestinationStreamPattern.Should().Be("*", "the application's maintainer serves this destination, so its pattern is the one checked");
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }
    [Fact]
    public async Task A_pubsub_router_on_a_streams_application_passes_no_pattern_so_an_out_of_namespace_application_pattern_is_accepted()
    {
        var app = "imr" + _id;
        static RouterBuilder PubSub(RouterBuilder builder)
        {
            builder.StreamsSelected = _ => false;
            return builder;
        }

        var provider = Router(SourceConnector(app), configure: settings => settings["Caching:Broadcast:RedisStreams:MaintainerSearchPattern"] = "zzz*", applicationEndpoint: TwoServerFixture.Src, more: PubSub);
        try
        {
            var router = (Router)provider.GetRequiredService<IRouter>();
            var options = RouterServiceCollectionExtensions.InstanceHostOptionsOf(provider, _move!, provider.GetRequiredService<IRedisConnector>(), app);

            options.DestinationStreamPattern.Should().BeNull();
            InstanceMoveHost.MaintainerOf(options, router.InstanceStreams!, (string.Empty, string.Empty))(Group).CheckDestination().Should().BeNull();
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Fact]
    public async Task A_retry_that_switches_from_pubsub_to_streams_without_a_named_destination_checks_the_application_pattern()
    {
        var app = "imr" + _id;
        var streams = false;
        RouterBuilder? built = null;
        RouterBuilder Switching(RouterBuilder builder)
        {
            builder.StreamsSelected = _ => streams;
            built = builder;
            return builder;
        }

        var provider = Router(SourceConnector(app), configure: settings => settings["Caching:Broadcast:RedisStreams:MaintainerSearchPattern"] = "zzz*", applicationEndpoint: TwoServerFixture.Src, more: Switching);
        try
        {
            provider.GetRequiredKeyedService<StackMaintainerFacts>(RouterServiceCollectionExtensions.StackName).BeginAttempt();
            RouterServiceCollectionExtensions.DestinationScanPattern(provider, _move!).Should().BeNull("Pub/Sub runs no maintainer on the destination");

            streams = true;
            provider.GetRequiredKeyedService<StackMaintainerFacts>(RouterServiceCollectionExtensions.StackName).BeginAttempt();

            RouterServiceCollectionExtensions.DestinationScanPattern(provider, _move!).Should().NotBeNull("the retry selects Streams, so the application's maintainer pattern is read afresh");
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }
    [Theory]
    [InlineData("   ", "imr", true)]
    [InlineData(null, "imr", true)]
    [InlineData(null, "imrr", false)]
    [InlineData("*", "imr", false)]
    public async Task The_effective_application_pattern_is_checked_as_the_maintainer_resolves_it(string? written, string stackNamespace, bool accepted)
    {
        var app = "imr" + _id;
        void Configure(Dictionary<string, string?> settings)
        {
            settings[Section + ":KeyNamespace"] = stackNamespace + _id;
            if (written is not null)
            {
                settings["Caching:Broadcast:RedisStreams:MaintainerSearchPattern"] = written;
            }
        }

        var provider = Router(SourceConnector(app), configure: Configure, applicationEndpoint: TwoServerFixture.Src);
        try
        {
            var router = (Router)provider.GetRequiredService<IRouter>();
            var options = RouterServiceCollectionExtensions.InstanceHostOptionsOf(provider, _move!, provider.GetRequiredService<IRedisConnector>(), app);

            (InstanceMoveHost.MaintainerOf(options, router.InstanceStreams!, (string.Empty, string.Empty))(Group).CheckDestination() is null).Should().Be(accepted);
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }
    [Fact]
    public void A_missing_assertion_with_a_second_maintainer_on_pubsub_throws_at_creation_and_reaches_no_server()
    {
        var destination = Substitute.For<IRedisConnector>();
        var provider = Router(SourceConnector("imr" + _id), applicationEndpoint: TwoServerFixture.Src, destination: destination, isolated: false, more: builder =>
        {
            builder.StreamsSelected = _ => false;
            return builder;
        });

        var create = () => provider.GetRequiredService<IRouter>();

        create.Should().Throw<InvalidOperationException>().WithMessage("*DestinationIsolated*");
        destination.ReceivedCalls().Where(call => call.GetMethodInfo().Name == nameof(IRedisConnector.ConnectAsync)).Should().BeEmpty("a configuration error fails the creation, before anything contacts a server");
    }

    [Fact]
    public void A_missing_assertion_with_a_cutover_throws_at_creation_before_the_destination_is_used()
    {
        var destination = Substitute.For<IRedisConnector>();
        var provider = Router(SourceConnector("imr" + _id), applicationEndpoint: TwoServerFixture.Src, destination: destination, isolated: false, more: builder => builder.UseCutoverWhen(_ => true));

        var create = () => provider.GetRequiredService<IRouter>();

        create.Should().Throw<InvalidOperationException>().WithMessage("*DestinationIsolated*");
        destination.ReceivedCalls().Where(call => call.GetMethodInfo().Name == nameof(IRedisConnector.ConnectAsync)).Should().BeEmpty("the cutover reads and publishes through the destination, which a refused configuration never reaches");
    }

    [Fact]
    public async Task The_assertion_with_distinct_endpoints_starts_the_router()
    {
        var provider = Router(SourceConnector("imr" + _id), applicationEndpoint: TwoServerFixture.Src, destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id));
        try
        {
            var router = (Router)provider.GetRequiredService<IRouter>();

            await RouterTestBase.WaitForLibraryAsync(router, Ct);

            router.Mode.Should().NotBe(RouterMode.BypassLibrary);
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Fact]
    public void The_isolation_check_resolves_no_topic_factory()
    {
        var asked = 0;
        RouterBuilder? built = null;
        var provider = Router(SourceConnector("imr" + _id), applicationEndpoint: TwoServerFixture.Src, destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id), more: builder =>
        {
            builder.StreamsSelected = _ =>
            {
                Interlocked.Increment(ref asked);
                throw new InvalidOperationException("the topic factory is down");
            };
            built = builder;
            return builder;
        });
        built!.DestinationIsolated = true;

        var check = () => RouterServiceCollectionExtensions.RequireDestinationIsolated(provider, built);

        check.Should().NotThrow();
        asked.Should().Be(0, "the requirement rests on the registrations and the configuration alone");
    }

    [Fact]
    public async Task The_assertion_comes_from_the_routers_section_as_well_as_the_move_options()
    {
        var destination = ConnectorOn(TwoServerFixture.Dst!, "imr" + _id);
        var provider = Router(SourceConnector("imr" + _id), configure: settings => settings[Section + ":InstanceMove:DestinationIsolated"] = "true", applicationEndpoint: TwoServerFixture.Src, destination: destination, isolated: false);
        try
        {
            var router = (Router)provider.GetRequiredService<IRouter>();

            await RouterTestBase.WaitForLibraryAsync(router, Ct);

            router.Mode.Should().NotBe(RouterMode.BypassLibrary, "the start passed on the assertion made in the router's section");
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_maintainer_registered_as_a_hosted_service_counts_as_the_applications_whatever_its_options_say(bool isolated)
    {
        var services = new ServiceCollection().AddHostedService<RedisStreamHealthMaintainer>();
        services.AddOptions<RedisStreamsTopicOptions>().Configure(options =>
        {
            options.Enabled = false;
            options.MaintainerEnabled = false;
        });
        services.AddSingleton(new ApplicationMaintainerEvidence(() => services));
        services.AddSingleton(Substitute.For<IRedisConnector>());
        using var root = services.BuildServiceProvider();
        var destination = Substitute.For<IRedisConnector>();

        var check = () => RouterServiceCollectionExtensions.RequireNoSecondMaintainer(root, isolated, destination);

        // Without the assertion it refuses; with it the substitute connectors list no endpoint, which gives the check nothing to find.
        if (isolated)
        {
            check.Should().NotThrow();
        }
        else
        {
            check.Should().Throw<InvalidOperationException>().WithMessage("*DestinationIsolated*");
        }
    }

    [Fact]
    public void An_application_connector_configured_with_the_destinations_endpoint_refuses_even_with_the_assertion()
    {
        var services = new ServiceCollection().AddHostedService<RedisStreamHealthMaintainer>();
        services.AddSingleton(new ApplicationMaintainerEvidence(() => services));
        var application = Substitute.For<IRedisConnector>();
        var destination = Substitute.For<IRedisConnector>();
        application.GetEndPoints(Arg.Any<bool>()).Returns([System.Net.IPEndPoint.Parse("10.0.0.1:6379")]);
        destination.GetEndPoints(Arg.Any<bool>()).Returns([System.Net.IPEndPoint.Parse("10.0.0.1:6379")]);
        services.AddSingleton(application);
        using var root = services.BuildServiceProvider();

        var check = () => RouterServiceCollectionExtensions.RequireNoSecondMaintainer(root, true, destination);

        check.Should().Throw<InvalidOperationException>().WithMessage("*DestinationIsolated*");
    }

    [Theory]
    [InlineData("instance", "ready-made instance")]
    [InlineData("typed factory", "factory that builds the maintainer")]
    [InlineData("derived", "derived from the maintainer")]
    public async Task A_maintainer_registered_other_than_the_standard_way_refuses_the_router_start_while_a_move_can_run(string kind, string reason)
    {
        var provider = Router(
            SourceConnector("imr" + _id),
            applicationEndpoint: TwoServerFixture.Src,
            destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id),
            caching: builder =>
            {
                switch (kind)
                {
                    case "instance":
                        builder.Services.AddSingleton<IHostedService>((RedisStreamHealthMaintainer)RuntimeHelpers.GetUninitializedObject(typeof(RedisStreamHealthMaintainer)));
                        break;
                    case "typed factory":
                        // Not AddHostedService: it would be dropped beside the library's own registration of the same type.
                        builder.Services.AddSingleton<IHostedService>((Func<IServiceProvider, RedisStreamHealthMaintainer>)(_ => null!));
                        break;
                    default:
                        builder.Services.AddHostedService<DerivedMaintainer>();
                        break;
                }
            });
        try
        {
            var resolve = () => provider.GetRequiredService<IRouter>();

            resolve.Should().Throw<InvalidOperationException>().WithMessage($"*{reason}*Use the standard registration*");
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Fact]
    public async Task An_unrelated_hosted_service_registered_through_an_opaque_factory_does_not_refuse_the_start()
    {
        var provider = Router(
            SourceConnector("imr" + _id),
            applicationEndpoint: TwoServerFixture.Src,
            destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id),
            caching: builder => builder.Services.AddSingleton<IHostedService>(_ => new UnrelatedService()));
        try
        {
            var router = (Router)provider.GetRequiredService<IRouter>();

            await RouterTestBase.WaitForLibraryAsync(router, Ct);

            router.Mode.Should().NotBe(RouterMode.BypassLibrary);
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Fact]
    public async Task A_start_asks_the_topic_factory_once_and_a_retry_asks_again()
    {
        var asked = 0;
        var provider = Router(
            SourceConnector("imr" + _id),
            applicationEndpoint: TwoServerFixture.Src,
            destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id),
            more: builder =>
            {
                builder.StreamsSelected = _ => Interlocked.Increment(ref asked) > 0;
                return builder;
            });
        try
        {
            var router = (Router)provider.GetRequiredService<IRouter>();
            await RouterTestBase.WaitForLibraryAsync(router, Ct);

            asked.Should().Be(1, "validation, key classification and the creation of the maintainer share one answer");
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }
    [Fact]
    public void No_maintainer_registration_leaves_nothing_to_refuse()
    {
        var services = new ServiceCollection();
        services.AddSingleton(new ApplicationMaintainerEvidence(() => services));
        using var root = services.BuildServiceProvider();

        var check = () => RouterServiceCollectionExtensions.RequireNoSecondMaintainer(root, false, Substitute.For<IRedisConnector>());

        check.Should().NotThrow();
    }
    [Fact]
    public async Task A_destination_maintainer_with_a_check_interval_no_timer_takes_refuses_the_start_before_any_hold()
    {
        var provider = Router(SourceConnector("imr" + _id), configure: settings => settings[Section + ":Broadcast:RedisStreams:MaintainerCheckInterval"] = "00:00:00", applicationEndpoint: TwoServerFixture.Src, destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id));
        try
        {
            var router = (Router)provider.GetRequiredService<IRouter>();
            var wait = () => RouterTestBase.WaitForLibraryAsync(router, Ct);

            await wait.Should().ThrowAsync<ArgumentOutOfRangeException>().WithMessage("*check interval*");

            router.InstanceStreams!.Hold.HoldsStream(router.InstanceStreams.Prefix + "router:items").Should().BeFalse("the start was refused before anything was held");
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }
    [Fact]
    public async Task The_stack_maintainer_leaves_alone_a_version_topic_whose_quarantine_key_a_cache_claims()
    {
        var destination = ConnectorOn(TwoServerFixture.Dst!, Ns);
        var claimed = StreamPrefixOf(Ns) + "router:items@v2";
        var free = StreamPrefixOf(Ns) + "router:items@v3";
        var database = destination.Database;
        foreach (var key in new[] { claimed, free })
        {
            // Empty and old, so a pass deletes it unless it holds back.
            await database.StreamAddAsync(key, "f", "v", messageId: "1-1");
            await database.StreamDeleteAsync(key, ["1-1"]);
        }

        var quarantine = OwnPass(destination, DateTimeOffset.UnixEpoch.AddDays(400), null).QuarantineKey(claimed).ToString();
        var pass = OwnPass(destination, DateTimeOffset.UnixEpoch.AddDays(400), null, key => key == quarantine);
        await pass.CheckStreamsAsync(Ct);

        (await database.KeyExistsAsync(free)).Should().BeFalse("the control stream was old and empty, so the pass deleted it");
        (await database.KeyExistsAsync(claimed)).Should().BeTrue("a cache claims its quarantine key, so the maintainer neither expires nor deletes there");
    }

    [Fact]
    public async Task A_quarantine_shaped_hash_of_a_stream_the_stack_does_not_own_is_no_key_of_its_maintainer()
    {
        var provider = Router(SourceConnector("imr" + _id), applicationEndpoint: TwoServerFixture.Src, destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id));
        try
        {
            var streams = ((Router)provider.GetRequiredService<IRouter>()).InstanceStreams!;
            var keys = RouterServiceCollectionExtensions.StackMaintainerKeys(provider, streams)!;

            keys.IsQuarantineKey(keys.QuarantineKeyOf(streams.Prefix + "router:items")).Should().BeTrue();
            keys.IsQuarantineKey(keys.QuarantineKeyOf(streams.Prefix + "bar:st:foreign")).Should().BeFalse("the maintainer skips that stream, so its hash is another application's and counts against the gate");
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }
    [Fact]
    public async Task A_routed_cache_whose_key_map_stays_outside_the_maintainer_keyspace_starts_whatever_it_maps_an_empty_key_to()
    {
        var provider = Router(SourceConnector("imr" + _id), applicationEndpoint: TwoServerFixture.Src, destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id), routedKey: key => "imrr" + _id + ":caching");
        try
        {
            var router = (Router)provider.GetRequiredService<IRouter>();

            var wait = () => RouterTestBase.WaitForLibraryAsync(router, Ct);

            await wait.Should().NotThrowAsync();
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Fact]
    public async Task A_stack_whose_maintainer_is_disabled_reserves_no_keyspace_and_a_routed_cache_writes_there()
    {
        var destination = ConnectorOn(TwoServerFixture.Dst!, "imr" + _id);
        var provider = Router(SourceConnector("imr" + _id), configure: settings => settings["Caching:Broadcast:RedisStreams:MaintainerEnabled"] = "false", applicationEndpoint: TwoServerFixture.Src, destination: destination, outsideCache: true);
        try
        {
            var router = (Router)provider.GetRequiredService<IRouter>();
            await RouterTestBase.WaitForLibraryAsync(router, Ct);
            var key = RedisStreamHealthMaintainer.ReservedKeyPrefix(provider.GetRequiredKeyedService<IOptions<CacheOptions>>(RouterServiceCollectionExtensions.StackName).Value) + "free" + _id;

            await router.Get<Item>("other").SetAsync(key, new Item("x"), TimeSpan.FromMinutes(1), Ct);

            (await KeysAsync(_dst!, "free" + _id)).Should().Be(1, "no maintainer runs on the destination, so nothing is reserved");
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Fact]
    public void A_registration_given_to_two_builders_is_guarded_by_each_alone_and_left_as_the_caller_wrote_it()
    {
        var cache = new RouterCacheRegistration<Item> { Name = "items", Group = Group, Source = new FakeBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch)), RedisKey = key => key };
        var first = new RouterBuilder().Add(cache);
        var second = new RouterBuilder().Add(cache);

        first.ReserveKeys("ns:caching:meta:");

        first.Routed["items"].InPlaceKey.Invoking(map => map("ns:caching:meta:x")).Should().Throw<InvalidOperationException>();
        second.Routed["items"].InPlaceKey("ns:caching:meta:x").Should().Be("ns:caching:meta:x", "the other builder reserved nothing");
        cache.RedisKey("ns:caching:meta:x").Should().Be("ns:caching:meta:x", "the caller's registration is not changed");
    }

    [Fact]
    public async Task The_stack_maintainer_marks_the_quarantine_hash_it_makes_and_goes_on_using_it()
    {
        var destination = ConnectorOn(TwoServerFixture.Dst!, Ns);
        var database = destination.Database;
        var stream = StreamPrefixOf(Ns) + "router:items@v9";
        await StaleGroupAsync(database, stream, "group");

        var pass = OwnPass(destination, DateTimeOffset.UnixEpoch.AddDays(400), null);
        await pass.CheckStreamsAsync(Ct);

        var quarantine = pass.QuarantineKey(stream);
        (await database.HashExistsAsync(quarantine, "g:group")).Should().BeTrue("the group was stale, so the pass quarantined it under its own field");
        (await database.HashGetAsync(quarantine, "@maintainer")).ToString().Should().Be("1");
        (await database.HashExistsAsync(quarantine, "@maintainer")).Should().BeTrue("the hash the maintainer makes carries its marker");
        (await database.KeyTimeToLiveAsync(quarantine)).Should().NotBeNull("the hash the first quarantine makes carries a lifetime from the start");

        await pass.CheckStreamsAsync(Ct);

        (await database.HashExistsAsync(quarantine, "g:group")).Should().BeTrue("a hash with the marker is the maintainer's to go on with");
    }
    [Fact]
    public async Task A_consumer_group_named_like_the_owner_marker_leaves_the_marker_alone_and_is_still_looked_after()
    {
        var destination = ConnectorOn(TwoServerFixture.Dst!, Ns);
        var database = destination.Database;
        var stream = StreamPrefixOf(Ns) + "router:items@v9";
        await StaleGroupAsync(database, stream, "@maintainer");
        await StaleGroupAsync(database, stream, "other");

        var pass = OwnPass(destination, DateTimeOffset.UnixEpoch.AddDays(400), null);
        await pass.CheckStreamsAsync(Ct);
        await pass.CheckStreamsAsync(Ct);

        var quarantine = pass.QuarantineKey(stream);
        (await database.HashGetAsync(quarantine, "@maintainer")).ToString().Should().Be("1", "the marker keeps its value");
        (await database.HashExistsAsync(quarantine, "g:@maintainer")).Should().BeTrue("the group has a field of its own");
        (await database.HashExistsAsync(quarantine, "g:other")).Should().BeTrue("the other group on the stream is still looked after");
    }

    [Fact]
    public async Task A_key_put_at_the_quarantine_key_after_the_pass_read_the_stream_is_left_as_its_writer_made_it()
    {
        var destination = ConnectorOn(TwoServerFixture.Dst!, Ns);
        var database = destination.Database;
        var empty = StreamPrefixOf(Ns) + "router:items@v2";
        await database.StreamAddAsync(empty, "f", "v", messageId: "1-1");
        await database.StreamDeleteAsync(empty, ["1-1"]);
        var quarantine = OwnPass(destination, DateTimeOffset.UnixEpoch.AddDays(400), null).QuarantineKey(empty);

        // The writer comes after everything the pass has read of the stream and before its delete.
        var hold = new RecordingHold { Holding = false, OnHoldsStream = _ => database.HashSet(quarantine, "data", "kept") };
        var pass = OwnPass(destination, DateTimeOffset.UnixEpoch.AddDays(400), hold);
        await pass.CheckStreamsAsync(Ct);

        (await database.HashGetAsync(quarantine, "data")).ToString().Should().Be("kept");
        (await database.KeyExistsAsync(empty)).Should().BeTrue("the stream stays while the key at its quarantine name is not the maintainer's");
        (await database.HashLengthAsync(quarantine)).Should().Be(1);
    }
    [Fact]
    public void The_standard_key_an_instance_move_client_writes_is_refused_in_the_reserved_keyspace()
    {
        var reserved = new StackReservedKeyspace();
        static string Standard(string key) => "ns:caching:meta:items:" + key;

        StackReservedKeyspace.Guard(null, "items", Standard)("k").Should().Be("ns:caching:meta:items:k", "a registration that no builder reserved for is not guarded");
        var guarded = StackReservedKeyspace.Guard(reserved, "items", Standard);
        guarded("k").Should().Be("ns:caching:meta:items:k", "nothing is reserved yet");

        reserved.Reserve("ns:caching:meta:");

        guarded.Invoking(map => map("k")).Should().Throw<InvalidOperationException>().WithMessage("*'items'*ns:caching:meta:*");
    }
    [Fact]
    public async Task A_timestamp_in_a_hash_put_at_the_quarantine_key_after_the_ownership_check_does_not_end_a_groups_quarantine()
    {
        var destination = ConnectorOn(TwoServerFixture.Dst!, Ns);
        var database = destination.Database;
        var stream = StreamPrefixOf(Ns) + "router:items@v9";
        await StaleGroupAsync(database, stream, "group");
        var quarantine = OwnPass(destination, DateTimeOffset.UnixEpoch.AddDays(400), null).QuarantineKey(stream);
        var elapsed = DateTimeOffset.UnixEpoch.AddDays(1).ToString("O");

        // The pass has found the key absent and so the maintainer's own; a writer puts a hash with an elapsed instant there before the pass reads the group's.
        var hold = new RecordingHold { Holding = false, OnHolds = (_, _) => database.HashSet(quarantine, "g:group", elapsed) };
        var pass = OwnPass(destination, DateTimeOffset.UnixEpoch.AddDays(400), hold);
        await pass.CheckStreamsAsync(Ct);

        (await database.StreamGroupInfoAsync(stream)).Select(group => group.Name).Should().Contain("group", "an instant that is not the maintainer's does not say the quarantine has been served");
        (await database.HashGetAsync(quarantine, "g:group")).ToString().Should().Be(elapsed, "the other writer's hash is left as it wrote it");
    }
    [Fact]
    public async Task The_stack_maintainer_leaves_a_key_of_another_at_its_quarantine_key_as_it_is_and_keeps_the_stream_for_it()
    {
        var destination = ConnectorOn(TwoServerFixture.Dst!, Ns);
        var database = destination.Database;
        var prefix = StreamPrefixOf(Ns);
        var withGroup = prefix + "router:items";
        var empty = prefix + "router:items@v2";
        var control = prefix + "router:items@v3";
        var wrongMarker = prefix + "router:items@v4";
        await database.StreamAddAsync(withGroup, "f", "v", messageId: "1-1");
        await database.StreamCreateConsumerGroupAsync(withGroup, "group", "0");
        foreach (var key in new[] { empty, control, wrongMarker })
        {
            await database.StreamAddAsync(key, "f", "v", messageId: "1-1");
            await database.StreamDeleteAsync(key, ["1-1"]);
        }

        var pass = OwnPass(destination, DateTimeOffset.UnixEpoch.AddDays(400), null);
        await database.HashSetAsync(pass.QuarantineKey(wrongMarker), "@maintainer", "x");
        var hashAt = pass.QuarantineKey(withGroup);
        var stringAt = pass.QuarantineKey(empty);
        await database.HashSetAsync(hashAt, "data", "kept");
        await database.StringSetAsync(stringAt, "kept");
        await pass.CheckStreamsAsync(Ct);

        (await database.HashGetAsync(hashAt, "data")).ToString().Should().Be("kept");
        (await database.HashLengthAsync(hashAt)).Should().Be(1, "no marker and no group instant were written into it");
        (await database.KeyTimeToLiveAsync(hashAt)).Should().BeNull("the maintainer did not expire it");
        (await database.StringGetAsync(stringAt)).ToString().Should().Be("kept");
        (await database.KeyExistsAsync(empty)).Should().BeTrue("the stream is kept while its quarantine key is another's");
        (await database.KeyExistsAsync(wrongMarker)).Should().BeTrue("a marker field with another value proves nothing");
        (await database.KeyExistsAsync(control)).Should().BeFalse("the control stream was old and empty with no key in its place, so the pass deleted it");
    }
    [Fact]
    public async Task A_routed_cache_with_an_identity_key_map_is_refused_a_write_to_a_key_of_the_maintainer_and_leaves_that_key_intact()
    {
        var destination = ConnectorOn(TwoServerFixture.Dst!, "imr" + _id);
        var provider = Router(SourceConnector("imr" + _id), applicationEndpoint: TwoServerFixture.Src, destination: destination, outsideCache: true);
        try
        {
            var router = (Router)provider.GetRequiredService<IRouter>();
            await RouterTestBase.WaitForLibraryAsync(router, Ct);
            var streams = router.InstanceStreams!;
            var keys = RouterServiceCollectionExtensions.StackMaintainerKeys(provider, streams)!;
            var quarantine = keys.QuarantineKeyOf(streams.Prefix + "router:items@v2");
            var database = destination.Database;
            await database.HashSetAsync(quarantine, "stream", "kept");
            var items = router.Get<Item>("other");

            // The library path turns a key map that throws into a write that is not sent, so the refusal shows as the key left as it was.
            await items.SetAsync(quarantine, new Item("x"), TimeSpan.FromMinutes(1), Ct);
            await items.SetAsync(keys.LockKey, new Item("x"), TimeSpan.FromMinutes(1), Ct);
            (await database.HashGetAsync(quarantine, "stream")).ToString().Should().Be("kept");
            (await database.KeyExistsAsync(keys.LockKey)).Should().BeFalse();
            await items.SetAsync("fine" + _id, new Item("y"), TimeSpan.FromMinutes(1), Ct);
            (await KeysAsync(_dst!, "fine" + _id)).Should().Be(1, "the cache does write to the destination, so the refusals above are the guard");
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }
    [Fact]
    public void A_key_map_of_a_registered_cache_throws_for_a_key_in_the_reserved_keyspace_once_the_stack_reserves_it()
    {
        var builder = new RouterBuilder();
        var cache = new RouterCacheRegistration<Item> { Name = "items", Group = Group, Source = new FakeBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch)), RedisKey = key => key };
        var hash = new RouterHashCacheRegistration<Item> { Name = "rows", Group = Group, WithoutSource = true, RedisKey = key => key };
        builder.Add(cache).AddHash(hash);

        var guardedCache = builder.Routed["items"].InPlaceKey;
        var guardedHash = builder.Routed["rows"].InPlaceKey;
        guardedCache("ns:caching:meta:x").Should().Be("ns:caching:meta:x", "nothing is reserved before the stack says so");

        builder.ReserveKeys("ns:caching:meta:");

        guardedCache("ns:caching:metadata").Should().Be("ns:caching:metadata");
        guardedCache.Invoking(map => map("ns:caching:meta:x")).Should().Throw<InvalidOperationException>().WithMessage("*'items'*ns:caching:meta:*");
        guardedHash.Invoking(map => map("ns:caching:meta:x")).Should().Throw<InvalidOperationException>().WithMessage("*'rows'*");
    }
    [Fact]
    public async Task A_stack_that_publishes_over_pubsub_runs_no_stream_maintainer_though_the_stream_provider_is_registered()
    {
        var provider = Router(
            SourceConnector("imr" + _id),
            configure: settings =>
            {
                settings[$"{Section}:DefaultTopic"] = KnownTopicNames.RedisPubSub;
                settings[$"{Section}:Broadcast:RedisPubSub:Enabled"] = "true";
            },
            applicationEndpoint: TwoServerFixture.Src,
            destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id));
        try
        {
            var facts = provider.GetRequiredKeyedService<StackMaintainerFacts>(RouterServiceCollectionExtensions.StackName);
            var maintainer = provider.GetRequiredKeyedService<StackServices>(RouterServiceCollectionExtensions.StackName).HostedServices.OfType<RestartableHostedService>().Should().ContainSingle().Subject;

            facts.IsSelected.Should().BeFalse("the stack writes no stream, so a maintainer would only trim another writer's");
            await maintainer.StartAsync(Ct);
            maintainer.Current.Should().BeOfType<NoMaintainer>();
            await maintainer.StopAsync(Ct);
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task The_application_maintainer_holds_the_move_streams_only_when_a_stack_publishes_over_streams(bool pubSubOnBothSides, bool held)
    {
        var provider = Router(
            SourceConnector("imr" + _id),
            configure: settings =>
            {
                if (pubSubOnBothSides)
                {
                    settings[$"{Section}:DefaultTopic"] = KnownTopicNames.RedisPubSub;
                    settings[$"{Section}:Broadcast:RedisPubSub:Enabled"] = "true";
                }
            },
            applicationEndpoint: TwoServerFixture.Src,
            destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id));
        try
        {
            var router = (Router)provider.GetRequiredService<IRouter>();
            await RouterTestBase.WaitForLibraryAsync(router, Ct);

            if (held)
            {
                // Whether the hold is still on depends on how soon the node's first state read finds no move record and lets the streams go, which is the node's to decide and no part of this test; the held state itself is checked on InstanceStreams alone.
                router.InstanceStreams!.KeysOf(Group).Should().NotBeEmpty();
                router.InstanceStreams.Rearms.Should().BePositive("the start armed the holds");
            }
            else
            {
                router.InstanceStreams!.KeysOf(Group).Should().BeEmpty("a stream of a cache's name is another writer's when no stack publishes over streams");
                router.InstanceStreams.Caches.Should().Equal("items");

                // The gates still see the cache as one that publishes over a topic, so its destination subscription readiness and its drain are asked for on Pub/Sub too.
                var gates = router.InstanceGates!;
                var options = RouterServiceCollectionExtensions.InstanceHostOptionsOf(provider, TaggedSource(), provider.GetRequiredService<IRedisConnector>(), "imr" + _id) with { Gates = gates };
                var host = await InstanceMoveHost.OpenAsync(options, router.KeyMove!, router.InstanceListening!, new ManualTimeProvider(DateTimeOffset.UnixEpoch), Ct);
                try
                {
                    host.NodeParts.Gates!.StreamCaches.Should().Equal("items");
                    host.NodeParts.Gates.ReceivingStreams(Group).Should().BeEmpty();
                }
                finally
                {
                    await host.DisposeAsync();
                }
            }
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Fact]
    public async Task A_mixed_transport_refuses_the_attempt_and_leaves_the_sets_closed()
    {
        var provider = Router(
            SourceConnector("imr" + _id),
            applicationEndpoint: TwoServerFixture.Src,
            destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id),
            more: builder =>
            {
                // The destination stack selects Pub/Sub while the source stack's own factory selects Redis Streams.
                builder.StreamsSelected = _ => false;
                return builder;
            });
        try
        {
            var router = (Router)provider.GetRequiredService<IRouter>();

            var wait = () => RouterTestBase.WaitForLibraryAsync(router, Ct);

            await wait.Should().ThrowAsync<InvalidOperationException>().WithMessage("*the source uses * while the destination uses *");
            router.InstanceStreams!.Rearms.Should().Be(0, "a refused attempt holds nothing");
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }
    [Fact]
    public async Task The_topic_factory_is_asked_in_the_start_attempt_and_never_while_the_router_is_built()
    {
        var asked = 0;
        var provider = Router(
            SourceConnector("imr" + _id),
            applicationEndpoint: TwoServerFixture.Src,
            destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id),
            more: builder =>
            {
                builder.StreamsSelected = _ =>
                {
                    Interlocked.Increment(ref asked);
                    return true;
                };
                return builder;
            });
        try
        {
            var facts = provider.GetRequiredKeyedService<StackMaintainerFacts>(RouterServiceCollectionExtensions.StackName);
            Volatile.Read(ref asked).Should().Be(0, "building the stack's facts asks nothing of its topic factory");
            facts.IsSelected.Should().BeTrue();
            Volatile.Read(ref asked).Should().Be(1);

            var router = (Router)provider.GetRequiredService<IRouter>();

            await RouterTestBase.WaitForLibraryAsync(router, Ct);

            Volatile.Read(ref asked).Should().BeGreaterThan(0, "the start attempt asks");
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Fact]
    public async Task A_topic_factory_that_throws_in_the_start_attempt_leaves_the_router_on_its_source()
    {
        var provider = Router(
            SourceConnector("imr" + _id),
            applicationEndpoint: TwoServerFixture.Src,
            destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id),
            more: builder =>
            {
                builder.StreamsSelected = _ => throw new InvalidOperationException("formatter factory");
                return builder;
            });
        try
        {
            var router = (Router)provider.GetRequiredService<IRouter>();

            var wait = () => RouterTestBase.WaitForLibraryAsync(router, Ct);

            await wait.Should().ThrowAsync<InvalidOperationException>().WithMessage("*formatter factory*");
            router.Mode.Should().Be(RouterMode.BypassLibrary);
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Fact]
    public void A_destination_connector_on_the_application_server_and_database_refuses_the_creation_instead_of_running_a_second_maintainer()
    {
        var provider = Router(
            SourceConnector("imr" + _id),
            applicationEndpoint: TwoServerFixture.Dst,
            destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id));

        var create = () => provider.GetRequiredService<IRouter>();

        create.Should().Throw<InvalidOperationException>().WithMessage("*both would run a stream maintainer*");
    }

    [Fact]
    public void A_set_cache_no_move_touches_on_the_destination_refuses_the_creation()
    {
        var destination = ConnectorOn(TwoServerFixture.Dst!, "imr" + _id);
        var provider = Router(
            SourceConnector("imr" + _id),
            applicationEndpoint: TwoServerFixture.Src,
            destination: destination,
            more: builder => builder.AddSet(new RouterSetCacheRegistration { Name = "queue", Group = "plain", Cache = SetOn(destination), RedisKey = key => "free:" + key }));

        var create = () => provider.GetRequiredService<IRouter>();

        create.Should().Throw<InvalidOperationException>().WithMessage("*Set cache 'queue'*");
    }

    [Fact]
    public void A_missing_assertion_for_a_set_throws_at_creation_without_asking_the_topic_factory()
    {
        var asked = 0;
        var other = ConnectorOn(TwoServerFixture.Src!, "imr" + _id);
        var provider = Router(
            SourceConnector("imr" + _id),
            applicationEndpoint: TwoServerFixture.Src,
            destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id),
            more: builder =>
            {
                builder.StreamsSelected = _ =>
                {
                    Interlocked.Increment(ref asked);
                    throw new InvalidOperationException("formatter factory");
                };
                return builder.AddSet(new RouterSetCacheRegistration { Name = "remote", Group = "plain", Cache = SetOn(other), RedisKey = key => "free:" + key });
            },
            isolated: false);

        var create = () => provider.GetRequiredService<IRouter>();

        create.Should().Throw<InvalidOperationException>().WithMessage("*Set cache 'remote'*DestinationIsolated*");
        asked.Should().Be(0);
    }

    [Fact]
    public void A_redis_set_cache_no_move_touches_refuses_the_creation_without_the_assertion_even_on_another_server()
    {
        var other = ConnectorOn(TwoServerFixture.Src!, "imr" + _id);
        var provider = Router(
            SourceConnector("imr" + _id),
            applicationEndpoint: TwoServerFixture.Src,
            destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id),
            more: builder => builder.AddSet(new RouterSetCacheRegistration { Name = "remote", Group = "plain", Cache = SetOn(other), RedisKey = key => "free:" + key }),
            isolated: false);

        var create = () => provider.GetRequiredService<IRouter>();

        create.Should().Throw<InvalidOperationException>().WithMessage("*Set cache 'remote'*DestinationIsolated*");
    }
    [Fact]
    public async Task A_set_cache_no_move_touches_on_another_server_is_open_once_the_library_has_started()
    {
        var other = ConnectorOn(TwoServerFixture.Src!, "imr" + _id);
        var serializer = Substitute.For<ISerializerProxy<byte[]>>();
        var backing = SetOn(other, serializer);
        var provider = Router(
            SourceConnector("imr" + _id),
            applicationEndpoint: TwoServerFixture.Src,
            destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id),
            more: builder => builder.AddSet(new RouterSetCacheRegistration { Name = "queue", Group = "plain", Cache = new RecordingSetCache(), RedisKey = key => "free:" + key }).AddSet(new RouterSetCacheRegistration { Name = "remote", Group = "plain", Cache = backing, RedisKey = key => "free:" + key }));
        try
        {
            var router = (Router)provider.GetRequiredService<IRouter>();
            await RouterTestBase.WaitForLibraryAsync(router, Ct);

            var remote = router.GetSet("remote");
            serializer.ClearReceivedCalls();
            await remote.AddAsync("k", "a", null, Ct);

            serializer.ReceivedCalls().Should().NotBeEmpty("the call reached the Redis-backed set behind 'remote', which serialized the item");
            ((RoutedSetCache)remote).Library.Should().BeSameAs(backing);
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }
    [Fact]
    public async Task A_start_the_destination_maintainer_checks_refuse_arms_no_hold_on_the_source_streams()
    {
        var refused = Router(SourceConnector("imr" + _id), configure: settings => settings[Section + ":KeyNamespace"] = "imrr*" + _id, applicationEndpoint: TwoServerFixture.Src, destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id));
        var allowed = Router(SourceConnector("imr" + _id), applicationEndpoint: TwoServerFixture.Src, destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id));
        try
        {
            var refusedRouter = (Router)refused.GetRequiredService<IRouter>();
            var wait = () => RouterTestBase.WaitForLibraryAsync(refusedRouter, Ct);
            await wait.Should().ThrowAsync<InvalidOperationException>().WithMessage("*reaches outside*");

            var allowedRouter = (Router)allowed.GetRequiredService<IRouter>();
            await RouterTestBase.WaitForLibraryAsync(allowedRouter, Ct);

            // A start that passes holds the streams; its first read may let them go again when no move runs, so the count of holds is the evidence.
            allowedRouter.InstanceStreams!.Rearms.Should().BeGreaterThan(0, "a start that passes holds the streams, so the check below can see one");
            refusedRouter.InstanceStreams!.Rearms.Should().Be(0, "the start was refused before anything was held");
            refusedRouter.InstanceStreams.Hold.HoldsStream(refusedRouter.InstanceStreams.Prefix + "router:items").Should().BeFalse("the start was refused before anything was held");
        }
        finally
        {
            await ReleaseAsync(refused);
            await ReleaseAsync(allowed);
        }
    }
    [Fact]
    public async Task A_named_destination_maintainer_whose_key_namespace_holds_a_glob_character_does_not_start()
    {
        var provider = Router(SourceConnector("imr" + _id), configure: settings => settings[Section + ":KeyNamespace"] = "imrr*" + _id, applicationEndpoint: TwoServerFixture.Src, destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id));
        try
        {
            _ = provider.GetRequiredService<IRouter>();
            var maintainer = provider.GetRequiredKeyedService<StackServices>(RouterServiceCollectionExtensions.StackName).HostedServices.OfType<RestartableHostedService>().Should().ContainSingle().Subject;

            var act = () => maintainer.StartAsync(Ct);

            await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("*reaches outside*");
            maintainer.Current.Should().BeNull();
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Fact]
    public async Task A_named_destination_maintainer_with_a_scan_pattern_beyond_the_routers_streams_does_not_start()
    {
        var provider = Router(SourceConnector("imr" + _id), configure: settings => settings[Section + ":Broadcast:RedisStreams:MaintainerSearchPattern"] = "*", applicationEndpoint: TwoServerFixture.Src, destination: ConnectorOn(TwoServerFixture.Dst!, "imr" + _id));
        try
        {
            _ = provider.GetRequiredService<IRouter>();
            var maintainer = provider.GetRequiredKeyedService<StackServices>(RouterServiceCollectionExtensions.StackName).HostedServices.OfType<RestartableHostedService>().Should().ContainSingle().Subject;

            var act = () => maintainer.StartAsync(Ct);

            await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("*MaintainerSearchPattern*");
            maintainer.Current.Should().BeNull();
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Fact]
    public void The_node_releases_the_streams_of_a_group_with_no_move_record_through_the_setup()
    {
        var router = (Router)Router().GetRequiredService<IRouter>();

        router.KeyMove!.Setup.NoMoveRecords.Should().NotBeNull("the stream hold of an instance move group follows the confirmed absence of its records");
    }
    [Fact]
    public async Task A_named_destination_with_a_command_timeout_beyond_the_horizon_keeps_the_router_on_the_source()
    {
        var destination = ConnectorOn(TwoServerFixture.Dst!, "imr" + _id, settings => settings["Caching:Connections:Redis:AsyncTimeout"] = "1.04:00:00");
        var provider = Router(SourceConnector("imr" + _id), applicationEndpoint: TwoServerFixture.Src, destination: destination);
        try
        {
            var router = (Router)provider.GetRequiredService<IRouter>();

            var wait = () => RouterTestBase.WaitForLibraryAsync(router, Ct);

            await wait.Should().ThrowAsync<InvalidOperationException>().WithMessage("*longer than the 24 hours*");
            router.Mode.Should().NotBe(RouterMode.Library);
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Fact]
    public async Task A_library_start_that_fails_on_the_destination_leaves_the_application_maintainer_holding_nothing()
    {
        var destination = ConnectorOn(TwoServerFixture.Dst!, "imr" + _id, settings => settings["Caching:Connections:Redis:AsyncTimeout"] = "1.04:00:00");
        var provider = Router(SourceConnector("imr" + _id), applicationEndpoint: TwoServerFixture.Src, destination: destination);
        try
        {
            var router = (Router)provider.GetRequiredService<IRouter>();
            var wait = () => RouterTestBase.WaitForLibraryAsync(router, Ct);

            await wait.Should().ThrowAsync<InvalidOperationException>().WithMessage("*longer than the 24 hours*");

            router.InstanceStreams!.KeysOf(Group).Should().NotBeEmpty().And.OnlyContain(key => !router.InstanceStreams.Hold.HoldsStream(key));
        }
        finally
        {
            await ReleaseAsync(provider);
        }
    }

    [Fact]
    public void A_live_connection_beyond_the_horizon_is_refused_and_one_within_it_is_not()
    {
        var beyond = () => LibrarySettleBound.ThrowIfLiveBeyondHorizon("host:6379,asyncTimeout=100000000");

        beyond.Should().Throw<InvalidOperationException>().WithMessage("*longer than the 24 hours*");
        LibrarySettleBound.ThrowIfLiveBeyondHorizon("host:6379,asyncTimeout=60000");
        LibrarySettleBound.ThrowIfLiveBeyondHorizon(null);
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
            settings[$"{Section}:InstanceMove:ForeignSourceKeyListingMaxBytes"] = "2";
            settings[$"{Section}:InstanceMove:DestinationPubSub"] = "true";
        });

        var gates = ((Router)provider.GetRequiredService<IRouter>()).InstanceGates!;

        gates.Settings.ForeignSourceKeyListingMaxBytes.Should().Be(2);
        gates.DestinationPubSubOptIn.Should().BeTrue();
    }

    [Fact]
    public async Task The_host_hands_its_node_the_gate_facts_of_the_router_and_the_generations_of_its_probes()
    {
        // The application maintainer's derived pattern covers the router's streams only in the same namespace.
        var provider = Router(configure: settings => settings[Section + ":KeyNamespace"] = "imr" + _id);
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
        var departed = () => streams.NodeList!(Ct);
        await departed.Should().NotThrowAsync();
        var dryRun = () => router.DryRunAsync(Group, cancellationToken: Ct);
        await dryRun.Should().ThrowAsync<InvalidOperationException>().WithMessage("*instance move*leader runs the dry run over the source*");
    }

    [Fact]
    public async Task A_node_field_with_no_readable_stamp_is_still_an_entry_of_its_node()
    {
        var router = (Router)Router(new PrefixingConnector(_src!, $"{{s{_id}}}:")).GetRequiredService<IRouter>();
        await RouterTestBase.WaitForLibraryAsync(router, Ct);
        var database = _dst!.GetDatabase();
        var (field, fresh) = ("urn:unstamped-" + _id, "urn:fresh-" + _id);
        await database.HashSetAsync("caching:nodes", field, "a later layout");

        // The list is judged only while some node is fresh; the router may not have written its own entry yet.
        var time = (RedisResult[])(await database.ExecuteAsync("TIME"))!;
        var advert = new NodeAdvertisement("test", fresh, [NodeAdvertisement.Json], new Dictionary<string, IReadOnlyList<string>>()).Encode();
        await database.HashSetAsync("caching:nodes", fresh, $"{((long)time[0] * 1000) + ((long)time[1] / 1000)}|{advert}");
        try
        {
            var list = await router.KeyMove!.InstanceParts!.Streams!.NodeList!(Ct);

            list!.Listed.Should().Contain(field);
        }
        finally
        {
            await database.HashDeleteAsync("caching:nodes", [field, fresh]);
        }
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

        // The capability probe makes a stream of its own under the stack's prefix; it is gone once the probe has decided.
        (await BroadcastCapability.For(provider.GetRequiredService<IRedisConnector>()).WaitDecidedAsync(Timeout.InfiniteTimeSpan, Ct)).Should().Be(StreamsState.Supported);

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

    // The tests of this collection run one at a time, so the count of a server is the running test's own.
    private static async Task<long> WaitsAsync(ConnectionMultiplexer server)
    {
        var stats = (string)(await server.GetDatabase().ExecuteAsync("INFO", "commandstats"))!;
        var line = stats.Split('\n').FirstOrDefault(entry => entry.StartsWith("cmdstat_wait:calls=", StringComparison.Ordinal));
        return line is null ? 0 : long.Parse(line.Split('=', ',')[1], System.Globalization.CultureInfo.InvariantCulture);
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

    private static RedisSetCache SetOn(IRedisConnector connector, ISerializerProxy<byte[]>? serializer = null) => new(
        connector,
        serializer ?? Substitute.For<ISerializerProxy<byte[]>>(),
        Substitute.For<IResiliencePipelineProvider>(),
        Substitute.For<ICachingTelemetryProvider>(),
        new RedisCacheOptions(),
        new CacheOptions { KeyNamespace = "ns" },
        new RedisSetCacheOptions(),
        Substitute.For<ICachePolicyFactory>(),
        new ManualTimeProvider(DateTimeOffset.UnixEpoch),
        NullLogger<RedisSetCache>.Instance);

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
    // A routed cache in a group the move does not name: it takes the library route from the start, so its writes reach the destination.
    private static RouterBuilder WithOutsideCache(RouterBuilder router, bool on, Func<string, string>? routedKey, ManualTimeProvider clock) =>
        on ? router.Add(new RouterCacheRegistration<Item> { Name = "other", Group = "other", Source = new FakeBackend([], clock), RedisKey = routedKey ?? (key => key) }) : router;

    // A group with a consumer that read the first of two entries: it is behind the head of the stream, and its last delivery is older than any trim horizon, so a pass quarantines it whatever the node list says.
    private static async Task StaleGroupAsync(IDatabase database, string stream, string group)
    {
        if (!await database.KeyExistsAsync(stream))
        {
            await database.StreamAddAsync(stream, "f", "v", messageId: "1-1");
            await database.StreamAddAsync(stream, "f", "v", messageId: "2-2");
        }

        await database.StreamCreateConsumerGroupAsync(stream, group, "0");
        await database.StreamReadGroupAsync(stream, group, "consumer", ">", 1);
    }
    // The identities by "host:port", as the server of each endpoint answers them.
    private static Func<IServer, CancellationToken, Task<ServerGeneration?>> Identities(Dictionary<string, ServerGeneration?> generations) =>
        (server, _) => Task.FromResult(generations[server.EndPoint is DnsEndPoint dns ? $"{dns.Host}:{dns.Port}" : throw new InvalidOperationException()]);

    private static IConnectionMultiplexer Mux(params string[] endpoints)
    {
        var mux = Substitute.For<IConnectionMultiplexer>();
        var points = endpoints.Select(text => EndPointCollection.TryParse(text)!).ToArray();
        mux.GetEndPoints(Arg.Any<bool>()).Returns(points);
        foreach (var point in points)
        {
            var server = Substitute.For<IServer>();
            server.EndPoint.Returns(point);
            mux.GetServer(point, Arg.Any<object>()).Returns(server);
        }

        return mux;
    }
    private static string StreamPrefixOf(string ns) => new PrefixStrategy(RedisKeyspaces.Streams, new CacheOptions { KeyNamespace = ns }).GetRedisKey(string.Empty).ToString();

    // A maintainer the test builds as the stack builds its own, alone in a namespace of its own: no router or hosted service works on these keys, so what a pass does depends only on what the test wrote.
    private RedisStreamHealthMaintainer OwnPass(IRedisConnector destination, DateTimeOffset now, IStreamGroupHold? hold, Func<string, bool>? claims = null)
    {
        var cache = new CacheOptions { KeyNamespace = Ns };
        var pass = new RedisStreamHealthMaintainer(
            destination,
            Substitute.For<ICachingTelemetryProvider>(),
            Options.Create(new RedisStreamsTopicOptions { MaintainerEnabled = true }),
            Options.Create(new RedisCacheOptions()),
            Options.Create(cache),
            NullLogger<RedisStreamHealthMaintainer>.Instance,
            new ManualTimeProvider(now))
        {
            ScopeLockToNamespace = true,
            OwnsStream = RouterServiceCollectionExtensions.OwnStreams(["items"], [("items", "v2"), ("items", "v3"), ("items", "v4"), ("items", "v9")], cache),
            MayWriteKey = key => claims?.Invoke(key) != true,
            GroupHold = hold,
        };
        pass.Initialize();
        return pass;
    }
    // Holds every stream and notes which ones the maintainer asked about.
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

        // The mark of the simple failover evidence and the lease have the same name in every row, and the gates of the next test count them as keys.
        await mux.GetDatabase().KeyDeleteAsync([NodeList, MoveKeyNames.MarkOf("lib:"), $"lib:mg:{{{Group}}}:lead"]);
        await mux.DisposeAsync();
    }

    private IRedisConnector SourceConnector(string app) => ConnectorOn(TwoServerFixture.Src!, app);

    // The router leads the group on its connection; its lease would stay for the next row, whose gate counts it as a key of the group.
    private async Task ReleaseAsync(ServiceProvider provider)
    {
        _providers.Remove(provider);
        await provider.DisposeAsync();
        await _src!.GetDatabase().KeyDeleteAsync($"lib:mg:{{{Group}}}:lead");
        await _dst!.GetDatabase().KeyDeleteAsync($"lib:mg:{{{Group}}}:lead");
    }

    private IRedisConnector ConnectorOn(string endpoint, string app, Action<Dictionary<string, string?>>? configure = null, Action<IServiceCollection>? services = null)
    {
        var settings = Connection(endpoint, app);
        configure?.Invoke(settings);
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(settings).Build();
        var registered = new ServiceCollection().AddLogging().AddCaching(configuration, builder => builder.AddRedisConnection());
        services?.Invoke(registered);
        var provider = registered.BuildServiceProvider();
        _providers.Add(provider);
        return provider.GetRequiredService<IRedisConnector>();
    }

    private ServiceProvider Router(
        IRedisConnector? source = null,
        Action<RedisCacheOptions>? redis = null,
        Action<Dictionary<string, string?>>? configure = null,
        Action<ICachingBuilder>? caching = null,
        string? applicationEndpoint = null,
        IRedisConnector? destination = null,
        RedisStandardKeyFormat? standardFormat = null,
        string libraryPrefix = "lib:",
        Func<string, string>? routedKey = null,
        bool outsideCache = false,
        Func<RouterBuilder, RouterBuilder>? more = null,
        bool isolated = true,
        Action<IServiceCollection>? afterRouter = null)
    {
        var app = "imr" + _id;
        var settings = Connection(applicationEndpoint ?? TwoServerFixture.Dst!, app);
        settings[$"{Section}:KeyNamespace"] = "imrr" + _id;
        settings[$"{Section}:SourceUri"] = "urn:imr-" + _id;
        settings[$"{Section}:DefaultTopic"] = KnownTopicNames.RedisStreams;
        settings[$"{Section}:Broadcast:RedisStreams:Enabled"] = "true";
        settings[$"{Section}:Broadcast:RedisPubSub:Enabled"] = "false";
        EvidenceRun.AddTo(settings, Section + ":KeyMove");
        configure?.Invoke(settings);
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(settings).Build();
        var move = new InstanceMoveOptions { Source = source ?? SourceConnector(app), StageSource = new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)), Groups = [Group], ClockRegressionBound = Bound, Destination = destination, DestinationIsolated = isolated };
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
            router => (more ?? (built => built))(WithOutsideCache(TwoServerFixture.WithReplicaProbeWait(router)
                .UseLibraryWhen(_ => true)
                .UseNodeIdentity("imr" + _id)
                .Add(new RouterCacheRegistration<Item> { Name = "items", Group = Group, Source = new FakeBackend([], clock), RedisKey = routedKey ?? (key => key) })
                .UseInstanceMove(move, moves => moves.UseLibraryKeyPrefix(libraryPrefix).AddGroup(Group).AddCache(new KeyMoveCacheRegistration
                {
                    Name = "items",
                    Group = Group,
                    InPlacePattern = "items:*",
                    ParseInPlaceKey = key => key,
                    StandardKeyFormat = standardFormat ?? new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib:n", "items"),
                })),
                outsideCache,
                routedKey,
                clock)),
            Section);
        afterRouter?.Invoke(services);
        var provider = services.BuildServiceProvider();
        _providers.Add(provider);
        return provider;
    }

    private sealed class UnrelatedService : IHostedService
    {
        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class DerivedMaintainer(IRedisConnector connector, ICachingTelemetryProvider telemetry, IOptions<RedisStreamsTopicOptions> streams, IOptions<RedisCacheOptions> redis, IOptions<CacheOptions> cache, ILogger<RedisStreamHealthMaintainer> logger, TimeProvider time) : RedisStreamHealthMaintainer(connector, telemetry, streams, redis, cache, logger, time);

    private sealed class RecordingHold : IStreamGroupHold
    {
        public List<string> Streams { get; } = [];

        // Runs when the pass asks whether a stream is held, which it does between its reads of an empty stream and the delete.
        public Action<string>? OnHoldsStream { get; init; }

        public bool Holding { get; init; } = true;

        public Action<string, string>? OnHolds { get; init; }

        public bool Holds(string stream, string group)
        {
            OnHolds?.Invoke(stream, group);
            return Holding;
        }

        public bool HoldsStream(string stream)
        {
            lock (Streams)
            {
                Streams.Add(stream);
            }

            OnHoldsStream?.Invoke(stream);
            return Holding;
        }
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

    // Counts the configurations a connector makes; no connection of the failing one ever opens.
    private sealed class ConnectFaults : IRedisConnectionConfigurator
    {
        private int _refused;

        public int Made { get; set; }

        public int Failing { get; set; }

        public int Refused => Volatile.Read(ref _refused);

        public ValueTask ConfigureAsync(ConfigurationOptions configuration, CancellationToken cancellationToken = default)
        {
            if (++Made == Failing)
            {
                configuration.BeforeSocketConnect = (_, _, _) =>
                {
                    Interlocked.Increment(ref _refused);
                    throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "refused", null, CommandStatus.WaitingToBeSent);
                };
            }

            return ValueTask.CompletedTask;
        }
    }
}
