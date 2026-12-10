using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Broadcast;
using UiPath.Caching.Broadcast.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.Support;
using UiPath.Caching.Redis;
using UiPath.Caching.Tests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// A router node with an instance move advertises what its registrations and the state it acts on show, on two real servers.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveEvidenceRedisTests(TwoServerFixture fixture) : IAsyncLifetime
{
    private const string Group = "g1";
    private const string Other = "g2";
    private const string CacheName = "items";
    private const string SecondCache = "items2";
    private const string OtherCache = "others";
    private const string Section = "RouterCaching";
    private const string NodeList = "caching:nodes";
    private const string ReadsBothPrefix = "im_sw=";
    private const string ReceivingGroupsPrefix = "im_sg=";
    private const string IdentityConflict = "identity_conflict";
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(3);

    private readonly string _id = Guid.NewGuid().ToString("N")[..8];
    private readonly List<ServiceProvider> _providers = [];
    private ConnectionMultiplexer? _src;
    private ConnectionMultiplexer? _dst;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private string LibraryPrefix => $"lib{_id}:";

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

    [Fact]
    public async Task A_router_node_advertises_each_registration_fact_and_the_readiness_of_the_two_copy_state_it_acts_on()
    {
        var router = await StartAsync(withoutSource: true, slotIndependent: true);
        var acting = await ActAsync(router, Group, KeyMoveStates.Preparing);

        Tokens(router).Should().Contain(
        [
            InstanceMoveRegistrationEvidence.OldLibraryRemoved,
            InstanceMoveRegistrationEvidence.SlotIndependent,
            InstanceMoveRegistrationEvidence.ReadsBoth(Group, acting),
            InstanceMoveRegistrationEvidence.ReceivingGroupsReady(Group, acting),
        ]).And.NotContain(NodeAdvert.Sourceless(Group, [CacheName]));
    }

    [Fact]
    public async Task A_node_that_reads_a_pending_successor_keeps_its_readiness_under_the_state_it_acts_on()
    {
        var router = await StartAsync(withoutSource: true, slotIndependent: true);
        var acting = await ActAsync(router, Group, KeyMoveStates.Switching);

        var still = await ActAsync(router, Group, KeyMoveStates.Copying, durable: false);

        still.Should().Be(acting);
        Tokens(router).Should().Contain([InstanceMoveRegistrationEvidence.ReadsBoth(Group, acting), InstanceMoveRegistrationEvidence.ReceivingGroupsReady(Group, acting)])
            .And.NotContain(token => token.StartsWith(ReadsBothPrefix, StringComparison.Ordinal) && !token.EndsWith("@" + acting, StringComparison.Ordinal));
    }

    [Fact]
    public async Task A_node_in_an_identity_conflict_advertises_no_readiness_for_the_group()
    {
        var router = await StartAsync(withoutSource: true, slotIndependent: true);
        await ActAsync(router, Group, KeyMoveStates.Switching);
        var key = new MoveKeyNames(string.Empty, LibraryPrefix, cluster: false).State(Group);
        var db = _dst!.GetDatabase();

        await db.HashSetAsync(key, StateFields.Ep, (long)await db.HashGetAsync(key, StateFields.Ep) - 1);
        await router.KeyMove!.Monitor.StepAsync(Group, Ct);

        router.KeyMove.Monitor.RulesFor(Group).Alerts.Should().Contain(IdentityConflict);
        Tokens(router).Should().Contain(InstanceMoveRegistrationEvidence.OldLibraryRemoved)
            .And.NotContain(token => token.StartsWith(ReadsBothPrefix, StringComparison.Ordinal) || token.StartsWith(ReceivingGroupsPrefix, StringComparison.Ordinal));
    }

    [Fact]
    public async Task A_cache_that_keeps_its_source_leaves_the_old_library_unremoved()
    {
        var router = await StartAsync(withoutSource: false, slotIndependent: true);

        Tokens(router).Should().Contain(InstanceMoveRegistrationEvidence.SlotIndependent).And.NotContain(InstanceMoveRegistrationEvidence.OldLibraryRemoved);
    }

    [Fact]
    public async Task An_application_that_makes_no_slot_promise_advertises_no_slot_independence()
    {
        var router = await StartAsync(withoutSource: true, slotIndependent: false);

        Tokens(router).Should().Contain(InstanceMoveRegistrationEvidence.OldLibraryRemoved).And.NotContain(InstanceMoveRegistrationEvidence.SlotIndependent);
    }

    [Theory]
    [InlineData(KeyMoveStates.Off)]
    [InlineData(KeyMoveStates.Done)]
    public async Task A_node_that_acts_on_a_state_that_reads_one_side_advertises_no_reads_of_both(string stage)
    {
        var router = await StartAsync(withoutSource: true, slotIndependent: true);
        var acting = await ActAsync(router, Group, stage);

        Tokens(router).Should().Contain(InstanceMoveRegistrationEvidence.ReceivingGroupsReady(Group, acting))
            .And.NotContain(token => token.StartsWith(ReadsBothPrefix, StringComparison.Ordinal));
    }

    [Fact]
    public async Task A_group_with_a_cache_whose_destination_subscription_stopped_reading_advertises_no_receiving_groups()
    {
        var router = await StartAsync(withoutSource: true, slotIndependent: true, twoGroups: true);
        var first = await ActAsync(router, Group, KeyMoveStates.Preparing);
        var second = await ActAsync(router, Other, KeyMoveStates.Preparing);

        ((RoutedCache<Item>)router.Get<Item>(SecondCache)).DestinationTopic!.Dispose();

        Tokens(router).Should().Contain([InstanceMoveRegistrationEvidence.ReadsBoth(Group, first), InstanceMoveRegistrationEvidence.ReceivingGroupsReady(Other, second)])
            .And.NotContain(InstanceMoveRegistrationEvidence.ReceivingGroupsReady(Group, first));
    }

    private static List<string> Tokens(Router router) => [.. router.Advertiser!.Current().Tokens];

    private static Dictionary<string, string?> Connection(string endpoint, string app) => new()
    {
        ["Caching:KeyNamespace"] = app,
        ["Caching:DefaultCache"] = KnownCacheProviderNames.Redis,
        ["Caching:Connections:Redis:ConnectionString"] = endpoint,
        ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
        ["Caching:Connections:Redis:PlannedMaintenanceEnabled"] = "false",
        ["Caching:Broadcast:RedisStreams:Enabled"] = "true",
        ["Caching:Broadcast:RedisPubSub:Enabled"] = "false",
        ["Caching:DefaultTopic"] = KnownTopicNames.RedisStreams,
    };

    // The first record is the enable's; each later one replaces the stage, and a volatile one carries the next identity, as a pending transition does.
    private async Task<string> ActAsync(Router router, string group, string stage, bool durable = true)
    {
        var node = router.KeyMove!;
        var key = new MoveKeyNames(string.Empty, LibraryPrefix, cluster: false).State(group);
        var db = _dst!.GetDatabase();
        if (!await db.KeyExistsAsync(key))
        {
            await node.ReleaseLeaseAsync(group);
            (await node.Runtime!.Store.EnableInstanceMoveAsync(group, Ct)).Code.Should().Be(MoveScripts.StateCreated);
        }

        HashEntry[] fields = durable
            ? [new(StateFields.State, stage), new(StateFields.Durable, "1")]
            : [new(StateFields.State, stage), new(StateFields.Durable, "0"), new(StateFields.Id, Guid.NewGuid().ToString("N")), new(StateFields.Ep, (long)await db.HashGetAsync(key, StateFields.Ep) + 1)];
        await db.HashSetAsync(key, fields);
        await node.Monitor.StepAsync(group, Ct);
        node.Monitor.CurrentState(group)!.State.Should().Be(stage);
        var acting = node.Monitor.RulesFor(group).Acting;
        acting.Should().NotBeNull();
        return $"{acting!.Ep}:{acting.Id}";
    }

    private async Task<Router> StartAsync(bool withoutSource, bool slotIndependent, bool twoGroups = false)
    {
        var app = "imev" + _id;
        var settings = Connection(TwoServerFixture.Dst!, app);
        settings[$"{Section}:KeyNamespace"] = "imevr" + _id;
        settings[$"{Section}:SourceUri"] = "urn:imev-" + _id;
        settings[$"{Section}:DefaultTopic"] = KnownTopicNames.RedisStreams;
        settings[$"{Section}:Broadcast:RedisStreams:Enabled"] = "true";
        settings[$"{Section}:Broadcast:RedisPubSub:Enabled"] = "false";
        settings[$"{Section}:KeyMove:ExpectedReplicasPerMaster"] = "0";
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(settings).Build();
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        string[] groups = twoGroups ? [Group, Other] : [Group];
        (string Name, string Group)[] caches = twoGroups ? [(CacheName, Group), (SecondCache, Group), (OtherCache, Other)] : [(CacheName, Group)];
        var move = new InstanceMoveOptions
        {
            Groups = groups,
            Source = new PrefixingConnector(_src!, $"{{s{_id}}}:"),
            StageSource = new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)),
            ClockRegressionBound = Bound,
            SlotIndependent = slotIndependent,
        };
        var services = new ServiceCollection().AddLogging().AddSingleton<TimeProvider>(clock);
        services.AddCaching(configuration, builder => builder.AddRedisConnection().AddRedis(options => options.RedisKeyStrategyFactory = PassThroughKeyStrategyFactory.Instance).AddBroadcast());
        services.AddSingleton<IEventFormatterProxy<ICacheEvent>, CacheEventFormatter>().AddSingleton<ICacheEventFactory, CacheEventFactory>();
        services.AddCachingRouter(
            configuration,
            router =>
            {
                router.UseLibraryWhen(_ => true).UseNodeIdentity("imev" + _id);
                foreach (var (name, group) in caches)
                {
                    router.Add(new RouterCacheRegistration<Item>
                    {
                        Name = name,
                        Group = group,
                        Source = withoutSource ? null : new FakeBackend([], clock),
                        WithoutSource = withoutSource,
                        RedisKey = key => key,
                    });
                }

                router.UseInstanceMove(move, moves =>
                {
                    moves.UseLibraryKeyPrefix(LibraryPrefix);
                    foreach (var group in groups)
                    {
                        moves.AddGroup(group, listed: true);
                    }

                    foreach (var (name, group) in caches)
                    {
                        moves.AddCache(new KeyMoveCacheRegistration
                        {
                            Name = name,
                            Group = group,
                            InPlacePattern = name + ":*",
                            ParseInPlaceKey = key => key,
                            StandardKeyFormat = new RedisStandardKeyFormat(RedisKeyFormat.Colon, LibraryPrefix + "n", name),
                        });
                    }
                });
            },
            Section);
        var provider = services.BuildServiceProvider();
        _providers.Add(provider);
        var routed = (Router)provider.GetRequiredService<IRouter>();
        await RouterTestBase.WaitForLibraryAsync(routed, Ct);

        // The test steps the node by hand.
        await routed.KeyMove!.Runtime!.Driver!.StopAsync();
        await routed.KeyMove.Monitor.StopAsync();
        await routed.KeyMove.Stages.StopAsync();
        return routed;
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

        var nodes = mux.GetDatabase();
        foreach (var field in await nodes.HashKeysAsync(NodeList))
        {
            if (field.ToString().Contains(_id, StringComparison.Ordinal))
            {
                await nodes.HashDeleteAsync(NodeList, field);
            }
        }

        await mux.DisposeAsync();
    }
}
