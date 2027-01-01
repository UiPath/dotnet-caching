using System.Reflection;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// A router node with an instance move, on two real servers: what it advertises from its registrations and state, and the operator commands that create that state.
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
    private const string SourceUriPrefix = "urn:imev-";
    private const string ReadsBothPrefix = "im_sw=";
    private const string ReceivingGroupsPrefix = "im_sg=";
    private const string IdentityConflict = "identity_conflict";
    private const string ReaderField = "_subscriber";
    private const string FallbackStateField = "_state";
    private const string ModeProperty = "Mode";
    private const string InnerProperty = "Inner";
    private const string IsConnectedProperty = "IsConnected";
    private const int TopicLayers = 4;
    private const BindingFlags Members = BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic;
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(3);
    private static readonly TimeSpan WaitBound = TimeSpan.FromSeconds(30);
    private static readonly string[] ReaderInputs = ["_groupExists", "_consecutiveFailures", "_checkForGap"];
    private static readonly string[] ConnectionInputs = ["_redis", "_connectionState"];

    private readonly string _id = Guid.NewGuid().ToString("N")[..8];
    private readonly List<ServiceProvider> _providers = [];
    private readonly System.Collections.Concurrent.ConcurrentQueue<KeyMoveAlert> _alerts = new();
    private ConnectionMultiplexer? _src;
    private ConnectionMultiplexer? _dst;
    private ManualTimeProvider? _clock;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static string EnableText => KeyMoveApprovalKinds.ConfirmTextOf(KeyMoveApprovalKinds.EnableInstanceMove)!;

    private static string ForceText => KeyMoveApprovalKinds.ConfirmTextOf(KeyMoveApprovalKinds.ForceInitialize)!;

    private string LibraryPrefix => $"lib{_id}:";

    private IKeyMoveOperations Operations => _providers[^1].GetRequiredService<IKeyMoveOperations>();

    public async ValueTask InitializeAsync()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1, TWO_SERVER_SRC and TWO_SERVER_DST to run.");
        _src = await ConnectionMultiplexer.ConnectAsync($"{TwoServerFixture.Src},allowAdmin=true");
        _dst = await ConnectionMultiplexer.ConnectAsync($"{TwoServerFixture.Dst},allowAdmin=true");

        // A run that ended before its cleanup leaves its router in the node list, where it reads as stale and refuses a force init.
        await ForgetNodesAsync(_dst, SourceUriPrefix);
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
    public async Task The_first_enable_creates_the_state_once_and_a_redelivery_finds_the_group_enabled()
    {
        await StartAsync(withoutSource: true, slotIndependent: true);

        (await Operations.EnableInstanceMoveAsync(Group, EnableText, Ct)).Should().Be(KeyMoveEnableResult.Created);
        (await Operations.EnableInstanceMoveAsync(Group, EnableText, Ct)).Should().Be(KeyMoveEnableResult.AlreadyEnabled);

        (await Operations.GetStatusAsync(Group, Ct))!.Stage.Should().Be(KeyMoveStage.Off);
        _alerts.Should().ContainSingle(alert => alert.Code == "enrollment_created");
    }

    [Fact]
    public async Task The_first_enable_of_a_running_node_is_not_refused_by_its_own_lease()
    {
        await StartAsync(withoutSource: true, slotIndependent: true, running: true);

        (await Operations.EnableInstanceMoveAsync(Group, EnableText, Ct)).Should().Be(KeyMoveEnableResult.Created);
    }

    [Fact]
    public async Task A_first_enable_while_another_node_leads_the_group_reports_the_busy_lease()
    {
        var router = await StartAsync(withoutSource: true, slotIndependent: true);
        await router.KeyMove!.ReleaseLeaseAsync(Group);
        var other = await StartAsync(withoutSource: true, slotIndependent: true);
        (await other.KeyMove!.HoldLeaseAsync(Group)).Should().BeTrue();

        var operations = _providers[0].GetRequiredService<IKeyMoveOperations>();

        (await operations.EnableInstanceMoveAsync(Group, EnableText, Ct)).Should().Be(KeyMoveEnableResult.LeaseBusy);
        (await operations.GetStatusAsync(Group, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_resend_to_a_node_that_does_not_lead_the_group_finds_it_enabled()
    {
        await StartAsync(withoutSource: true, slotIndependent: true);
        (await _providers[0].GetRequiredService<IKeyMoveOperations>().EnableInstanceMoveAsync(Group, EnableText, Ct)).Should().Be(KeyMoveEnableResult.Created);
        await StartAsync(withoutSource: true, slotIndependent: true);

        (await Operations.EnableInstanceMoveAsync(Group, EnableText, Ct)).Should().Be(KeyMoveEnableResult.AlreadyEnabled, "the leader keeps its lease, and the state is there for any node to read");
    }

    [Theory]
    [InlineData(true, KeyMoveEnableResult.LeaseBusy)]
    [InlineData(false, KeyMoveEnableResult.AlreadyEnabled)]
    public async Task A_state_that_is_not_durable_is_busy_only_while_it_is_a_pending_first_enable(bool pendingFirstEnable, KeyMoveEnableResult expected)
    {
        await StartAsync(withoutSource: true, slotIndependent: true);
        (await _providers[0].GetRequiredService<IKeyMoveOperations>().EnableInstanceMoveAsync(Group, EnableText, Ct)).Should().Be(KeyMoveEnableResult.Created);
        var key = new MoveKeyNames(string.Empty, LibraryPrefix, cluster: false).State(Group);
        var db = _dst!.GetDatabase();
        var id = (string?)await db.HashGetAsync(key, StateFields.Id);
        await db.HashSetAsync(key, [new(StateFields.Durable, "0"), new(StateFields.BootstrapEnrollment, pendingFirstEnable ? id : "an-earlier-identity")]);
        await StartAsync(withoutSource: true, slotIndependent: true);

        (await Operations.EnableInstanceMoveAsync(Group, EnableText, Ct)).Should().Be(expected, "a pending first enable is finished by a resend on the leader, and any other transition means the group is enabled");
    }

    [Fact]
    public async Task The_leader_refuses_a_pending_first_enable_whose_caches_no_longer_match()
    {
        await StartAsync(withoutSource: true, slotIndependent: true);
        (await Operations.EnableInstanceMoveAsync(Group, EnableText, Ct)).Should().Be(KeyMoveEnableResult.Created);
        var key = new MoveKeyNames(string.Empty, LibraryPrefix, cluster: false).State(Group);
        var db = _dst!.GetDatabase();
        var id = (string?)await db.HashGetAsync(key, StateFields.Id);
        await db.HashSetAsync(key, [new(StateFields.Durable, "0"), new(StateFields.BootstrapEnrollment, id), new(StateFields.CacheSet, "another-cache-set")]);

        (await Operations.EnableInstanceMoveAsync(Group, EnableText, Ct)).Should().Be(KeyMoveEnableResult.Refused, "the leader holds the lease and will never resume it, so a resend would loop");
    }

    [Fact]
    public async Task A_force_init_on_a_router_whose_nodes_never_knew_a_state_of_the_group_starts_it_at_the_server_clock()
    {
        var window = TimeSpan.FromSeconds(1);
        var router = await StartAsync(withoutSource: true, slotIndependent: true, stableWindow: window);
        Tokens(router).Should().Contain(NodeAdvert.NoState(Group));
        (await router.Advertiser!.WriteAsync(Ct)).Should().BeTrue();

        (await Operations.ForceInitializeAsync(Group, ForceText, "on-call", "the backup was lost", Ct)).Should().Be(KeyMoveEnableResult.Refused, "the node starts the stability window on its first send");
        (await Operations.GetStatusAsync(Group, Ct)).Should().BeNull();
        _clock!.Advance(window);
        var result = await Operations.ForceInitializeAsync(Group, ForceText, "on-call", "the backup was lost", Ct);

        result.Should().Be(KeyMoveEnableResult.Created, string.Join(';', _alerts.Select(alert => $"{alert.Code}={alert.Detail}")));
        (await Operations.GetStatusAsync(Group, Ct))!.Stage.Should().Be(KeyMoveStage.Off);
    }

    [Fact]
    public async Task A_force_init_after_a_total_loss_starts_the_group_over_above_the_epoch_its_node_acted_on()
    {
        var window = TimeSpan.FromSeconds(1);
        var router = await StartAsync(withoutSource: true, slotIndependent: true, stableWindow: window);
        var acting = await ActAsync(router, Group, KeyMoveStates.Copying);
        var before = router.KeyMove!.Monitor.RulesFor(Group).Acting!;
        router.KeyMove.StepAcknowledgement(Group).Should().BeTrue();
        (await router.Advertiser!.WriteAsync(Ct)).Should().BeTrue();
        await LoseGroupAsync();

        (await Operations.ForceInitializeAsync(Group, ForceText, "on-call", "the backup was lost", Ct)).Should().Be(KeyMoveEnableResult.Refused, "the node starts the stability window on its first send");
        _clock!.Advance(window);
        var result = await Operations.ForceInitializeAsync(Group, ForceText, "on-call", "the backup was lost", Ct);

        result.Should().Be(KeyMoveEnableResult.Created, string.Join(';', _alerts.Select(alert => $"{alert.Code}={alert.Detail}")));
        var state = await _dst!.GetDatabase().HashGetAllAsync(new MoveKeyNames(string.Empty, LibraryPrefix, cluster: false).State(Group));
        var fields = state.ToDictionary(entry => entry.Name.ToString(), entry => entry.Value.ToString());
        long.Parse(fields[StateFields.Ep], System.Globalization.CultureInfo.InvariantCulture).Should().BeGreaterThan(before.Ep, $"the node acted on {acting}");
        fields[StateFields.Caches].Should().Be(StateRecord.EncodeCaches([CacheName]), "the command passes the group's registered caches");
        (await Operations.GetStatusAsync(Group, Ct))!.Stage.Should().Be(KeyMoveStage.Off);
    }

    [Theory]
    [InlineData("g1", "start it", "on-call", "reason", "confirm")]
    [InlineData("unknown", null, "on-call", "reason", "group")]
    [InlineData("g1", null, " ", "reason", "operatorId")]
    [InlineData("g1", null, "on-call", "", "reason")]
    public async Task A_force_init_needs_its_confirm_text_an_operator_a_reason_and_an_instance_move_group(string group, string? confirm, string operatorId, string reason, string param)
    {
        await StartAsync(withoutSource: true, slotIndependent: true);

        var refused = await Assert.ThrowsAnyAsync<ArgumentException>(() => Operations.ForceInitializeAsync(group, confirm ?? ForceText, operatorId, reason, Ct));

        refused.ParamName.Should().Be(param);
        (await Operations.GetStatusAsync(Group, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_bootstrap_and_a_driver_step_of_the_group_never_overlap_on_one_node()
    {
        var router = await StartAsync(withoutSource: true, slotIndependent: true);
        var node = router.KeyMove!;
        (await node.HoldLeaseAsync(Group)).Should().BeTrue();
        node.Groups.TryEnter(Group).Should().BeTrue("a driver step of the group runs");

        var renewal = new KeyMoveStateOptions().LeaseRenewInterval;
        var busy = Operations.EnableInstanceMoveAsync(Group, EnableText, Ct);
        await WaitForTimerAsync(_clock!, renewal);
        busy.IsCompleted.Should().BeFalse("the enable waits for the step");
        _clock!.Advance(renewal);
        (await busy.WaitAsync(WaitBound, Ct)).Should().Be(KeyMoveEnableResult.LeaseBusy);
        node.Groups.Exit(Group);
        (await Operations.EnableInstanceMoveAsync(Group, EnableText, Ct)).Should().Be(KeyMoveEnableResult.Created);

        node.Groups.TryEnter(Group).Should().BeTrue("a bootstrap of the group runs");
        (await node.StepDriverAsync(Group, Ct)).Should().BeNull("the step skips its turn");
        node.Groups.Exit(Group);
        (await node.StepDriverAsync(Group, Ct)).Should().NotBeNull("the node leads the group it enabled");
    }

    [Theory]
    [InlineData("g1", "enable it")]
    [InlineData("unknown", null)]
    public async Task The_first_enable_needs_its_confirm_text_and_an_instance_move_group(string group, string? confirm)
    {
        await StartAsync(withoutSource: true, slotIndependent: true);

        var refused = await Assert.ThrowsAsync<ArgumentException>(() => Operations.EnableInstanceMoveAsync(group, confirm ?? EnableText, Ct));

        refused.ParamName.Should().Be(confirm is null ? "group" : "confirm");
        (await Operations.GetStatusAsync(Group, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_router_node_advertises_each_registration_fact_and_the_readiness_of_the_two_copy_state_it_acts_on()
    {
        var router = await StartAsync(withoutSource: true, slotIndependent: true);
        await ReceivingAsync(router, CacheName, _clock!);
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
        await ReceivingAsync(router, CacheName, _clock!);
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

    private static async Task WaitForTimerAsync(ManualTimeProvider clock, TimeSpan due)
    {
        var next = TimeSpan.Zero;
        while (next != due)
        {
            next = await clock.NextTimerAsync(Ct).AsTask().WaitAsync(WaitBound, Ct);
        }
    }

    private static async Task ReceivingAsync(Router router, string cache, ManualTimeProvider clock)
    {
        var routed = (RoutedCache<Item>)router.Get<Item>(cache);
        var receiving = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        void Check()
        {
            if (routed.ReceivesOnDestination)
            {
                receiving.TrySetResult();
            }
        }

        clock.TimersChanged += Check;
        try
        {
            Check();
            await receiving.Task.WaitAsync(WaitBound, Ct);
        }
        catch (TimeoutException ex)
        {
            throw new TimeoutException($"Cache '{cache}' did not receive on its destination within {WaitBound}. Its reader: {ReaderInputsOf(routed.DestinationTopic)}.", ex);
        }
        finally
        {
            clock.TimersChanged -= Check;
        }
    }

    // What holds the destination reader off its subscribed state, read by name from each topic layer down to the reader.
    private static string ReaderInputsOf(ITopic<ICacheEvent>? topic)
    {
        var parts = new List<string>();
        object? current = topic;
        for (var layer = 0; current is not null && layer < TopicLayers; layer++)
        {
            var layerTopic = current;
            parts.Add(layerTopic.GetType().Name);
            if (layerTopic is StreamsFallbackTopic && Member(layerTopic, FallbackStateField) is { } state)
            {
                parts.Add($"mode={Member(state, ModeProperty)}");
                current = Member(state, InnerProperty);
            }
            else if (Member(layerTopic, ReaderField) is { } reader)
            {
                parts.AddRange(ReaderInputs.Select(name => $"{name}={Member(reader, name)}"));
                parts.AddRange(ConnectionInputs.Select(name => $"{name}.{IsConnectedProperty}={Member(Member(reader, name), IsConnectedProperty)}"));
                break;
            }
            else
            {
                current = layerTopic.GetType().GetFields(Members).Select(field => field.GetValue(layerTopic)).OfType<ITopic<ICacheEvent>>().FirstOrDefault();
            }
        }

        return string.Join(", ", parts);
    }

    private static object? Member(object? owner, string name) =>
        owner?.GetType().GetField(name, Members)?.GetValue(owner) ?? owner?.GetType().GetProperty(name, Members)?.GetValue(owner);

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

    private static async Task ForgetNodesAsync(ConnectionMultiplexer mux, string match)
    {
        var nodes = mux.GetDatabase();
        foreach (var field in await nodes.HashKeysAsync(NodeList))
        {
            if (field.ToString().Contains(match, StringComparison.Ordinal))
            {
                await nodes.HashDeleteAsync(NodeList, field);
            }
        }
    }

    // The first record is the enable's; each later one replaces the stage, and a volatile one carries the next identity, as a pending transition does.
    private async Task<string> ActAsync(Router router, string group, string stage, bool durable = true)
    {
        var node = router.KeyMove!;
        var key = new MoveKeyNames(string.Empty, LibraryPrefix, cluster: false).State(group);
        var db = _dst!.GetDatabase();
        if (!await db.KeyExistsAsync(key))
        {
            (await Operations.EnableInstanceMoveAsync(group, EnableText, Ct)).Should().Be(KeyMoveEnableResult.Created);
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

    private async Task<Router> StartAsync(bool withoutSource, bool slotIndependent, bool twoGroups = false, bool running = false, TimeSpan? stableWindow = null)
    {
        var app = "imev" + _id;
        var settings = Connection(TwoServerFixture.Dst!, app);
        settings[$"{Section}:KeyNamespace"] = "imevr" + _id;
        settings[$"{Section}:SourceUri"] = SourceUriPrefix + _id;
        settings[$"{Section}:DefaultTopic"] = KnownTopicNames.RedisStreams;
        settings[$"{Section}:Broadcast:RedisStreams:Enabled"] = "true";
        settings[$"{Section}:Broadcast:RedisPubSub:Enabled"] = "false";
        settings[$"{Section}:KeyMove:ExpectedReplicasPerMaster"] = TwoServerFixture.Replicas;
        EvidenceRun.AddTo(settings, Section + ":KeyMove");
        if (stableWindow is { } window)
        {
            settings[$"{Section}:KeyMove:NodeListStableWindow"] = window.ToString("c", System.Globalization.CultureInfo.InvariantCulture);
        }

        var configuration = new ConfigurationBuilder().AddInMemoryCollection(settings).Build();
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        _clock = clock;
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
                TwoServerFixture.WithReplicaProbeWait(router).UseLibraryWhen(_ => true).UseNodeIdentity("imev" + _id);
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
                    moves.UseLibraryKeyPrefix(LibraryPrefix).OnAlert(_alerts.Enqueue);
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
        if (running)
        {
            return routed;
        }

        // The test steps the node by hand.
        await routed.KeyMove!.Runtime!.Driver!.StopAsync();
        await routed.KeyMove.Monitor.StopAsync();
        await routed.KeyMove.Stages.StopAsync();
        await routed.KeyMove.StopLeasesAsync();
        return routed;
    }

    // Both instances lose every record of the library, as after a total loss; the node list survives.
    private async Task LoseGroupAsync()
    {
        foreach (var mux in new[] { _src!, _dst! })
        {
            await foreach (var key in mux.GetServer(mux.GetEndPoints()[0]).KeysAsync(pattern: $"*{LibraryPrefix}*"))
            {
                await mux.GetDatabase().KeyDeleteAsync(key);
            }
        }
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

        await ForgetNodesAsync(mux, _id);
        await mux.DisposeAsync();
    }
}
