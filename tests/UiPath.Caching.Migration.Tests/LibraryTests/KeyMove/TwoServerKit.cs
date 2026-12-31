using System.Net;
using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Migration.KeyMove;
using InterceptingProxy = UiPath.Caching.Tests.Redis.InterceptingProxy;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>What one test of an instance move needs on two servers: connections, views, placement, writers and the two-server sequence, with failures injected per side and step.</summary>
internal sealed class TwoServerKit : IAsyncDisposable
{
    public const string App = "app";

    private readonly Lock _traceLock = new();
    private readonly string _id = Guid.NewGuid().ToString("N")[..10];
    private int _verifyReads;

    private TwoServerKit(ConnectionMultiplexer srcMux, ConnectionMultiplexer dstMux, KitOptions kit, DateTimeOffset start)
    {
        Time = new ManualTimeProvider(start);
        SrcMux = srcMux;
        DstMux = dstMux;
        Kit = kit;
        LibraryPrefix = $"t{_id}:";
        SrcPrefix = $"s{_id}:";
        Group = "g" + _id;
        Options = new KeyMoveStateOptions { BarrierRetries = 2, BarrierWait = TimeSpan.FromSeconds(2), ExpectedReplicasPerMaster = kit.ExpectedReplicas, SourceExpectedReplicasPerMaster = kit.SrcExpectedReplicas, DestinationExpectedReplicasPerMaster = kit.DstExpectedReplicas };
        RawSrc = srcMux.GetDatabase().WithKeyPrefix(SrcPrefix);
        DstPrefix = kit.DstPrefixed ? $"{{d{_id}}}:" : string.Empty;
        RawDst = kit.DstPrefixed ? dstMux.GetDatabase().WithKeyPrefix(DstPrefix) : dstMux.GetDatabase();
        SrcDb = Intercepted(RawSrc, RecordSide.Src);
        DstDb = Intercepted(RawDst, RecordSide.Dst);
        SrcCapabilities = CapabilitiesOf(srcMux, kit.SrcScripts);
        DstCapabilities = CapabilitiesOf(dstMux, kit.DstScripts);
        Views = kit.WitnessHooks ? MoveViews.Create(SrcDb, DstDb, SrcPrefix, DstPrefix) : MoveViews.Create(RawSrc, RawDst, SrcPrefix, DstPrefix);
        var marks = kit.Marked ? new MoveMarks(side => side == RecordSide.Src ? SrcDb : DstDb, MoveKeyNames.MarkOf(LibraryPrefix), "n1", Time) : null;
        Placement = new MovePlacement(Views, App, LibraryPrefix, SrcCapabilities, DstCapabilities, dstCluster: false) { Marks = marks };
        Conns = new SideConnections(SrcDb, DstDb, Options, openRecoveryWatch: OpenRecoveryWatchAsync);
        Generations = marks is null ? new ScriptedGenerations(Conns.Generations()) : new ScriptedGenerations(marks.Generations, LoseMark);
        Tokens = new StateAcquisitionTokens(new MoveScripts(RawDst, true, DstCapabilities.Version), RawDst, g => Placement.State(g).Key);
        var state = Placement.State(Group).Key;
        DstState = Writer(DstDb, state, DstCapabilities, "dst", kit.DstReplicaFree, Lease);
        SrcWriter = Writer(SrcDb, Placement.Control(RecordSide.Src, Group)[0].Key, SrcCapabilities, "src", kit.SrcReplicaFree, null);
        DstMaster = Writer(DstDb, Placement.Control(RecordSide.Dst, Group)[0].Key, DstCapabilities, "dst", kit.DstReplicaFree, null);
        NodeLease = kit.NodeLease ? Placement.CreateLeaderLease(Group, Options, Time) : null;
        Sequence = new InstanceTransitionSequence(
            Placement,
            Conns,
            DstState,
            SrcWriter,
            _ => DstMaster,
            Views,
            Generations,
            Options,
            Time,
            (kind, detail) => Reports.Add((kind, detail)),
            registrations: kit.RegisteredForInstanceMove ? [TestRegistration(kit, Group, dstMux)] : [],
            readFencedEpochFloor: (_, _) => Task.FromResult(ForceInitEpochFloor),
            nodeLease: NodeLease is null ? null : _ => NodeLease,
            groups: Groups);
    }

    internal enum CutMode
    {
        Down,
        Lost,
        Unsent,
    }

    /// <summary>Starts at the time of the Dst server, so a deadline sent to a server script is on the server's timeline.</summary>
    public ManualTimeProvider Time { get; }

    public KitOptions Kit { get; }

    public ConnectionMultiplexer SrcMux { get; }

    public ConnectionMultiplexer DstMux { get; }

    public string LibraryPrefix { get; }

    public string SrcPrefix { get; }

    /// <summary>The tagged prefix the Dst connection puts in front of every key; empty unless <see cref="KitOptions.DstPrefixed"/>.</summary>
    public string DstPrefix { get; }

    public string Group { get; }

    public KeyMoveStateOptions Options { get; }

    /// <summary>The Src prefixed view, as the application sees it, without the injected failures.</summary>
    public IDatabase RawSrc { get; }

    public IDatabase RawDst { get; }

    public IDatabase SrcDb { get; }

    public IDatabase DstDb { get; }

    public SideCapabilities SrcCapabilities { get; }

    public SideCapabilities DstCapabilities { get; }

    public MoveViews Views { get; }

    public MovePlacement Placement { get; }

    public SideConnections Conns { get; }

    /// <summary>The acquisition token as the state field of the Dst, for a claim that keeps its token across runs.</summary>
    public StateAcquisitionTokens Tokens { get; }

    /// <summary>The generation reader of the dedicated connections, with generation changes and unknown reads scripted per side.</summary>
    public ScriptedGenerations Generations { get; }

    public ServerRecordWriter DstState { get; }

    public ServerRecordWriter SrcWriter { get; }

    public ServerRecordWriter DstMaster { get; }

    public InstanceTransitionSequence Sequence { get; }

    public List<(string Kind, string Detail)> Reports { get; } = [];

    public long? ForceInitEpochFloor { get; set; }

    /// <summary>The node's own lease of the group, which a bootstrap borrows when <see cref="KitOptions.NodeLease"/> is set.</summary>
    public LeaderLease? NodeLease { get; }

    /// <summary>The per-group gate a bootstrap shares with the node's driver.</summary>
    public GroupGate Groups { get; } = new();

    /// <summary>The EXEC of every transaction that carried a known script, in order, as <c>side:kind</c>.</summary>
    public List<string> Trace { get; } = [];

    public List<Cut> Cuts { get; } = [];

    /// <summary>Called with <c>side:kind</c> as each transaction with a known script is executed.</summary>
    public Action<string>? OnExec { get; set; }

    /// <summary>Called with the side and the text of each script evaluation; the witness scripts reach it only with <see cref="KitOptions.WitnessHooks"/>.</summary>
    public Action<RecordSide, string>? BeforeScript { get; set; }

    /// <summary>What every consumer read fails with; needs <see cref="KitOptions.WitnessHooks"/>.</summary>
    public Exception? ConsumerReadFault { get; set; }

    /// <summary>Pauses an already queued transaction before it is sent.</summary>
    public Func<string, Task>? BeforeExecAsync { get; set; }

    public Func<Task>? AfterCommitBeginAsync { get; set; }

    public Func<Task>? BeforeDstClaimWatchExecAsync { get; set; }

    public Func<RecordSide, int, long>? WaitAcknowledgments { get; set; }

    /// <summary>Fails the TIME read of a side while it returns true.</summary>
    public Func<RecordSide, bool>? FailTime { get; set; }

    /// <summary>The INFO persistence text a preflight reads through the dedicated connections; needs <see cref="WaitAcknowledgments"/> or <see cref="FailTime"/> to be set.</summary>
    public string? Persistence { get; set; }

    public Func<RecordSide, Role>? ReplicaRole { get; set; }

    /// <summary>Adjusts script TIME at a selected test transaction without adjusting the shared Redis server clock.</summary>
    public Func<string, int>? ScriptTimeOffset { get; set; }

    public RedisKey? WriteDeadlineKey { get; private set; }

    /// <summary>Called with the count of three-field record reads so far, before each one goes through.</summary>
    public Action<int>? OnVerify { get; set; }

    /// <summary>A failure of the unbound CLAIMPEND script call of the Src (it runs outside a transaction): Lost applies it and loses the reply, Down fails it before it is sent.</summary>
    public Cut? SrcPendCut { get; set; }

    public Action<Func<Task>>? DelayPend { get; set; }

    /// <summary>Called before each whole-hash read on the Src (the claim read-back); may throw to make the read fail.</summary>
    public Action? BeforeSrcHashGetAll { get; set; }

    /// <summary>Called before each whole-hash read on the Dst (the claim read of the mirror), to lose a field between a write and its read.</summary>
    public Action? BeforeDstHashGetAll { get; set; }

    /// <summary>Pauses a Dst read before it takes its snapshot.</summary>
    public Func<Task>? BeforeDstHashGetAllAsync { get; set; }

    /// <summary>Runs before every HGETALL with the side and the key it reads.</summary>
    public Action<RecordSide, RedisKey>? BeforeHashGetAllOf { get; set; }

    /// <summary>Runs before every multi-field HMGET with the side, the key and the fields; may throw to make the read fail.</summary>
    public Action<RecordSide, RedisKey, RedisValue[]>? BeforeHashGetOf { get; set; }

    /// <summary>Runs before every single-key GET with the side and the key; may throw to make the read fail.</summary>
    public Action<RecordSide, RedisKey>? BeforeStringGetOf { get; set; }

    /// <summary>How many three-field record reads (the verification of barrier 1 and 2) went through the dedicated connections.</summary>
    public int VerifyReads => Volatile.Read(ref _verifyReads);

    public RedisKey StateKey => Placement.State(Group).Key;

    public RedisKey SrcRecord => Placement.Control(RecordSide.Src, Group)[0].Key;

    public RedisKey DstRecord => Placement.Control(RecordSide.Dst, Group)[0].Key;

    /// <summary>The store of the allowed-keys record on the two servers, as the node wires it.</summary>
    public InstanceAllowedKeyRecords AllowedRecords => new(Placement);

    public static async Task<TwoServerKit> CreateAsync(TwoServerFixture fixture, KitOptions? options = null)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1, TWO_SERVER_SRC and TWO_SERVER_DST to run.");
        var kit = options ?? new KitOptions();
        kit = kit with { Marked = kit.Marked || fixture.Marked };
        Assert.SkipWhen(kit.Marked && !(kit.SrcScripts && kit.DstScripts), "The raise of the mark is a script.");
        var srcText = kit.UseReplicaSrc ? TwoServerFixture.SrcWithReplica : TwoServerFixture.Src;
        Assert.SkipUnless(srcText is not null, "Set MOVE_SIDES_MASTER to run.");
        var src = await ConnectionMultiplexer.ConnectAsync($"{srcText},allowAdmin=true,syncTimeout=10000,asyncTimeout=10000");
        var dst = await ConnectionMultiplexer.ConnectAsync($"{TwoServerFixture.Dst},allowAdmin={kit.DstAllowsAdmin},syncTimeout=10000,asyncTimeout=10000");
        var serverTime = await dst.GetServer(dst.GetEndPoints()[0]).TimeAsync();
        var created = new TwoServerKit(src, dst, kit, new DateTimeOffset(DateTime.SpecifyKind(serverTime, DateTimeKind.Utc)));
        if (kit.Marked)
        {
            // The first read of a generation makes the mark, as a node does before it moves a group.
            (await ((IGenerationSource)created.Generations).ReadPairAsync(CancellationToken.None)).Should().NotBeNull();
        }

        return created;
    }

    public static StateTarget Target(StateRecord from, string state = "S1", string direction = "fwd") =>
        new(state, direction, 0, from.Ep + 1, MoveScripts.NewNonce(), StateRecord.FormatPrev(from.State, from.Direction, from.NPop, from.Ep, from.Id), 2);

    /// <summary>The connections of a node whose destination also lists a primary it cannot reach, which fails the destination check.</summary>
    public SideConnections WithLostDstPrimary()
    {
        var lost = Substitute.For<IServer>();
        lost.EndPoint.Returns(new System.Net.DnsEndPoint("unreachable", 6379));
        var servers = DstMux.GetServers().Append(lost).ToArray();
        var mux = InterceptingProxy.Wrap<IConnectionMultiplexer>(DstMux, (method, _) =>
            method.Name == nameof(IConnectionMultiplexer.GetServers) ? servers : InterceptingProxy.Proceed);
        var dst = InterceptingProxy.Wrap(DstDb, (method, _) =>
            method.Name == "get_Multiplexer" ? mux : InterceptingProxy.Proceed);
        return new SideConnections(SrcDb, dst, Options);
    }

    /// <summary>Makes both servers of a pair with replicas answer as primaries without one; a pair without replicas answers so by itself.</summary>
    public void HideReplicas()
    {
        if (TwoServerFixture.Replicas == "0")
        {
            return;
        }

        ReplicaRole = _ => FakeRoles.Master(0);
        WaitAcknowledgments = (_, _) => 0;
    }

    /// <summary>Gives the server of a side another generation on the server itself, as a role change does, while its process and connections stay.</summary>
    public void ChangeServer(RecordSide side)
    {
        if (Kit.Marked)
        {
            LoseMark(side);
            return;
        }

        (side == RecordSide.Src ? RawSrc : RawDst).Execute("DEBUG", "CHANGE-REPL-ID");
    }

    /// <summary>Drops every key of this kit on one server, as a flush does; the server and its replication history stay the same.</summary>
    public Task FlushAsync(RecordSide side) => DropKeysAsync(side == RecordSide.Src ? SrcMux : DstMux);

    /// <summary>The physical key of the group's allowed-keys record on a side's raw server.</summary>
    public RedisKey AllowedKey(RecordSide side) => Placement.Names(side).AllowedKeys(Group);

    /// <summary>Writes the move's record to both servers, the empty sets by default, as the start does.</summary>
    public async Task WriteAllowedAsync(long moveId = 1, (string Source, string Destination)? keys = null) =>
        (await AllowedRecords.WriteAsync(Group, moveId, keys ?? ("v1:", "v1:"), TestContext.Current.CancellationToken)).Should().BeTrue();

    /// <summary>The record key and checksum a guarded write binds, for the record <see cref="WriteAllowedAsync"/> writes.</summary>
    public (RedisKey Key, string Sum) AllowedBinding(long moveId = 1, (string Source, string Destination)? keys = null) =>
        (AllowedRecords.Key(Group), InstanceAllowedKeys.Checksum(moveId, (keys ?? ("v1:", "v1:")).Source, (keys ?? ("v1:", "v1:")).Destination));

    /// <summary>The stored replica modes over a Dst database.</summary>
    public RedisReplicaModes ModesOn(IDatabase dst, bool scripts = true) => new(dst, Placement.Names(RecordSide.Dst), App, new MoveScripts(dst, scripts, DstCapabilities.Version));

    /// <summary>Plants the Dst claim field a mode is stored for.</summary>
    public async Task<ReplicaModeClaim> ModeClaimAsync(string status = ClaimGrammar.Pending, string token = InstanceRecoveryKit.Token)
    {
        await RawDst.HashSetAsync(Placement.Claim(RecordSide.Dst).Key, "imd:" + Group, $"{status}|{token}|{InstanceMoveClaim.Descriptor}|");
        return new(Group, status, token);
    }

    /// <summary>Plants a stored mode as it is, with no claim.</summary>
    public Task PlantModeAsync(RecordSide side, ReplicaMode mode) =>
        RawDst.StringSetAsync(Placement.Names(RecordSide.Dst).ReplicaMode(App, SideCapabilities.Label(side)), mode == ReplicaMode.Confirmed ? "confirmed" : "unconfirmed");

    /// <summary>The off state, <c>dur=1</c>, with one managed cache, created on the Dst.</summary>
    public async Task<StateRecord> SeedAsync()
    {
        var scripts = new MoveScripts(RawDst, true, DstCapabilities.Version);
        var caches = StateRecord.EncodeCaches(["c1"]);
        var init = await scripts.InitAsync(StateKey, caches, StateRecord.HashOfCaches(caches), 0, 1);
        init.Code.Should().Be(MoveScripts.StateCreated);

        // The start writes the allowed-keys record before the state leaves off; a seeded move has the record of a start that allowed no key. A test that needs other keys, or none, writes or deletes it.
        await WriteAllowedAsync();
        return (await ReadStateAsync())!;
    }

    public async Task<StateRecord?> ReadStateAsync() => StateRecord.Parse(await RawDst.HashGetAllAsync(StateKey, CommandFlags.DemandMaster));

    public async Task<TransitionResult> RunAsync(StateRecord from, StateTarget target, SequenceOptions? options = null)
    {
        var sequence = await ApproveAsync(from, target, options);
        return await Sequence.RunAsync(Group, StateExpectation.Holding(from.Ep, from.Id, 1), target, sequence, CancellationToken.None);
    }

    public async Task<SequenceOptions> ApproveAsync(StateRecord from, StateTarget target, SequenceOptions? options = null)
    {
        options ??= new SequenceOptions();
        if (options.GateApproval is not null || InstanceGateApproval.Transition(target.Prev, target.State, target.Direction, target.NPop) is null)
        {
            return options;
        }

        var generations = await ((IGenerationSource)Generations).ReadPairAsync(TestContext.Current.CancellationToken);
        return generations is { } pair
            ? options with { GateApproval = InstanceGateApproval.ForTarget(Group, from, target, pair, Time.GetUtcNow().AddMinutes(1), Time, TimeSpan.FromSeconds(2)) with { ReadOpenClaims = _ => Task.FromResult(true) } }
            : options;
    }

    public Task<TransitionResult> ResumeAsync(string group, SequenceOptions? options, CancellationToken cancellationToken) =>
        Sequence.ResumeAsync(group, WithGateRecovery(options), cancellationToken);

    public SequenceOptions WithGateRecovery(SequenceOptions? options)
    {
        options ??= new SequenceOptions();
        return options.RecheckInstanceGate is null ? options with { RecheckInstanceGate = RecheckGateAsync } : options;
    }

    public async Task<Dictionary<string, string>> RecordAsync(RecordSide side)
    {
        var db = side == RecordSide.Src ? RawSrc : RawDst;
        var key = side == RecordSide.Src ? SrcRecord : DstRecord;
        return (await db.HashGetAllAsync(key, CommandFlags.DemandMaster)).ToDictionary(e => e.Name.ToString(), e => e.Value.ToString());
    }

    public async ValueTask DisposeAsync()
    {
        await DropKeysAsync(SrcMux);
        await DropKeysAsync(DstMux);
        await SrcMux.DisposeAsync();
        await DstMux.DisposeAsync();
    }

    private static DeferredControlScript? DeferredScript(string method, object?[] args)
    {
        if (method != nameof(ITransaction.ScriptEvaluateAsync) || args is not [string script, RedisKey[] keys, RedisValue[] values, CommandFlags flags])
        {
            return null;
        }

        var bootstrap = script.StartsWith("-- bound publication", StringComparison.Ordinal);
        var admitted = values.Length > MoveScripts.ControlGenerationArgument && script.Contains("wr:admitted-control", StringComparison.Ordinal) &&
            values[MoveScripts.ControlGenerationArgument].ToString().Length != 0;
        var proofIndex = script.StartsWith("-- clear finished", StringComparison.Ordinal) ? values.Length - 1 : -1;
        return bootstrap || admitted || proofIndex >= 0 ? new DeferredControlScript(script, keys, values, flags, bootstrap, proofIndex) : null;
    }

    private static SideCapabilities CapabilitiesOf(ConnectionMultiplexer mux, bool scripts)
    {
        var endpoint = mux.GetEndPoints()[0];
        var replicated = TwoServerFixture.Replicas != "0";
        var master = new MasterCapabilities(endpoint, mux.GetServer(endpoint).Version, scripts, true, true, replicated, null, "noeviction") { ScriptAtomic = scripts };
        return new SideCapabilities([master], ScanMode.PerShard, false, [], []);
    }

    private static GroupRegistration TestRegistration(KitOptions kit, string group, ConnectionMultiplexer dst) => new(
        group,
        true,
        true,
        ["c1"],
        InstanceMove: true,
        SrcPromotionTargets: kit.NodeListRegistered ? TestNodeList(kit.SrcEnrollmentReplicas ?? kit.ExpectedReplicas) : null,
        DstPromotionTargets: DstTargets(kit, dst));

    // A primary promoted from the registered nodes is still listed among them.
    private static System.Net.DnsEndPoint[]? DstTargets(KitOptions kit, ConnectionMultiplexer dst)
    {
        var targets = kit.NodeListRegistered ? TestNodeList(kit.DstEnrollmentReplicas ?? kit.ExpectedReplicas) : null;
        if (!kit.DstPrimaryRegistered)
        {
            return targets;
        }

        var primary = dst.GetEndPoints()[0] switch
        {
            System.Net.IPEndPoint ip => new System.Net.DnsEndPoint(ip.Address.ToString(), ip.Port),
            var endpoint => (System.Net.DnsEndPoint)endpoint,
        };
        return [.. targets ?? [], primary];
    }

    private static System.Net.DnsEndPoint[]? TestNodeList(int? count) => count is { } replicas
        ? [.. Enumerable.Range(6380, replicas).Select(port => new System.Net.DnsEndPoint("r", port))]
        : null;

    // The name of a script does not depend on what it checks its generation with.
    private static string PlainOf(string script) => script == MoveScripts.MarkedFenceExitScript ? MoveScripts.FenceExitScript : script;

    private static string KindOf(string script) => script switch
    {
        _ when script.StartsWith("-- drop pending", StringComparison.Ordinal) => "DROP",
        _ when script.StartsWith("-- clear finished", StringComparison.Ordinal) || script == MoveScripts.MarkedClearFinishedControlScript => "CLEAR",
        _ when script.Contains("ARGV[14]", StringComparison.Ordinal) => "TRANSIT",
        _ when script.Contains("'pst'", StringComparison.Ordinal) => "CTLSYNC",
        _ when script.Contains("'rel'", StringComparison.Ordinal) => "DURABLE",
        _ when script.Contains("'cmt'", StringComparison.Ordinal) => "CMT",
        _ when script.Contains("'dur', '1'", StringComparison.Ordinal) => "CTLCOMMIT",
        _ when script.StartsWith("-- instance enrollment", StringComparison.Ordinal) => "ENROLLMENT",
        _ => "claim",
    };

    private static string StateWriteKind(HashEntry[] entries)
    {
        var durable = entries.FirstOrDefault(entry => entry.Name == StateFields.Durable).Value;
        return (string?)durable switch
        {
            "0" => "TRANSIT",
            "1" => "DURABLE",
            _ => string.Empty,
        };
    }

    private static async Task<bool> LostReplyAsync(ITransaction real)
    {
        await real.ExecuteAsync(CommandFlags.DemandMaster | CommandFlags.NoRedirect);
        throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "the reply was lost", null, CommandStatus.Sent);
    }

    private static async Task<bool> DeliverAsync(ITransaction transaction, CommandFlags flags, Task ready)
    {
        await ready;
        return await transaction.ExecuteAsync(flags);
    }

    private static async Task<HashEntry[]> ReadAfterAsync(IDatabase database, RedisKey key, CommandFlags flags, Task ready)
    {
        await ready;
        return await database.HashGetAllAsync(key, flags);
    }

    private static async Task<RedisResult> LostScriptAsync(IDatabase real, string script, RedisKey[] keys, RedisValue[] values, CommandFlags flags)
    {
        await real.ScriptEvaluateAsync(script, keys, values, flags);
        throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "the reply was lost", null, CommandStatus.Sent);
    }

    // What a promoted server without the last writes shows: the next raise makes a new id there.
    private void LoseMark(RecordSide side) => (side == RecordSide.Src ? RawSrc : RawDst).KeyDelete(Placement.Marks!.Key);

    private async Task DropKeysAsync(ConnectionMultiplexer mux)
    {
        foreach (var endpoint in mux.GetEndPoints())
        {
            var server = mux.GetServer(endpoint);
            if (server.IsReplica)
            {
                continue;
            }

            await foreach (var key in server.KeysAsync(pattern: $"*{_id}*"))
            {
                await mux.GetDatabase().KeyDeleteAsync(key);
            }
        }
    }

    private ServerRecordWriter Writer(IDatabase db, RedisKey owner, SideCapabilities caps, string side, bool replicaFree, Func<LeaseFence, Task<bool>>? holdsFence) =>
        new(
            Barrier(db, owner, side == SideCapabilities.Label(RecordSide.Src) ? RecordSide.Src : RecordSide.Dst, replicaFree),
            caps,
            side,
            key => db.HashGetAllAsync(key, CommandFlags.DemandMaster),
            holdsFence);

    private ServerBarrier Barrier(IDatabase db, RedisKey owner, RecordSide side, bool replicaFree)
    {
        var limits = (Kit.BarrierRetries, Timeout: TimeSpan.FromSeconds(2));
        if (!Kit.StoredModes)
        {
            return new ServerBarrier(db, owner, Time, replicaFree, Placement.Marks?.Key) { Retries = limits.BarrierRetries, Timeout = limits.Timeout };
        }

        var rules = new ReplicaRules(ModesOn(DstDb), _ => false);
        return new ServerBarrier(db, owner, Time, () => rules.OfAsync(side), Placement.Marks?.Key) { Retries = limits.BarrierRetries, Timeout = limits.Timeout };
    }

    private async Task<InstanceGateDecision> RecheckGateAsync(string group, StateRecord pending, CancellationToken cancellationToken)
    {
        var generations = await ((IGenerationSource)Generations).ReadPairAsync(cancellationToken);
        return generations is { } pair
            ? new InstanceGateDecision([], InstanceGateApproval.ForPending(group, pending, pair, Time.GetUtcNow().AddMinutes(1), Time, TimeSpan.FromSeconds(2)) with { ReadOpenClaims = _ => Task.FromResult(true) })
            : new InstanceGateDecision([new GateFailure("test.generation", "unavailable")]);
    }

    private async Task<bool> Lease(LeaseFence fence) => await RawDst.StringGetAsync(fence.Key, CommandFlags.DemandMaster) == fence.Token;

    // A database whose transactions pass through the cuts: a cut of mode Down makes the transaction's conditions fail (nothing applied); Lost applies it and loses the reply.
    private IDatabase Intercepted(IDatabase real, RecordSide side) =>
        InterceptingProxy.Wrap(real, (method, args) =>
        {
            ObserveRead(method.Name, args, side);
            if (side == RecordSide.Dst && method.Name == nameof(IDatabase.HashGetAllAsync) &&
                BeforeDstHashGetAllAsync is { } before && args is [RedisKey key, CommandFlags flags])
            {
                return ReadAfterAsync(real, key, flags, before());
            }

            if (method.Name == "get_Multiplexer" && (WaitAcknowledgments is not null || FailTime is not null))
            {
                return WithReplicaProof(real.Multiplexer, side, Kit.ExpectedReplicas ?? 0);
            }

            if (method.Name == nameof(IDatabase.StringSetAsync) && args[0] is RedisKey deadlineKey &&
                deadlineKey.ToString().StartsWith(StateKey.ToString() + ":write-deadline:", StringComparison.Ordinal))
            {
                WriteDeadlineKey = deadlineKey;
            }

            if (method.Name == nameof(IDatabase.StreamConsumerInfoAsync) && ConsumerReadFault is { } fault)
            {
                return Task.FromException<StreamConsumerInfo[]>(fault);
            }

            if (method.Name == nameof(IDatabase.ScriptEvaluateAsync))
            {
                if (BeforeScript is { } beforeScript && args is [string evaluated, ..])
                {
                    beforeScript(side, PlainOf(evaluated));
                }

                return InterceptPend(real, args, side);
            }

            return method.Name == nameof(IDatabase.CreateTransaction) ? Transaction(real.CreateTransaction(), side) : InterceptingProxy.Proceed;
        });

    private IConnectionMultiplexer WithReplicaProof(IConnectionMultiplexer real, RecordSide side, int replicas) =>
        InterceptingProxy.Wrap(real, (method, args) =>
            WaitAcknowledgments is null && FailTime is null ? InterceptingProxy.Proceed : method.Name switch
            {
                nameof(IConnectionMultiplexer.GetServer) when args[0] is System.Net.EndPoint endpoint => WithServerProof(real.GetServer(endpoint), side, replicas),
                nameof(IConnectionMultiplexer.GetServers) => real.GetServers().Select(server => WithServerProof(server, side, replicas)).ToArray(),
                _ => InterceptingProxy.Proceed,
            });

    private IServer WithServerProof(IServer real, RecordSide side, int replicas) =>
        InterceptingProxy.Wrap(real, (method, args) => method.Name switch
        {
            nameof(IServer.TimeAsync) when FailTime?.Invoke(side) == true =>
                Task.FromException<DateTime>(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "TIME failed", null, CommandStatus.Sent)),
            nameof(IServer.InfoRawAsync) when args[0] is RedisValue section && section == "persistence" && Persistence is { } text =>
                Task.FromResult<string?>(text),
            nameof(IServer.RoleAsync) when WaitAcknowledgments is not null => Task.FromResult(ReplicaRole?.Invoke(side) ?? FakeRoles.Master(replicas)),
            nameof(IServer.ExecuteAsync) when args is ["WAIT", object[] wait] && WaitAcknowledgments is { } acknowledge =>
                Task.FromResult(RedisResult.Create(acknowledge(side, (int)wait[0]))),
            _ => InterceptingProxy.Proceed,
        });

    private object InterceptPend(IDatabase real, object?[] args, RecordSide side)
    {
        if (DelayPend is { } delay && args is [string pending, RedisKey[] pendingKeys, RedisValue[] pendingValues, CommandFlags pendingFlags] && pending == ClaimScripts.Pend)
        {
            DelayPend = null;
            delay(() => real.ScriptEvaluateAsync(pending, pendingKeys, pendingValues, pendingFlags));
            return Task.FromException<RedisResult>(new TimeoutException("PEND has not reached the primary"));
        }

        if (args is not [string script, RedisKey[] keys, RedisValue[] values, CommandFlags flags]
            || script != ClaimScripts.Pend || SrcPendCut is not { } pend || pend.Side != side || !pend.Take())
        {
            return InterceptingProxy.Proceed;
        }

        return pend.Mode == CutMode.Lost
            ? LostScriptAsync(real, script, keys, values, flags)
            : Task.FromException<RedisResult>(new RedisConnectionException(ConnectionFailureType.UnableToConnect, CommandFlags.None, "No connection is active/available to service this operation", null, CommandStatus.WaitingToBeSent));
    }

    private void ObserveRead(string method, object?[] args, RecordSide side)
    {
        if (method == nameof(IDatabase.HashGetAsync) && args.Length > 1 && args[1] is RedisValue[] { Length: 3 })
        {
            var reads = Interlocked.Increment(ref _verifyReads);
            OnVerify?.Invoke(reads);
        }

        if (method == nameof(IDatabase.HashGetAsync) && args is [RedisKey read, RedisValue[] fields, ..])
        {
            BeforeHashGetOf?.Invoke(side, read, fields);
        }

        if (method == nameof(IDatabase.StringGetAsync) && args is [RedisKey got, ..])
        {
            BeforeStringGetOf?.Invoke(side, got);
        }

        if (method != nameof(IDatabase.HashGetAllAsync))
        {
            return;
        }

        if (args is [RedisKey key, ..])
        {
            BeforeHashGetAllOf?.Invoke(side, key);
        }

        var onRead = side == RecordSide.Src ? BeforeSrcHashGetAll : BeforeDstHashGetAll;
        onRead?.Invoke();
    }

    private string KindOfQueuedCommand(string method, object?[] args, RecordSide side) => (method, args) switch
    {
        (nameof(ITransaction.ScriptEvaluateAsync), [string script, ..]) => KindOfTimedScript(script, args, side),
        (nameof(ITransaction.KeyDeleteAsync), [RedisKey key, ..]) when BeforeExecAsync is not null && key == SrcRecord => "clear",
        (nameof(ITransaction.HashSetAsync), [_, HashEntry[] fields, _]) when BeforeExecAsync is not null && fields.Any(field => field.Name == StateFields.RecordNPop) => "ctlsync",
        (nameof(ITransaction.HashSetAsync), [_, RedisValue field, ..]) when AfterCommitBeginAsync is not null && field == StateFields.CommitBegun => "cmt",
        (nameof(ITransaction.HashSetAsync), [RedisKey key, HashEntry[] entries, _]) when BeforeExecAsync is not null && key == StateKey => StateWriteKind(entries),
        _ => string.Empty,
    };

    private string KindOfTimedScript(string script, object?[] args, RecordSide side)
    {
        var kind = KindOf(script);
        var offset = ScriptTimeOffset?.Invoke($"{side}:{kind}".ToLowerInvariant()) ?? 0;
        if (offset != 0)
        {
            args[0] = script.Replace("now[1] * 1000", string.Create(System.Globalization.CultureInfo.InvariantCulture, $"now[1] * 1000 + {offset}"), StringComparison.Ordinal);
        }

        return kind;
    }

    private async Task<RecoveryWatchConnection> OpenRecoveryWatchAsync(RecordSide side, EndPoint endpoint, CancellationToken cancellationToken)
    {
        var config = ConfigurationOptions.Parse((side == RecordSide.Src ? SrcMux : DstMux).Configuration);
        var connection = await RecoveryWatchConnection.OpenAsync(config, endpoint, cancellationToken);
        var server = WaitAcknowledgments is null ? connection.Server : WithServerProof(connection.Server, side, Kit.ExpectedReplicas ?? 0);
        var publishing = false;
        connection.Server = InterceptingProxy.Wrap(server, (method, args) => (method.Name, args) switch
        {
            (nameof(IServer.ExecuteAsync), [int db, "WATCH", ICollection<object> keys, CommandFlags flags]) when keys.Count == 3 && BeforeExecAsync is { } before =>
                WatchPublicationAsync(db, keys, flags, before("dst:watch")),
            (nameof(IServer.ExecuteAsync), [_, "WATCH", ICollection<object> keys, _]) => ObserveWatch(keys),
            (nameof(IServer.ExecuteAsync), [int db, "EXEC", ICollection<object> arguments, CommandFlags flags]) when publishing && BeforeExecAsync is { } before =>
                ExecutePublicationAsync(db, arguments, flags, before("dst:durable")),
            (nameof(IServer.ExecuteAsync), [int db, "INFO", ICollection<object> arguments, CommandFlags flags]) =>
                ReadControlGenerationAsync(() => server.ExecuteAsync(db, "INFO", arguments, flags), dispatch: !publishing),
            (nameof(IServer.ExecuteAsync), ["INFO", object[] arguments]) =>
                ReadControlGenerationAsync(() => server.ExecuteAsync("INFO", arguments), dispatch: false),
            _ => InterceptingProxy.Proceed,
        });
        return connection;

        object ObserveWatch(ICollection<object> keys)
        {
            publishing = keys.Count == 3;
            return InterceptingProxy.Proceed;
        }

        async Task<RedisResult> WatchPublicationAsync(int db, ICollection<object> keys, CommandFlags flags, Task ready)
        {
            publishing = true;
            await ready;
            return await server.ExecuteAsync(db, "WATCH", keys, flags);
        }

        async Task<RedisResult> ExecutePublicationAsync(int db, ICollection<object> arguments, CommandFlags flags, Task ready)
        {
            await ready;
            return await server.ExecuteAsync(db, "EXEC", arguments, flags);
        }

        async Task<RedisResult> ReadControlGenerationAsync(Func<Task<RedisResult>> read, bool dispatch)
        {
            if (dispatch && BeforeExecAsync is { } before)
            {
                await before(side == RecordSide.Src ? "src:ctlsync" : "dst:ctlsync");
            }

            var reply = await read();
            if ((string?)reply is not { } info || RedisGenerationInfo.Parse(info) is not { } actual)
            {
                return reply;
            }

            var projected = Generations.Shifted(side, new ConnectionProof(0, actual.RunId, actual.ReplicationId));
            return RedisResult.Create((RedisValue)info.Replace("run_id:" + actual.RunId, "run_id:" + projected.RunId, StringComparison.Ordinal));
        }
    }

    private ITransaction Transaction(ITransaction real, RecordSide side)
    {
        var target = side == RecordSide.Dst && BeforeDstClaimWatchExecAsync is not null ? WatchClaimTransaction(real) : real;
        var kind = string.Empty;
        DeferredControlScript? admitted = null;
        return InterceptingProxy.Wrap(target, (method, args) =>
        {
            if (kind.Length == 0)
            {
                kind = KindOfQueuedCommand(method.Name, args, side);
            }

            if (DeferredScript(method.Name, args) is { } control)
            {
                admitted = control;
                return control.Reply.Task;
            }

            if (method.Name != nameof(ITransaction.ExecuteAsync) || args[0] is not CommandFlags flags || kind.Length == 0)
            {
                return InterceptingProxy.Proceed;
            }

            var step = $"{side}:{kind}".ToLowerInvariant();
            lock (_traceLock)
            {
                Trace.Add(step);
            }

            OnExec?.Invoke(step);

            var cut = Cuts.FirstOrDefault(c => c.Side == side && c.Kind == kind && c.Take());
            if (admitted is not null && cut is null)
            {
                return DeliverControlScriptAsync(target, flags, side, step, admitted);
            }

            admitted?.Queue(target, Generations, side);
            return DeliverOrdinary(target, flags, step, cut?.Mode);
        });
    }

    private ITransaction WatchClaimTransaction(ITransaction real)
    {
        var claimWrite = false;
        return InterceptingProxy.Wrap(real, (method, args) =>
        {
            if (method.Name == nameof(ITransaction.HashSetAsync) && args[0] is RedisKey key && key == Placement.Claim(RecordSide.Dst).Key)
            {
                claimWrite = true;
            }

            return method.Name == nameof(ITransaction.ExecuteAsync) && claimWrite && BeforeDstClaimWatchExecAsync is { } watch
                ? DeliverAsync(real, (CommandFlags)args[0]!, watch()) : InterceptingProxy.Proceed;
        });
    }

    private object DeliverOrdinary(ITransaction real, CommandFlags flags, string step, CutMode? mode)
    {
        switch (mode)
        {
            case CutMode.Down:
                real.AddCondition(Condition.KeyExists("key-move-cut-never-exists"));
                return InterceptingProxy.Proceed;
            case CutMode.Lost:
                return LostReplyAsync(real);
            case CutMode.Unsent:
                return Task.FromException<bool>(new RedisConnectionException(ConnectionFailureType.UnableToConnect, CommandFlags.None, "No connection is active/available to service this operation", null, CommandStatus.WaitingToBeSent));
            case null when step == "dst:cmt" && AfterCommitBeginAsync is { } observeMarker:
                return DeliverCommitBeginAsync(real, flags, step, observeMarker);
            default:
                return BeforeExecAsync is { } before ? DeliverAsync(real, flags, before(step)) : InterceptingProxy.Proceed;
        }
    }

    private async Task<bool> DeliverCommitBeginAsync(ITransaction transaction, CommandFlags flags, string step, Func<Task> observe)
    {
        var applied = BeforeExecAsync is { } before
            ? await DeliverAsync(transaction, flags, before(step))
            : await transaction.ExecuteAsync(flags);
        if (applied)
        {
            await observe();
        }

        return applied;
    }

    private async Task<bool> DeliverControlScriptAsync(ITransaction real, CommandFlags flags, RecordSide side, string step, DeferredControlScript admitted)
    {
        if (BeforeExecAsync is { } before)
        {
            await before(step);
        }

        admitted.Queue(real, Generations, side);
        return await real.ExecuteAsync(flags);
    }

    /// <summary>The kinds are TRANSIT, CTLSYNC, CMT, CTLCOMMIT, DURABLE, DROP and claim; <paramref name="times"/> of -1 cuts every one after the first <paramref name="skip"/> that pass.</summary>
    internal sealed class Cut(RecordSide side, string kind, CutMode mode, int times = -1, int skip = 0)
    {
        private readonly Lock _gate = new();
        private int _left = times;
        private int _skip = skip;

        public RecordSide Side { get; } = side;

        public string Kind { get; } = kind;

        public CutMode Mode { get; } = mode;

        public int Fired { get; private set; }

        public bool Take()
        {
            lock (_gate)
            {
                if (_left == 0)
                {
                    return false;
                }

                if (_skip > 0)
                {
                    _skip--;
                    return false;
                }

                if (_left > 0)
                {
                    _left--;
                }

                Fired++;
                return true;
            }
        }

        public void Lift()
        {
            lock (_gate)
            {
                _left = 0;
            }
        }
    }

    internal sealed record KitOptions(
        bool SrcScripts = true,
        bool DstScripts = true,
        bool SrcReplicaFree = true,
        bool DstReplicaFree = true,
        int BarrierRetries = 1,
        int? ExpectedReplicas = null,
        bool UseReplicaSrc = false,
        bool DstAllowsAdmin = true,
        bool RegisteredForInstanceMove = true,
        int? SrcEnrollmentReplicas = null,
        int? DstEnrollmentReplicas = null,
        bool DstPrimaryRegistered = false,
        bool DstPrefixed = false,
        bool NodeLease = false,
        bool WitnessHooks = false,
        bool NodeListRegistered = true,
        bool StoredModes = false,
        int? SrcExpectedReplicas = null,
        int? DstExpectedReplicas = null,
        bool Marked = false);


    private sealed record DeferredControlScript(string Script, RedisKey[] Keys, RedisValue[] Values, CommandFlags Flags, bool Bootstrap, int ProofIndex = -1)
    {
        public TaskCompletionSource<RedisResult> Reply { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Queue(ITransaction real, ScriptedGenerations generations, RecordSide side)
        {
            var values = (RedisValue[])Values.Clone();
            var index = ProofIndex >= 0 ? ProofIndex : GenerationArgument();
            values[index] = generations.ScriptControlProof(side, values[index].ToString());
            _ = ObserveAsync(real.ScriptEvaluateAsync(Script, Keys, values, Flags));
        }

        private int GenerationArgument() => Bootstrap ? MoveScripts.DurableGenerationArgument : MoveScripts.ControlGenerationArgument;

        private async Task ObserveAsync(Task<RedisResult> reply)
        {
            try
            {
                Reply.SetResult(await reply);
            }
            catch (Exception ex)
            {
                Reply.SetException(ex);
            }
        }
    }
}
