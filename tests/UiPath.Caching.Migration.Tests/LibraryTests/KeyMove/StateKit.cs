using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// One test's connection, names, state store, transition sequence and group; the group's keys are deleted on dispose.
internal sealed class StateKit : IAsyncDisposable
{
    public const string Library = "lib:";

    private readonly bool _ownsConnection;
    private readonly ConnectionMultiplexer? _marking;

    private StateKit(ConnectionMultiplexer mux, MoveKeyNames names, KeyMoveStateOptions options, bool useScripts, Version version, string prefix, string? group = null, ConnectionMultiplexer? marking = null)
    {
        Mux = mux;
        Db = mux.GetDatabase();
        Names = names;
        Options = options;
        _ownsConnection = group is null;
        Group = group ?? "g" + Guid.NewGuid().ToString("N")[..12];
        var database = mux.GetDatabase();
        ControlDb = Prefixed(database, prefix);
        _marking = marking;
        Scripts = new MoveScripts(ControlDb, useScripts, version);
        Real = new MultiplexerTopology(mux, prefix, useScripts, version, options.ExpectedReplicasPerMaster, barrierWait: options.BarrierWait);
        Topology = new HookedTopology(Real);
        Sampler = new ControlSampler(ControlDb, names, Topology);
        Store = new StateStore(ControlDb, names, Scripts, Sampler, Time);
        Marks = marking is null ? null : new MoveMarks(_ => Prefixed(marking.GetDatabase(), prefix), names.Mark, "n1", Time);
        Sequence = new TransitionSequence(Topology, names, options, Time, Report, Marks);
        Records = new ControlRecordReader(ControlDb, names);
        Recovery = new StateRecovery(Store, Store, Records, Sequence, Time);
        Upkeep = new ControlUpkeep(Records, Sequence, Store, options, Time, Report);
        Preflight = new PreflightChecker(Topology, options);
        Ledger = new BarrierLedger(options, Time);
    }

    public ConnectionMultiplexer Mux { get; }

    public MoveKeyNames Names { get; }

    public KeyMoveStateOptions Options { get; }

    public string Group { get; }

    public IDatabase Db { get; }

    public IDatabase ControlDb { get; }

    public MoveScripts Scripts { get; }

    public MultiplexerTopology Real { get; }

    public HookedTopology Topology { get; }

    public ControlSampler Sampler { get; }

    public StateStore Store { get; }

    public ControlRecordReader Records { get; }

    public StateRecovery Recovery { get; }

    public ControlUpkeep Upkeep { get; }

    public PreflightChecker Preflight { get; }

    public BarrierLedger Ledger { get; }

    // Null when the kit proves its writes by the replication id.
    public MoveMarks? Marks { get; }

    public ManualTimeProvider Time { get; } = new(DateTimeOffset.UnixEpoch);

    public TransitionSequence Sequence { get; }

    public List<(string Kind, string Detail)> Reports { get; } = [];

    public Action<string, string>? OnReport { get; set; }

    public RedisKey StateKey => Names.State(Group);

    public static async Task<StateKit> StandaloneAsync(RedisContainerFixture fixture, bool useScripts, KeyMoveStateOptions? options = null, string prefix = "", string? connectionString = null, bool marked = false)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var mux = await SettledConnections.ConnectAsync(connectionString ?? fixture.ConnectionString);
        var marking = await MarkingAsync(connectionString ?? fixture.ConnectionString, marked);
        return await StartedAsync(new StateKit(mux, new MoveKeyNames(prefix, Library, cluster: false), options ?? new KeyMoveStateOptions { ExpectedReplicasPerMaster = 0 }, useScripts, fixture.ServerVersion, prefix, marking: marking));
    }

    /// <summary>The in-place move of a group over the source of a two-server kit, with its state and control records under the connection's key prefix, as the application's node keeps them.</summary>
    public static StateKit OverSource(TwoServerKit two) =>
        new(two.SrcMux, two.Placement.Names(RecordSide.Src), new KeyMoveStateOptions { ExpectedReplicasPerMaster = 0, EvictionPolicy = "noeviction" }, true, two.SrcCapabilities.Version, two.SrcPrefix, two.Group);

    public static async Task<StateKit> ClusterAsync(bool useScripts, KeyMoveStateOptions? options = null, string prefix = "", bool marked = false)
    {
        var connectionString = Environment.GetEnvironmentVariable("REDIS_CLUSTER_CONNECTION_STRING");
        Assert.SkipUnless(!string.IsNullOrWhiteSpace(connectionString), "Set REDIS_CLUSTER_CONNECTION_STRING to a Redis Cluster to run.");
        var mux = await SettledConnections.ConnectAsync(connectionString!);
        var version = mux.GetServers().Min(s => s.Version)!;
        return await StartedAsync(new StateKit(mux, new MoveKeyNames(prefix, Library, cluster: true), options ?? new KeyMoveStateOptions(), useScripts, version, prefix, marking: await MarkingAsync(connectionString!, marked)));
    }

    // The target of a transition from the stored state: state, direction, nPop and one more epoch under a fresh id.
    public static StateTarget TargetFrom(StateRecord from, string state, string direction, int nPop) =>
        new(state, direction, nPop, from.Ep + 1, MoveScripts.NewNonce(), StateRecord.FormatPrev(from.State, from.Direction, from.NPop, from.Ep, from.Id), 1);

    public static StateExpectation Expecting(StateRecord from) => StateExpectation.Holding(from.Ep, from.Id, 1);

    // Writes the off state with a durable identity, as Init does, and returns it.
    public async Task<StateRecord> InitAsync(params string[] caches)
    {
        (await Store.InitAsync(Group, caches, CancellationToken.None)).Code.Should().Be(MoveScripts.StateCreated);
        return (await Store.ReadAsync(Group, CancellationToken.None))!;
    }

    public async Task<HashEntry[]> ControlAsync(int slot) => await ControlDb.HashGetAllAsync(Names.Control(Group, slot));

    public async ValueTask DisposeAsync()
    {
        try
        {
            await ControlDb.KeyDeleteAsync([StateKey, .. Marks is null ? Array.Empty<RedisKey>() : [Names.Mark]]);
            foreach (var chunk in Names.ControlRecords(Group).Chunk(512))
            {
                await Task.WhenAll(chunk.Select(r => ControlDb.KeyDeleteAsync(r.Key)));
            }
        }
        finally
        {
            if (_ownsConnection)
            {
                await Mux.DisposeAsync();
            }

            if (_marking is not null)
            {
                await _marking.DisposeAsync();
            }
        }
    }

    private static IDatabase Prefixed(IDatabase database, string prefix) =>
        prefix.Length == 0 ? database : StackExchange.Redis.KeyspaceIsolation.DatabaseExtensions.WithKeyPrefix(database, prefix);

    // The marks are raised on a connection that may send INFO, as on the claim connection of a node.
    private static async Task<ConnectionMultiplexer?> MarkingAsync(string connectionString, bool marked) =>
        marked ? await ConnectionMultiplexer.ConnectAsync(connectionString + ",allowAdmin=true") : null;

    // The first read of a generation makes the mark, as a node does before it moves a group.
    private static async Task<StateKit> StartedAsync(StateKit kit)
    {
        if (kit.Marks is { } marks)
        {
            (await marks.Generations.ReadAsync(RecordSide.Dst, CancellationToken.None)).Should().NotBeNull();
        }

        return kit;
    }

    private void Report(string kind, string detail)
    {
        Reports.Add((kind, detail));
        OnReport?.Invoke(kind, detail);
    }

}
