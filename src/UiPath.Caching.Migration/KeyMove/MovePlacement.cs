namespace UiPath.Caching.Migration.KeyMove;

internal sealed class MovePlacement(MoveViews views, string app, string libraryPrefix, SideCapabilities src, SideCapabilities dst, bool dstCluster, bool srcCluster = false)
{
    private readonly MoveKeyNames _src = new(views.SourcePrefix, libraryPrefix, srcCluster || src.SlotEnforced);
    private readonly MoveKeyNames _dst = new(views.DestinationPrefix, libraryPrefix, dstCluster || dst.SlotEnforced);

    public string App { get; } = app;

    /// <summary>Follows the mode of the node, which can change while it runs.</summary>
    public EvidenceGenerations? Evidence { private get; init; }

    /// <summary>The marks that stand for the replication ids of both sides; null asks the servers for them.</summary>
    public MoveMarks? Marks
    {
        get => Evidence is { } evidence ? evidence.Marks : field;
        init;
    }

    public MoveKeyNames Names(RecordSide side) => side == RecordSide.Src ? _src : _dst;

    public (IDatabase Db, RedisKey Key) State(string group) => (views.Destination, _dst.State(group));

    public (IDatabase Db, RedisKey Key) Lead(string group) => (views.Destination, _dst.Lead(group));

    public LeaderLease CreateLeaderLease(string group, KeyMoveStateOptions options, TimeProvider time)
    {
        var (database, key) = Lead(group);
        return new LeaderLease(dst.MoveScriptsOn(database, SideCapabilities.Label(RecordSide.Dst)), key, options, time);
    }

    public (IDatabase Db, RedisKey Key) Claim(RecordSide side) => (Database(side), Names(side).Claim(App));

    public IReadOnlyList<(int Slot, RedisKey Key)> Control(RecordSide side, string group) => Names(side).ControlRecords(group);

    public RedisKey ForwardFence(string standardKey) => _dst.InstanceFence(RecordSide.Dst, standardKey);

    public RedisKey ReverseFence(string inPlaceKey) => _src.ReverseFence(inPlaceKey);

    public InstanceWitness Witnesses(IGenerationSource generations, TimeProvider time, Action<string, string, RecordSide>? reportRolled = null, ILogger? logger = null) =>
        new(this, WitnessScripts, generations, time, reportRolled, logger: logger);

    public ContractJournal Contracts(SideCapabilities source, SideCapabilities destination, TimeProvider? time = null)
    {
        var scriptsOnSource = source.UseScripts("src");
        var scriptsOnDestination = destination.UseScripts("dst");
        return new ContractJournal(OnSide, time);

        (IDatabase Database, MoveScripts Scripts, MoveKeyNames Names) OnSide(RecordSide side)
        {
            var database = Database(side);
            var (scripted, version) = side == RecordSide.Src ? (scriptsOnSource, source.Version) : (scriptsOnDestination, destination.Version);
            return (database, new MoveScripts(database, scripted, version, allowFallback: false), Names(side));
        }
    }

    public IDatabase Adverts(RecordSide side) => Database(side);

    /// <summary>The optional replica wait of a promotion: WAIT 1 on each side whose probe proved WAIT, nothing on the others; null when neither did.</summary>
    public Func<RecordSide, RedisKey, CancellationToken, Task>? ReplicaWait(TimeSpan timeout)
    {
        if (!src.Wait && !dst.Wait)
        {
            return null;
        }

        var milliseconds = Math.Clamp((long)Math.Ceiling(timeout.TotalMilliseconds), 1, MoveScripts.MaxReplicaWaitMilliseconds);
        return WaitAsync;

        Task WaitAsync(RecordSide side, RedisKey key, CancellationToken cancellationToken)
        {
            var proven = side == RecordSide.Src ? src.Wait : dst.Wait;
            return proven ? WitnessScripts(side).ReplicaWaitAsync(key, milliseconds).WaitAsync(cancellationToken) : Task.CompletedTask;
        }
    }

    /// <summary>The replica wait of a durable write, on the views' own connections.</summary>
    public InstanceDurableWait DurableWait(InstanceDurableWaitOptions options, TimeProvider time) => DurableWait(options, time, WitnessScripts, views.Changes);

    /// <summary>The replica wait of a durable write, sent with <paramref name="scripts"/>: the connection of the effect, whose reconnects <paramref name="changes"/> counts. A side whose probe could not write never confirms.</summary>
    public InstanceDurableWait DurableWait(InstanceDurableWaitOptions options, TimeProvider time, Func<RecordSide, MoveScripts> scripts, ConnectionChanges changes)
    {
        options.Validate();
        Func<RedisKey, long, Task<bool>>? srcWait = src.WaitAsked ? (key, milliseconds) => scripts(RecordSide.Src).ReplicaWaitAsync(key, milliseconds) : null;
        Func<RedisKey, long, Task<bool>>? dstWait = dst.WaitAsked ? (key, milliseconds) => scripts(RecordSide.Dst).ReplicaWaitAsync(key, milliseconds) : null;
        var wait = new InstanceDurableWait(side => side == RecordSide.Src ? srcWait : dstWait, changes, options, time);

        // A side that was asked and did not confirm starts stopped, so a later write or probe tries it again.
        if (!src.Wait)
        {
            wait.Stop(RecordSide.Src);
        }

        if (!dst.Wait)
        {
            wait.Stop(RecordSide.Dst);
        }

        return wait;
    }

    internal MoveScripts WitnessScripts(RecordSide side) =>
        (side == RecordSide.Src ? src : dst).MoveScriptsOn(Database(side), SideCapabilities.Label(side));

    internal IDatabase Database(RecordSide side) => side == RecordSide.Src ? views.SourcePrefixed : views.Destination;
}
