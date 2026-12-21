namespace UiPath.Caching.Migration.KeyMove;

internal sealed class MovePlacement(MoveViews views, string app, string libraryPrefix, SideCapabilities src, SideCapabilities dst, bool dstCluster, bool srcCluster = false)
{
    private readonly MoveKeyNames _src = new(views.SourcePrefix, libraryPrefix, srcCluster || src.SlotEnforced);
    private readonly MoveKeyNames _dst = new(views.DestinationPrefix, libraryPrefix, dstCluster || dst.SlotEnforced);

    public string App { get; } = app;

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

    /// <summary>The replica wait of a durable write: a side whose probe did not prove WAIT never confirms.</summary>
    public InstanceDurableWait DurableWait(InstanceDurableWaitOptions options, TimeProvider time) => DurableWait(options, time, WitnessScripts, views.Changes);

    /// <summary>The replica wait of a durable write, sent with <paramref name="scripts"/>: the connection of the effect, whose reconnects <paramref name="changes"/> counts.</summary>
    public InstanceDurableWait DurableWait(InstanceDurableWaitOptions options, TimeProvider time, Func<RecordSide, MoveScripts> scripts, ConnectionChanges changes)
    {
        options.Validate();
        Func<RedisKey, long, Task<bool>>? srcWait = src.Wait ? (key, milliseconds) => scripts(RecordSide.Src).ReplicaWaitAsync(key, milliseconds) : null;
        Func<RedisKey, long, Task<bool>>? dstWait = dst.Wait ? (key, milliseconds) => scripts(RecordSide.Dst).ReplicaWaitAsync(key, milliseconds) : null;
        return new InstanceDurableWait(side => side == RecordSide.Src ? srcWait : dstWait, changes, options, time);
    }

    /// <summary>The physical names of what an instance enrollment of the group leaves on the two instances: the destination's state and control record, then the destination's and the source's enrollment records; a control record held per slot is named by its glob.</summary>
    public IReadOnlyList<string> EnrollmentRecordNames(string group)
    {
        var dstNames = Names(RecordSide.Dst);
        // A control record per slot is named by its glob, whose connection prefix is escaped; an exact key keeps the prefix as it is.
        var control = dstNames.SlotSet().Count == 1
            ? dstNames.ConnectorPrefix + dstNames.Control(group, dstNames.SlotSet()[0]).ToString()
            : views.ScanPattern(RecordSide.Dst, dstNames.ControlPattern(group));
        return
        [
            dstNames.ConnectorPrefix + dstNames.State(group).ToString(),
            control,
            dstNames.ConnectorPrefix + dstNames.InstanceEnrollment(group, RecordSide.Dst).ToString(),
            Names(RecordSide.Src).ConnectorPrefix + Names(RecordSide.Src).InstanceEnrollment(group, RecordSide.Src).ToString(),
        ];
    }

    internal MoveScripts WitnessScripts(RecordSide side) =>
        (side == RecordSide.Src ? src : dst).MoveScriptsOn(Database(side), SideCapabilities.Label(side));

    internal IDatabase Database(RecordSide side) => side == RecordSide.Src ? views.SourcePrefixed : views.Destination;
}
