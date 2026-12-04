using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed class MovePlacement(MoveViews views, string app, string libraryPrefix, SideCapabilities src, SideCapabilities dst, bool dstCluster, bool srcCluster = false)
{
    private readonly MoveKeyNames _src = new(views.SourcePrefix, libraryPrefix, srcCluster || src.SlotEnforced);
    private readonly MoveKeyNames _dst = new(string.Empty, libraryPrefix, dstCluster || dst.SlotEnforced);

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

    public InstanceWitness Witnesses(IGenerationSource generations, TimeProvider time, Action<string, string, RecordSide>? reportRolled = null) =>
        new(this, WitnessScripts, generations, time, reportRolled);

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

    internal MoveScripts WitnessScripts(RecordSide side) =>
        (side == RecordSide.Src ? src : dst).MoveScriptsOn(Database(side), SideCapabilities.Label(side));

    private IDatabase Database(RecordSide side) => side == RecordSide.Src ? views.SourcePrefixed : views.Destination;
}
