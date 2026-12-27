using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// A set client over the two-server rig in copying: the old side is the source instance, the new side the destination instance.
internal sealed class InstanceSetKit : IAsyncDisposable
{
    public const string Key = "queue";

    private InstanceSetKit(InstanceMoveRig rig, bool reverse, Func<RecordSide, IDatabase, IDatabase> wrap)
    {
        Rig = rig;
        Reverse = reverse;
        Wrap = wrap;
        Rig.Runtime.Data = DataOf;
        Client = NewNode();
    }

    public InstanceMoveRig Rig { get; }

    public bool Reverse { get; }

    public KeyMoveSetClient Client { get; }

    public RecordingSetCache Plain { get; } = new();

    public RecordingPipeline Writes { get; } = new();

    public RecordingPipeline Removals { get; } = new();

    public RecordingPipeline Pops { get; } = new();

    public RecordSide Target => Reverse ? RecordSide.Src : RecordSide.Dst;

    public RecordSide Other => Reverse ? RecordSide.Dst : RecordSide.Src;

    public StateRecord State { get; private set; } = null!;

    public string SetKey => Rig.Kit.LibraryPrefix + Key;

    private Func<RecordSide, IDatabase, IDatabase> Wrap { get; }

    public static async Task<InstanceSetKit> OpenAsync(TwoServerFixture fixture, bool reverse, Func<RecordSide, IDatabase, IDatabase>? wrap = null, InstanceSourceBreaker? breaker = null)
    {
        var rig = await InstanceMoveRig.OpenAsync(fixture, reverse, new InstanceMoveRig.RigOptions { Breaker = breaker });
        try
        {
            return new InstanceSetKit(rig, reverse, wrap ?? ((_, db) => db)) { State = await rig.UseAsync(KeyMoveStates.Copying, reverse) };
        }
        catch
        {
            await rig.DisposeAsync();
            throw;
        }
    }

    // Another node: its own client and hints over the same runtime.
    public KeyMoveSetClient NewNode() =>
        new(new KeyMoveSetClientParts(Rig.Kit.Group, Key, k => Rig.Kit.LibraryPrefix + k, k => Rig.Kit.LibraryPrefix + k, Plain, new InstanceMovePlane(Rig.Runtime), Rig.Kit.Time, SetRuntime())
        {
            Ends = () => new SetEnds(DataOf(RecordSide.Src), DataOf(RecordSide.Dst)),
            SourceBreaker = Rig.Breaker,
            ControlsAgree = id => Rig.Runtime.ControlsAgree(Rig.Kit.Group, id),
        });

    public IDatabase Db(RecordSide side) => Rig.Raw(side);

    public async Task AddAsync(RecordSide side, params string[] members) => await Db(side).SetAddAsync(SetKey, [.. members.Select(m => (RedisValue)m)]);

    public async Task<string[]> MembersAsync(RecordSide side) => [.. (await Db(side).SetMembersAsync(SetKey)).Select(v => v.ToString()).Order(StringComparer.Ordinal)];

    public async Task SetControlIdAsync(string id)
    {
        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            await SetControlIdAsync(side, id);
        }
    }

    public Task SetControlIdAsync(RecordSide side, string id) =>
        Db(side).HashSetAsync(Rig.Kit.Placement.Names(side).ControlFor(Rig.Kit.Group, SetKey), StateFields.Id, id);

    // The state the node adopts and the control record of the set's key on each instance, as the transitions leave them.
    public async Task UseStateAsync(string stage, int nPop, string direction = MoverPasses.Forward, bool swept = false)
    {
        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            await Db(side).HashSetAsync(Rig.Kit.Placement.Names(side).ControlFor(Rig.Kit.Group, SetKey), [new(StateFields.RecordNPop, nPop), new(StateFields.Direction, direction), new(StateFields.State, stage)]);
        }

        State = State with { State = stage, NPop = nPop, Direction = direction, Swept = swept ? State.Id : string.Empty };
        Rig.Runtime.Current = State;
    }

    public KeyMoveData DataOf(RecordSide side)
    {
        var db = Wrap(side, Db(side));
        var scripts = (side == RecordSide.Src ? Rig.Kit.SrcCapabilities : Rig.Kit.DstCapabilities).MoveScriptsOn(db, side == RecordSide.Src ? "src" : "dst");
        return new KeyMoveData(db, scripts, Rig.Kit.Placement.Names(side), () => 0, () => true);
    }

    public ValueTask DisposeAsync()
    {
        Client.Dispose();
        return Rig.DisposeAsync();
    }

    private SetCacheRuntime SetRuntime() =>
        new(new KeyMoveSetKit.TextSerializer(), new RecordingPipeline(), Writes, Removals, Pops, NullTelemetryProvider.Instance, _ => { }, _ => TimeSpan.FromMinutes(1));
}
