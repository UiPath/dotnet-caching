using UiPath.Caching.Migration.KeyMove;
using InstanceWitness = UiPath.Caching.Migration.KeyMove.InstanceWitness;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The client under test between two servers held in memory, in whatever state the test puts it. Only the one-copy commands work, so a read of two copies has no answer here.
internal sealed class MemoryMoveRig
{
    public const string Group = "g";
    public const string LibraryPrefix = "lib:";

    private const string App = "app";

    private static readonly SideCapabilities Open = new([], ScanMode.PerShard, false, [], []);

    public MemoryMoveRig(TimeProvider time, Layout? layout = null, InstanceSourceBreaker? breaker = null, bool noOrigin = false, Func<string, string>? standardKey = null)
    {
        var sides = layout ?? new Layout();
        Breaker = breaker ?? new InstanceSourceBreaker(new InstanceSourceBreakerOptions { SrcDownBreaker = 2 }, time, _ => Task.CompletedTask);
        Runtime = new InstanceMoveRuntimeStub { Witness = Witness(sides, time), Writer = new InstanceWriter(Witness(sides, time), Breaker, TimeSpan.FromHours(1)), Breaker = Breaker, Time = time };
        var cache = new InstanceMoveCacheRequirements("items", Durable: false, noOrigin, AtMostOnce: false, HardExpiry: false) { AcceptRefill = true };
        Client = new InstanceMoveClient<Item>(Group, cache, standardKey ?? (key => LibraryPrefix + key), ItemCodec.Instance, Runtime, time, () => TimeSpan.FromSeconds(30));
        HashClient = new InstanceMoveHashClient<Item>(Group, cache, standardKey ?? (key => LibraryPrefix + key), new ItemHashCodec(systemFields: true), Runtime, time, () => TimeSpan.FromSeconds(30));
    }

    public MemoryServer Src { get; } = new();

    public MemoryServer Dst { get; } = new();

    public InstanceMoveRuntimeStub Runtime { get; }

    public InstanceMoveClient<Item> Client { get; }

    public InstanceMoveHashClient<Item> HashClient { get; }

    public InstanceSourceBreaker Breaker { get; }

    // The interface has the default of the member, so the calls go through it as the router's do.
    public IPathClient<Item> Path => Client;

    public static StateRecord State(string stage, string direction = MoverPasses.Forward, long epoch = 5) =>
        new(stage, direction, epoch, $"id{epoch}", true, 1, string.Empty, 1, "items", StateRecord.HashOfCaches("items"), string.Empty, string.Empty, string.Empty, string.Empty);

    // The state a transition out of another one wrote, before its control records committed.
    public static StateRecord Pending(string stage, StateRecord from) =>
        State(stage, epoch: from.Ep + 1) with { Durable = false, Prev = StateRecord.FormatPrev(from.State, from.Direction, from.NPop, from.Ep, from.Id) };

    public MemoryMoveRig At(string stage, string direction = MoverPasses.Forward)
    {
        Runtime.Current = State(stage, direction);
        return this;
    }

    private InstanceWitness Witness(Layout sides, TimeProvider time)
    {
        var (src, dst) = (Src.Connect(), Dst.Connect());
        var source = Open with { SlotEnforced = sides.SourceEnforcesSlots };
        var placement = new MovePlacement(MoveViews.Create(src, dst, sides.SourcePrefix), App, LibraryPrefix, source, Open, sides.DestinationCluster, sides.SourceCluster);
        return new InstanceWitness(placement, side => new MoveScripts(side == RecordSide.Src ? src : dst, true, null), null!, time);
    }

    internal sealed record Layout(bool SourceCluster = false, bool SourceEnforcesSlots = false, bool DestinationCluster = false, string SourcePrefix = "");
}
