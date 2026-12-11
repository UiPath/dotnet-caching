using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>The two instances as the mover sees them: their data views, their primaries, and the signals that show either one changed.</summary>
internal sealed record InstanceMoverSides(
    InstanceSide Src,
    InstanceSide Dst,
    Func<RecordSide, CancellationToken, Task<IReadOnlyList<IServer>>> Primaries,
    IGenerationSource Generations,
    ConnectionChanges Changes,
    InstanceRollWatch Rolls)
{
    public InstanceSide View(RecordSide side) => side == RecordSide.Src ? Src : Dst;
}
