using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>The two instances as the mover sees them: their data views, their primaries, and the signals that show either one changed.</summary>
/// <param name="Primaries">The primaries of one side, the scan units of a pass; read at the start of each pass.</param>
/// <param name="Rolls">The distinct rolled keys seen on each side; the same watch should receive the witness's roll reports.</param>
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
