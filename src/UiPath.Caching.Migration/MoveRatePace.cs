using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The key mover's rate as the instance movers keep it.</summary>
internal sealed class MoveRatePace(IMoveRate rate) : IMovePace
{
    public ValueTask EvaluateAsync(string unit, CancellationToken cancellationToken) => rate.EvaluateAsync(unit, cancellationToken);

    public TimeSpan Reserve(string unit, int keys, long bytes) => rate.Reserve(unit, keys, bytes);

    public void Begin(string unit) => rate.Begin(unit);

    public void Owe(string unit, long bytes) => rate.Owe(unit, bytes);

    public long TakeDebt(string unit) => rate.TakeDebt(unit);

    public TimeSpan? Remaining(string unit) => rate.Remaining(unit);

    public void Observed(string unit, bool moved, TimeSpan elapsed) => rate.Observed(unit, new MoveResult(moved, Drained: false, SkipReason: null), elapsed);
}
