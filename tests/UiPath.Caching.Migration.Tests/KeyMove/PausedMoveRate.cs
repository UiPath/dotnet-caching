namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>A rate that evaluates as the inner one does, and says pause (as a schedule window would) for as long as <see cref="Pause"/> is set.</summary>
internal sealed class PausedMoveRate(IMoveRate inner) : IMoveRate
{
    private volatile string? _pause = "schedule";

    public string? Pause
    {
        get => _pause;
        set => _pause = value;
    }

    public async ValueTask<string?> PauseReasonAsync(string unit, CancellationToken cancellationToken) =>
        await inner.PauseReasonAsync(unit, cancellationToken) ?? _pause;

    public ValueTask EvaluateAsync(string unit, CancellationToken cancellationToken) => inner.EvaluateAsync(unit, cancellationToken);

    public string? PauseDetail(string unit) => inner.PauseDetail(unit);

    public string? HoldDetail(string unit) => inner.HoldDetail(unit);

    public bool FirstHold(string group) => inner.FirstHold(group);

    public TimeSpan Reserve(string unit, int keys, long bytes) => inner.Reserve(unit, keys, bytes);

    public void Owe(string unit, long bytes) => inner.Owe(unit, bytes);

    public long TakeDebt(string unit) => inner.TakeDebt(unit);

    public TimeSpan? Remaining(string unit) => inner.Remaining(unit);

    public void Begin(string unit) => inner.Begin(unit);

    public void Restart(string unit) => inner.Restart(unit);

    public void Observed(string unit, MoveResult result, TimeSpan elapsed) => inner.Observed(unit, result, elapsed);
}
