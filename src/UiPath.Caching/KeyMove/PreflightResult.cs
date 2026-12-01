namespace UiPath.Caching.KeyMove;

internal sealed record PreflightResult(IReadOnlyList<PreflightFailure> Failures, IReadOnlyList<PrimaryMemory>? Memory = null)
{
    public bool Ok => Failures.Count == 0;
}
