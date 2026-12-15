namespace UiPath.Caching.Migration.KeyMove;

internal static class SequenceFailures
{
    public static TransitionResult ActivationStuck(Action<string, string>? report, string alert, string detail)
    {
        report?.Invoke(alert, detail);
        return new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: detail);
    }

    public static TransitionResult GuardedActivationUnavailable(Action<string, string>? report, string detail)
    {
        report?.Invoke(KeyMoveGateIds.GuardedActivationUnavailable, detail);
        return new TransitionResult(TransitionOutcome.BarrierStuck, Detail: KeyMoveGateIds.GuardedActivationUnavailable);
    }
}
