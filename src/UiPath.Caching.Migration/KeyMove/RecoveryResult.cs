namespace UiPath.Caching.Migration.KeyMove;

internal sealed record RecoveryResult(RecoveryOutcome Outcome, TransitionResult? Transition = null, string? Detail = null);
