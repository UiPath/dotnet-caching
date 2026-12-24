namespace UiPath.Caching.Migration.KeyMove;

internal sealed record TransitionResult(TransitionOutcome Outcome, bool WaitSkipped = false, string? Detail = null, bool NeedsGateEvidence = false);
