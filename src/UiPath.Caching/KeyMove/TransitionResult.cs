namespace UiPath.Caching.KeyMove;

internal sealed record TransitionResult(TransitionOutcome Outcome, bool WaitSkipped = false, string? Detail = null);
