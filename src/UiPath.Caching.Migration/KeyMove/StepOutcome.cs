namespace UiPath.Caching.Migration.KeyMove;

internal sealed record StepOutcome(StepPlan Plan, TransitionResult? Result);
