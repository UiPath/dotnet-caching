namespace UiPath.Caching.KeyMove;

/// <summary>A checked write's outcome and the reason to hold the group if the write lost its contract.</summary>
internal readonly record struct CheckedMoveResult(CheckedMoveOutcome Outcome, string? ContractError = null);
