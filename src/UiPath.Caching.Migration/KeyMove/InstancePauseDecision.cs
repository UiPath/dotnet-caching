namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The hold to set, or whether to clear the group's own hold, and the alerts of one pass.</summary>
internal sealed record InstancePauseDecision(string? Set, bool Clear, IReadOnlyList<StageAlert> Alerts);
