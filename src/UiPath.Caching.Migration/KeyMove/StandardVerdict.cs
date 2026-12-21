namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The verdict of the standard keyspace gate of a start: a failure that blocks it, or an alert for the keys it tolerated.</summary>
internal readonly record struct StandardVerdict(GateFailure? Failure, StageAlert? Tolerated = null);
