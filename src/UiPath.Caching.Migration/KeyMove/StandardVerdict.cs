namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The verdict of the standard keyspace gate of a start: a failure that blocks it, or an alert for the keys it tolerated with the rules its purge is held to (see <see cref="PurgeRules"/>).</summary>
internal readonly record struct StandardVerdict(GateFailure? Failure, StageAlert? Tolerated = null, string? Rules = null);
