namespace UiPath.Caching.Migration.KeyMove;

/// <summary>One reading of the decommission report of an instance move.</summary>
internal sealed record InstanceDecommissionReport(string Group, bool SrcRetired, TimeSpan Soaked, IReadOnlyList<string> Waiting);
