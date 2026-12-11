namespace UiPath.Caching.Migration;

/// <summary>What the mover reads of a node from two readings of <c>INFO</c>.</summary>
internal sealed record NodeLoad(string Unit, bool IsReplica, double? CpuPercent, long? LagBytes, bool LinkDown);
