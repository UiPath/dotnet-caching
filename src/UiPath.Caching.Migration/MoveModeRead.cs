namespace UiPath.Caching.Migration;

/// <summary>One read of the move records and of the node list: whether a record shows the instance move, whether a listed node runs it, and what gave no answer.</summary>
internal sealed record MoveModeRead(bool InstanceMove, bool InstanceNode, IReadOnlyList<string> Unread);
