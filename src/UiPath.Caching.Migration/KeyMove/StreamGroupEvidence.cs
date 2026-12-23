namespace UiPath.Caching.Migration.KeyMove;

/// <summary>A consumer group to destroy, with what it was judged on, which must still hold at the delete; a group of a node that left or went stale has none.</summary>
internal sealed record StreamGroupEvidence(string Name, string? Delivered = null, TimeSpan? IdleOver = null);
