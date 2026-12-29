namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What a start has to know of the failover evidence: whether it would write the simple mode, why the mode is not settled yet (null when it is), and whether every record of a move shares the slot of the mark.</summary>
internal sealed record StartEvidence(bool Simple, string? Unsettled, bool OneSlot);
