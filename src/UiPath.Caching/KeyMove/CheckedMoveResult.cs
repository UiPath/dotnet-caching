namespace UiPath.Caching.KeyMove;

/// <summary>A checked write's outcome and the reason to hold the group if the write lost its contract.</summary>
internal readonly record struct CheckedMoveResult(CheckedMoveOutcome Outcome, string? ContractError = null, string? BusyReason = null)
{
    internal const string JournalPending = "journal_pending";
    internal const string TokenCapacity = "token_cap";
    internal const string WatchContention = "watch_contention";
}
