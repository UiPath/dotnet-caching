namespace UiPath.Caching.Migration.KeyMove;

/// <summary>A checked write's outcome and the reason to hold the group if the write lost its contract.</summary>
internal readonly record struct CheckedMoveResult(CheckedMoveOutcome Outcome, string? ContractError = null, string? BusyReason = null)
{
    internal const string JournalPending = "journal_pending";
    internal const string TokenCapacity = "token_cap";
    internal const string WatchContention = "watch_contention";
    internal const string HashScriptsRequired = "hash_scripts_required";

    /// <summary>The server took a command and did not answer, so the outcome is unknown.</summary>
    public bool Unanswered { get; init; }

    /// <summary>The proof of a landed effect found its witness or its token lost.</summary>
    public bool LostContract { get; init; }

    /// <summary>The instance that took a command of a witnessed step and did not answer, when one did.</summary>
    public RecordSide? UnansweredSide { get; init; }

    /// <summary>The proven tokens the effect took out of their set, for the writer to retire or give back; null when none were due.</summary>
    public RedisValue[]? Taken { get; init; }
}
