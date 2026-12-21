namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Why a purge stopped. The first two say a key is not safe to delete, so the purge must not run again as it stands; the others say the purge could not do its work now and may pass when it runs again.</summary>
internal enum PurgeRefusal
{
    /// <summary>A key was left in place: two caches claim it, or it failed a check of the rules the start stored.</summary>
    UnsafeKey,

    /// <summary>More keys are there to delete than are left of what the start accepted.</summary>
    OverCount,

    /// <summary>The state no longer holds the identity the purge was decided under.</summary>
    StateMoved,

    /// <summary>The lease is no longer held.</summary>
    LeaseLost,

    /// <summary>The group has started a move, so a missing control record proves nothing.</summary>
    GroupStarted,

    /// <summary>A control record of a key holds another identity.</summary>
    ControlMismatch,

    /// <summary>The count of the purged keys could not be written to the state.</summary>
    CountNotStored,

    /// <summary>The count of the keys to purge was not confirmed on a replica before the deletes.</summary>
    CountNotConfirmed,

    /// <summary>Owned keys were still found after the last pass.</summary>
    KeysRemain,
}
