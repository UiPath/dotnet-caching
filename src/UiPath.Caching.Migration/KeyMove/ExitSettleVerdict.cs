namespace UiPath.Caching.Migration.KeyMove;

internal enum ExitSettleVerdict
{
    /// <summary>A clean pass under both fences, bracketed by one generation pair, and the kept generation is the settle's.</summary>
    Settled,

    /// <summary>The pass did not end clean and bracketed; the leader runs it again.</summary>
    Open,

    /// <summary>Both sides changed generation since their fences, so neither the repairs nor an adoption can prove the settle.</summary>
    BothRolled,

    /// <summary>A checkpoint lacks tokens its peer witnessed; its repair would flush the whole side, so the settle stops and writes nothing.</summary>
    CheckpointRolled,

    /// <summary>A fence refused because its control no longer holds the Copied identity, so no later pass can settle.</summary>
    FenceRefused,
}
