namespace UiPath.Caching;

/// <summary>What a conditional write or delete of a hash did. Only <see cref="Applied"/> means the hash was changed; the other values tell the caller what to do next.</summary>
public enum ConditionalWriteResult
{
    /// <summary>The command may have run but its reply was lost, so the hash may or may not have changed; <c>default</c>, so an unconfigured mock never reads as applied. Read the hash again before acting.</summary>
    Unknown = 0,

    /// <summary>The guard matched and the change is stored.</summary>
    Applied,

    /// <summary>The guard did not match, the hash is missing, or the guard field is missing. Nothing changed.</summary>
    ConditionNotMet,

    /// <summary>The cache could not run the command now: it is not connected, the call was cancelled before anything was sent, or the keys are in a state of a move that does not support conditional writes (both copies are written, or a key move is in flight). Nothing changed. Try again later.</summary>
    Unavailable,
}
