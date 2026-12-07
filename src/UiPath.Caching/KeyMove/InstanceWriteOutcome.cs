namespace UiPath.Caching.KeyMove;

/// <summary>How a write or delete of an instance move group ended.</summary>
internal enum InstanceWriteOutcome
{
    /// <summary>Every step landed and was proven: the write is acknowledged.</summary>
    Applied,

    /// <summary>Nothing was applied: the first step was refused or never sent. The caller may retry under a fresh state.</summary>
    NotSent,

    /// <summary>A step may have landed and a later one was refused or not proven. Never a success; the caller may retry the write.</summary>
    Unknown,

    /// <summary>The state or the cache's traits close this write; nothing was sent.</summary>
    Closed,

    /// <summary>The key's token set is full or contended; nothing was applied.</summary>
    Busy,
}
