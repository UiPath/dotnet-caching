namespace UiPath.Caching;

/// <summary>What made the change an event tells, where the type of the event does not say it.</summary>
internal enum EventCause
{
    /// <summary>What the type says.</summary>
    None,

    /// <summary>A write that is told as a removal or a clear.</summary>
    Write,

    /// <summary>A store of a generated value, which only takes the place of nothing.</summary>
    Fill,

    /// <summary>A new lifetime for the stored value, told as a removal.</summary>
    Refresh,

    /// <summary>A node took back a generated value it had stored after a removal.</summary>
    Undo,
}
