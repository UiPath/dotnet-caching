namespace UiPath.Caching;

/// <summary>What <see cref="IMigrationCache.WriteAsync{T}"/> or <see cref="IMigrationCache.DeleteAsync{T}"/> did.</summary>
public enum StoreOutcome
{
    /// <summary>Anything else; <c>default</c>, so an unconfigured mock never reads as a success.</summary>
    Failed = 0,

    /// <summary>Nothing ran: cancelled or not connected before any byte left, the key or value failed before sending, or the server refused the command before it ran.</summary>
    NotSent,

    Committed,

    /// <summary>Sent, but the store did not answer: a timeout or a connection lost after the send.</summary>
    Unknown,
}
