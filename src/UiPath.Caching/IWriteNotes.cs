namespace UiPath.Caching;

/// <summary>A cache that keeps a write it could not send, to send it again once its tier is back: the router's library path asks it before it answers not sent.</summary>
internal interface IWriteNotes
{
    /// <summary>Keeps a set, and returns how long it may still land, or null when nothing was kept. The older note of the key is forgotten either way.</summary>
    /// <param name="current">Gives the policy of the key's group as it is when the write is sent again, with the hold that keeps the group in the gate's coverage until it is disposed.</param>
    /// <param name="landed">Runs when the replay wrote the key or found it written, so the peers are told as they are after a write.</param>
    TimeSpan? NoteWrite<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, Func<WriteHold> current, Func<ValueTask>? landed, CancellationToken token);

    /// <summary>Keeps a removal, as <see cref="NoteWrite{T}"/> keeps a set.</summary>
    TimeSpan? NoteRemoval<T>(CacheKey cacheKey, CachePolicy? policy, Func<WriteHold> current, Func<ValueTask>? landed, CancellationToken token);
}
