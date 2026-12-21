namespace UiPath.Caching.Migration;

/// <summary>How a hash write lands: a replace of the key or a merge of the fields, until when, and with which user metadata.</summary>
internal readonly record struct HashWriteOptions(HashCacheSetOption Mode, DateTimeOffset? Deadline, IDictionary<string, string?>? Metadata = null)
{
    /// <summary>For a conditional merge: the caller asked for no expiry, so the hash loses the one it has. With no <see cref="Deadline"/> and this false, the caller named none and the hash keeps its lifetime.</summary>
    public bool Persist { get; init; }

    /// <summary>For a conditional merge: a life counted from the moment the client sends the command, which stands in for <see cref="Deadline"/> (then null). Carried as a span so the time a write spends waiting for a lock, an encoding or a connection does not use it up.</summary>
    public TimeSpan? Relative { get; init; }
}