using StackExchange.Redis;

namespace UiPath.Caching.Migration;

/// <summary>One read of a hash on a primary: its stored fields and its remaining life in milliseconds (-1 for none), taken together.</summary>
internal readonly record struct HashSnap(ReadOutcome Kind, HashEntry[]? Entries, long TtlMs, DateTimeOffset At, long Length = 0, bool TooLarge = false)
{
    public bool Tagged => Entries is { } entries && KnownFieldNames.HasTags(entries);

    public static HashSnap Of(ReadOutcome kind) => new(kind, null, -1, default);

    /// <summary>The stored fields as the codec takes them.</summary>
    public KeyValuePair<string, byte[]>[] Stored() =>
        [.. (Entries ?? []).Select(e => new KeyValuePair<string, byte[]>(e.Name.ToString(), ((byte[]?)e.Value)!))];
}
