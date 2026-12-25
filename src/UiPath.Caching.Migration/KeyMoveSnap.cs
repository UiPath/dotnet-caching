namespace UiPath.Caching.Migration;

/// <summary>One string read of a primary: the bytes and the remaining life in milliseconds (-1 for none), taken together.</summary>
internal readonly record struct KeyMoveSnap(ReadOutcome Kind, byte[]? Bytes, long TtlMs, DateTimeOffset At)
{
    /// <summary>True only for a snap whose value and TTL came from one transaction on the master.</summary>
    public bool Atomic { get; init; }

    /// <summary>The timestamp of the clock just before a promotion sent the read.</summary>
    public long Sent { get; init; }

    public int? SourcePayloadBytes { get; init; }

    public int StoredBytes => SourcePayloadBytes ?? Bytes?.Length ?? 0;

    public object? SourceValue { get; init; }

    public static KeyMoveSnap Of(ReadOutcome kind) => new(kind, null, -1, default);
}
