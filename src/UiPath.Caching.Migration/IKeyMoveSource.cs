namespace UiPath.Caching.Migration;

/// <summary>An in-place source that can move its own Redis layout. The application supplies trusted Lua for the storage operations.</summary>
/// <remarks>A source implementing <see cref="IClearableKeyMoveSource{T}"/> can clear while its key move is idle, once the router calls <see cref="KeyMoveBuilder.AttestSharedSourceFence"/>. An adapter must stop dispatching when cancelled and bound the settlement of commands it already sent.</remarks>
public interface IKeyMoveSource<T> : IInPlaceSourceCache<T>
    where T : class
{
    /// <summary>The longest a dispatched write can still land after cancellation or an unavailable reply; null uses the router's configured settlement window.</summary>
    TimeSpan? SettleWithin => null;

    /// <summary>Whether <c>write_move</c> leaves the key expiring after <c>px</c> milliseconds, or without expiry when <c>px</c> is -1. When true the library sends no second expiry command with a source write.</summary>
    bool MoveWriteSetsExpiry => false;

    /// <summary>The Redis type stored under an in-place key. String and hash layouts are supported.</summary>
    RedisType MoveKeyType { get; }

    /// <summary>Defines <c>local function write_move(key, payload, px)</c>, which replaces that data key's value, the only key it may access. <c>px</c> is the remaining storage deadline in milliseconds, or -1.</summary>
    string MoveWriteScript { get; }

    /// <summary>Defines <c>local function matches_move(key, expected)</c>, returning true only while that same snapshot is present. It reads only that key and returns false for a missing key or a different layout.</summary>
    string MoveMatchScript { get; }

    /// <summary>Whether this source owns a scanned key, in the same key space as the move registration's parser.</summary>
    bool OwnsMoveKey(string redisKey);

    /// <summary>Reads the value, deadlines, stored payload size and nonempty comparison token atomically on the primary.</summary>
    /// <remarks>Report <see cref="SourceValidity.StoredPayloadBytes"/> independently of the token. The token must change whenever a checked deletion would be unsafe, also for a row that exists but is unreadable or past its logical deadline.
    /// For a row with a Redis expiry, clamp <see cref="SourceValidity.PhysicalUntil"/> to the row's PEXPIRE deadline.</remarks>
    ValueTask<SourceSnapshot<T>> ReadMoveSnapshotAsync(string key, CancellationToken cancellationToken);

    /// <summary>Encodes the value and supplied validity for <see cref="MoveWriteScript"/>. Null means that the layout cannot store this value.</summary>
    /// <remarks>A null bound means no known deadline for that boundary. A managed timed write supplies its requested absolute expiry for both bounds.</remarks>
    byte[]? EncodeMove(T? value, DateTimeOffset? freshUntil, DateTimeOffset? physicalUntil);
}
