namespace UiPath.Caching.Serialization;

/// <summary>What a write puts in an entry frame: the stale window and the validators, and on a caller's instant that instant and its anchor.</summary>
/// <param name="Until">The instant a caller passed on a <see cref="DateTimeOffset"/> overload; null for a duration. Only the framed branch of a dispatcher sets it.</param>
/// <param name="Anchor">The anchor its overload took for <paramref name="Until"/> at entry; default when <paramref name="Until"/> is null.</param>
internal readonly record struct FrameSpec(TimeSpan Window, EntryValidators? Validators, DateTimeOffset? Until = null, WriteAnchor Anchor = default)
{
    private readonly DateTimeOffset _until = Until.GetValueOrDefault();

    // Keep the presence flag beside the ETag length so framed reads keep their allocation size.
    private readonly bool _hasUntil = Until.HasValue;

    /// <summary>The UTF-8 byte count of the ETag to write, or zero when it is omitted.</summary>
    public int ETagLength { get; init; }

    /// <summary>Whether the write asks for a write stamp, which the frame takes where it is built, so a read that only takes the window pays for none.</summary>
    public bool Stamps { get; init; }

    /// <summary>Whether a write with no window carries the key's deadline in the frame, as a cache on the client's clock writes it.</summary>
    public bool Deadline { get; init; }

    public DateTimeOffset? Until
    {
        get => _hasUntil ? _until : null;
        init
        {
            _until = value.GetValueOrDefault();
            _hasUntil = value.HasValue;
        }
    }

    /// <summary>Whether no frame is needed; the instant and the anchor do not count.</summary>
    public bool IsNone => Window <= TimeSpan.Zero && Validators is null && !Deadline && !Stamps;
}
