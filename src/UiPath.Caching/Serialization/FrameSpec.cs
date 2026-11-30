namespace UiPath.Caching.Serialization;

/// <summary>What a write puts in an entry frame: the stale window and the validators, and on a caller's instant that instant and its anchor.</summary>
/// <param name="Until">The instant a caller passed on a <see cref="DateTimeOffset"/> overload; null for a duration. Only the framed branch of a dispatcher sets it.</param>
/// <param name="Anchor">The anchor its overload took for <paramref name="Until"/> at entry; default when <paramref name="Until"/> is null.</param>
internal readonly record struct FrameSpec(TimeSpan Window, EntryValidators? Validators, DateTimeOffset? Until = null, WriteAnchor Anchor = default)
{
    /// <summary>Whether no frame is needed; the instant and the anchor do not count.</summary>
    public bool IsNone => Window <= TimeSpan.Zero && Validators is null;
}
