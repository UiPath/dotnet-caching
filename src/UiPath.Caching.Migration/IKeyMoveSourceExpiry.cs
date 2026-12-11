namespace UiPath.Caching.Migration;

/// <summary>A move source whose <c>write_move</c> can set the key's expiry itself, so the library sends no second expiry command.</summary>
public interface IKeyMoveSourceExpiry
{
    /// <summary>Whether <c>write_move</c> leaves the key expiring after <c>px</c> milliseconds, or without expiry when <c>px</c> is -1.</summary>
    bool MoveWriteSetsExpiry { get; }
}
