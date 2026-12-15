namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Owned and foreign standard keys of a group; <paramref name="AfterPurge"/> when a purge under the same state came before the walk began.</summary>
internal sealed record StandardCount(long Owned, bool Blocked, bool Stopped, bool AfterPurge);
