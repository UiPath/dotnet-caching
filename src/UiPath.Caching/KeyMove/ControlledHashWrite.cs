using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>A controlled hash write: the fields, how they land, and the version count the hash cache keeps.</summary>
internal sealed record ControlledHashWrite(
    IReadOnlyList<HashEntry> Entries,
    HashCacheSetOption Mode,
    long ExpireAtMilliseconds,
    string? DropField = null,
    string? VersionField = null,
    long VersionSeed = 0);
