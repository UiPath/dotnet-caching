namespace UiPath.Caching.Redis;

internal readonly record struct VersionedWrite(bool Written, long Version, IReadOnlyDictionary<string, byte[]?>? Fields, bool Existed = false, bool Tagged = false);
