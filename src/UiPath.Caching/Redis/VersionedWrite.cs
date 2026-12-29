namespace UiPath.Caching.Redis;

/// <summary>What a hash write came to. <paramref name="Existed"/>: a fill left the key it found, or the replies of a merge prove that it found a hash; false when they do not, as for a merge in chunks.</summary>
internal readonly record struct VersionedWrite(bool Written, long Version, IReadOnlyDictionary<string, byte[]?>? Fields, bool Existed = false, bool Tagged = false);
