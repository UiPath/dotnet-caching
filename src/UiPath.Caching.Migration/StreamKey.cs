namespace UiPath.Caching.Migration;

/// <summary>A stream key of a listing, as it is stored.</summary>
/// <param name="Key">The key with the bytes the server holds, which need not be text.</param>
/// <param name="Own">True when the key is the application's own by its namespace, so only a router entry of the application accounts for a group on it; a key that a given pattern or a key strategy of its own names may be anyone's.</param>
internal readonly record struct StreamKey(RedisKey Key, bool Own);
