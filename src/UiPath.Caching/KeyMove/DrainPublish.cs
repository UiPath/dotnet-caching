using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>The reply of XADDC: <see cref="Code"/> 1 with the new entry id, or a refusal code with no entry.</summary>
internal readonly record struct DrainPublish(long Code, RedisValue EntryId);
