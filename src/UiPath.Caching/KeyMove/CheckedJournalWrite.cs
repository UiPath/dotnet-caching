using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal readonly record struct CheckedJournalWrite(RedisKey Key, RedisValue Field, RedisValue Payload);
