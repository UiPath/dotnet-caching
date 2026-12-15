namespace UiPath.Caching.Migration.KeyMove;

internal readonly record struct CheckedJournalWrite(RedisKey Key, RedisValue Field, RedisValue Payload);
