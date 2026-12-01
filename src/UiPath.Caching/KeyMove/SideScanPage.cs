using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal readonly record struct SideScanPage(string Cursor, RedisKey[] Keys);
