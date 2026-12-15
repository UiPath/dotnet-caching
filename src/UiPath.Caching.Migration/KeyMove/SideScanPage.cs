namespace UiPath.Caching.Migration.KeyMove;

internal readonly record struct SideScanPage(string Cursor, RedisKey[] Keys);
