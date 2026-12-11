using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>What a writer's checked effect also does in its one atomic step: it replaces the fence and, when marking, sets the marker to the effect's token.</summary>
internal readonly record struct CheckedBump(RedisValue Fence, long FenceLife, bool Mark);
