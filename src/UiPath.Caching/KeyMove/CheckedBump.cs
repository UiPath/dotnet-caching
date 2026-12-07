using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>What a writer's checked effect also does in its one atomic step: it replaces the fence and, when marking, sets the marker to the effect's token.</summary>
/// <param name="Fence">The new fence, which refuses a publish that captured the old one.</param>
/// <param name="FenceLife">The life of the new fence in milliseconds.</param>
/// <param name="Mark">Sets the marker to the token of this effect, so a cleanup can prove the write it stands for.</param>
internal readonly record struct CheckedBump(RedisValue Fence, long FenceLife, bool Mark);
