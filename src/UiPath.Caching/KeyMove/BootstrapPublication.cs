using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed record BootstrapPublication(RedisKey State, RedisKey Control, LeaseFence Fence, long Epoch, string Id, ServerGeneration Generation);
