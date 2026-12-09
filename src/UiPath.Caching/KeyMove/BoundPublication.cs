using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>A DURABLE write checked against its committed Dst control and the Dst generation in the same operation.</summary>
internal sealed record BoundPublication(
    RedisKey State,
    RedisKey Control,
    LeaseFence? Fence,
    long Epoch,
    string Id,
    ServerGeneration Generation,
    string Stage = KeyMoveStates.Off,
    string Direction = "none",
    int NPop = 0,
    bool Fresh = true,
    string Release = "");
