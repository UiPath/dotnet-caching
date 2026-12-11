using StackExchange.Redis;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The side a plain write goes to while no move runs, with that side's scripts and data key.</summary>
internal readonly record struct PlainTarget(RecordSide Side, MoveScripts Effects, MoveScripts Reads, RedisKey Data);
