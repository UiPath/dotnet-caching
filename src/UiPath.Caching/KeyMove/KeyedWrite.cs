using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>A transaction for <see cref="ServerBarrier"/> and the key that says which master it goes to.</summary>
internal readonly record struct KeyedWrite(RedisKey Key, Action<ITransaction> Queue);
