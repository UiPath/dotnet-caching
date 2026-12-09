using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>A fenced side's epoch and identity; the token sets are read under <c>LiveGeneration</c>, so they stand for the fence only when it equals <c>FencedGeneration</c>.</summary>
internal sealed record ExitReceipt(long Ep, string Id, string FencedGeneration, string LiveGeneration, RedisValue[] Tokens, RedisValue[] PeerWitnesses);
