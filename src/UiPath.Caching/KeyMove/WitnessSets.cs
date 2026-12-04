using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal readonly record struct WitnessSets(RedisValue[] Tokens, RedisValue[] PeerWitnesses)
{
    public bool Covers(WitnessSets peer) => ContainsAll(Tokens, peer.PeerWitnesses);

    private static bool ContainsAll(RedisValue[] tokens, RedisValue[] witnessed) =>
        witnessed.Length == 0 || tokens.Length >= witnessed.Length && tokens.ToHashSet().IsSupersetOf(witnessed);
}
