using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>The size and member digest that the write scripts keep beside a witness set; unknown once a write the scripts did not see has changed the set.</summary>
internal readonly record struct WitnessDigest(long Count, long Sum, bool Known)
{
    public static WitnessDigest Parse(RedisValue count, RedisValue sum) =>
        count.TryParse(out long n) && sum.TryParse(out long s) ? new WitnessDigest(n, s, true) : default;
}
