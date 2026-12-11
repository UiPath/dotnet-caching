using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>The hash effect of an instance write.</summary>
/// <param name="Args">Field and value pairs for a replace or a merge, field names for a delete.</param>
internal sealed record InstanceHashEffect(InstanceHashOp Op, RedisValue[] Args)
{
    internal string Letter => Op switch
    {
        InstanceHashOp.Replace => "r",
        InstanceHashOp.Merge => "m",
        _ => "f",
    };

    /// <summary>Whether the effect leaves the whole hash as it is written: a later field write never depends on what it held.</summary>
    internal bool Whole => Op == InstanceHashOp.Replace;

    /// <summary>The first count of a hash the effect creates, as the library's own writes draw it.</summary>
    internal long Seed { get; init; } = HashVersion.NewEpochSeed();

    /// <summary>The arguments the scripts take: the count field, the seed, then <see cref="Args"/>.</summary>
    internal RedisValue[] ScriptArguments() => [KnownFieldNames.VersionKey, Seed, .. Args];
}
