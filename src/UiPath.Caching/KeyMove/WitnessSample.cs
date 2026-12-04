using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>One copy's identity, value and evidence: the member sets for a full sample, or the summary when a cheap sample is enough. The checkpoint sets are always in full.</summary>
internal readonly record struct WitnessSample(RedisValue Id, RedisValue Value, WitnessSets Key, WitnessSets Checkpoints, WitnessSummary? Summary = null)
{
    public bool HasEffects => Summary is { } summary ? summary.Tokens > 0 : Key.Tokens.Length > 0;

    /// <summary>For two summaries this proves coverage only when the evidence is equal; for two full samples it is exact.</summary>
    public bool Covers(WitnessSample peer) =>
        (Summary is { } mine && peer.Summary is { } theirs ? mine.Proves(theirs) : Key.Covers(peer.Key)) && Checkpoints.Covers(peer.Checkpoints);
}
