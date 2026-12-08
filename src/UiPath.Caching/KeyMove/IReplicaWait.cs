using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>The replica wait after an effect: a mark taken before the effect, and the wait that confirms it.</summary>
internal interface IReplicaWait
{
    /// <summary>Whether a wait on <paramref name="side"/> is known to fail, so a durable write sends no effect there.</summary>
    bool KnownFailing(RecordSide side);

    /// <summary>The connection mark of <paramref name="side"/>, taken right before an effect is sent.</summary>
    long Mark(RecordSide side);

    /// <summary>Whether a replica acknowledged the effect sent after <paramref name="mark"/> on the same connection.</summary>
    Task<bool> ConfirmAsync(RecordSide side, RedisKey key, long mark, CancellationToken cancellationToken);
}
