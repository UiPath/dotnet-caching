using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>Whether the source failed to answer one read of the witness; the sampling tasks set it, the caller reads it after the read ends.</summary>
internal sealed class WitnessReadFailures
{
    private int _source;

    public bool SourceUnanswered => Volatile.Read(ref _source) == 1;

    internal void Unanswered(RecordSide side, Exception exception)
    {
        if (side == RecordSide.Src && exception is RedisConnectionException or TimeoutException)
        {
            Volatile.Write(ref _source, 1);
        }
    }
}
