using System.Collections.Concurrent;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>How long no replica of one side has answered the leader of the open instance move, and what follows once that is too long.</summary>
/// <param name="goOn">Lets the side go on with the primary only once the time is long enough; true when it did.</param>
internal sealed class ReplicaAbsence(TimeProvider time, Func<TimeSpan, CancellationToken, Task<bool>> goOn)
{
    private const long Answers = long.MinValue;
    private readonly ConcurrentDictionary<RedisKey, string> _leases = new();
    private long _since = Answers;

    /// <summary>Whether the last proof found no replica.</summary>
    public bool Counting => Interlocked.Read(ref _since) != Answers;

    /// <summary>A lease taken again starts to count again: another leader may have had an answer meanwhile. Each group has its own lease, and all of them share the side.</summary>
    public void LedUnder(LeaseFence lease)
    {
        if (_leases.TryGetValue(lease.Key, out var held) && held != lease.Token)
        {
            Answered();
        }

        _leases[lease.Key] = lease.Token;
    }

    public void Answered() => Interlocked.Exchange(ref _since, Answers);

    /// <summary>A write that a replica confirmed on a later attempt takes back only the count it began itself: on a cluster another primary may still have no replica.</summary>
    public void Answered(long began) => Interlocked.CompareExchange(ref _since, Answers, began);

    /// <summary>No replica answered a proof that began at <paramref name="began"/>; true when the side goes on without one. A failure here is only another proof that waits.</summary>
    public async Task<bool> UnansweredAsync(long began, CancellationToken cancellationToken)
    {
        var first = Interlocked.CompareExchange(ref _since, began, Answers);
        try
        {
            if (!await goOn(time.GetElapsedTime(first == Answers ? began : first), cancellationToken).ConfigureAwait(false))
            {
                return false;
            }
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return false;
        }

        Answered();
        return true;
    }
}
