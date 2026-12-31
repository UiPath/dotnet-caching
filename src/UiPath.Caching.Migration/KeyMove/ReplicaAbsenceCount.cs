namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Since when no replica of one side has answered this node as the leader. The node keeps it when it builds its services over a new connection, which is no answer.</summary>
/// <param name="leaseTerm">Grows each time the node takes a lease it did not hold. The token of the lease stays the same, and another leader may have had an answer meanwhile, so the count starts again.</param>
internal sealed class ReplicaAbsenceCount(TimeProvider time, Func<long> leaseTerm)
{
    private readonly Lock _gate = new();
    private (long Since, long Term, object? Run)? _count;
    private long _answeredAt = long.MinValue;

    /// <summary>Whether the last proof found no replica.</summary>
    public bool Counting
    {
        get
        {
            lock (_gate)
            {
                return _count is { } count && count.Term == leaseTerm();
            }
        }
    }

    /// <summary>What a proof takes before it asks.</summary>
    public ReplicaProofStart Begin() => new(leaseTerm(), time.GetTimestamp());

    public void Answered()
    {
        lock (_gate)
        {
            _count = null;
            _answeredAt = time.GetTimestamp();
        }
    }

    /// <summary>A write that a replica confirmed on a later attempt takes back only the count its own run began: on a cluster another primary may still have no replica.</summary>
    public void Answered(object run)
    {
        lock (_gate)
        {
            _count = _count?.Run == run ? null : _count;
        }
    }

    /// <summary>How long no replica has answered, now that one more proof failed, and the lease term of that time. A proof that began under an older term counts from its end, and none counts from before the last answer.</summary>
    public (TimeSpan Unanswered, long Term) Unanswered(ReplicaProofStart began, object? run)
    {
        lock (_gate)
        {
            var term = leaseTerm();
            if (_count is not { } count || count.Term != term)
            {
                count = (began.Term == term ? Math.Max(began.At, _answeredAt) : time.GetTimestamp(), term, run);
                _count = count;
            }

            return (time.GetElapsedTime(count.Since), term);
        }
    }
}
