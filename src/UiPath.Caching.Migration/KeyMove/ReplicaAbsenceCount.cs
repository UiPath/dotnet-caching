namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Since when no replica of one side has answered this node as the leader. The node keeps it when it builds its services over a new connection, which is no answer.</summary>
/// <param name="leaseTerm">Grows each time the node takes a lease it did not hold. The token of the lease stays the same, and another leader may have had an answer meanwhile, so the count starts again.</param>
internal sealed class ReplicaAbsenceCount(TimeProvider time, Func<long> leaseTerm)
{
    private readonly Lock _gate = new();
    private long? _since;
    private long _term;

    /// <summary>Whether the last proof found no replica.</summary>
    public bool Counting
    {
        get
        {
            lock (_gate)
            {
                EndOlderTerm();
                return _since is not null;
            }
        }
    }

    public void Answered()
    {
        lock (_gate)
        {
            _since = null;
        }
    }

    /// <summary>A write that a replica confirmed on a later attempt takes back only the count it began itself: on a cluster another primary may still have no replica.</summary>
    public void Answered(long began)
    {
        lock (_gate)
        {
            _since = _since == began ? null : _since;
        }
    }

    /// <summary>How long no replica has answered, now that one more proof failed. A proof that began under an older lease counts from its end.</summary>
    public TimeSpan Unanswered(long began)
    {
        lock (_gate)
        {
            var from = EndOlderTerm() ? time.GetTimestamp() : began;
            _since ??= from;
            return time.GetElapsedTime(_since.Value);
        }
    }

    private bool EndOlderTerm()
    {
        var term = leaseTerm();
        if (term == _term)
        {
            return false;
        }

        _term = term;
        _since = null;
        return true;
    }
}
