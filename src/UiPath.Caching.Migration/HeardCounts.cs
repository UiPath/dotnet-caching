namespace UiPath.Caching.Migration;

/// <summary>Counts each change heard. Mutable: held in a field, never copied.</summary>
internal struct HeardCounts
{
    private long _removals;
    private long _writes;
    private long _undos;

    public HeardMark Mark => new(Volatile.Read(ref _removals), Volatile.Read(ref _writes), Volatile.Read(ref _undos));

    public void Add(PeerChange change)
    {
        switch (change)
        {
            case PeerChange.Removal:
                Interlocked.Increment(ref _removals);
                break;
            case PeerChange.Write:
                Interlocked.Increment(ref _writes);
                break;
            case PeerChange.Undo:
                Interlocked.Increment(ref _undos);
                break;
        }
    }
}
