namespace UiPath.Caching.Migration;

/// <summary>Counts each change heard. Mutable: held in a field, never copied.</summary>
internal struct HeardCounts(HeardMark start)
{
    private long _removals = start.Removals;
    private long _writes = start.Writes;
    private long _undos = start.Undos;

    public HeardMark Mark => new(Volatile.Read(ref _removals), Volatile.Read(ref _writes), Volatile.Read(ref _undos));

    public void Add(PeerChangeKinds change)
    {
        switch (change)
        {
            case PeerChangeKinds.Removal:
                Interlocked.Increment(ref _removals);
                break;
            case PeerChangeKinds.Write:
                Interlocked.Increment(ref _writes);
                break;
            case PeerChangeKinds.Undo:
                Interlocked.Increment(ref _undos);
                break;
        }
    }
}
