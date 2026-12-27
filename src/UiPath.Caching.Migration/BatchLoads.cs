namespace UiPath.Caching.Migration;

/// <summary>The batch loads of one cache that run now. A change of a key costs one read while there is none.</summary>
internal sealed class BatchLoads
{
    private readonly Lock _gate = new();
    private readonly List<IBatchLoad> _open = [];
    private int _count;

    public void Open(IBatchLoad load)
    {
        lock (_gate)
        {
            _open.Add(load);
            Volatile.Write(ref _count, _open.Count);
        }
    }

    public void Close(IBatchLoad load)
    {
        lock (_gate)
        {
            _open.Remove(load);
            Volatile.Write(ref _count, _open.Count);
        }
    }

    public void Hear(string? key, PeerChangeKinds change)
    {
        if (change == PeerChangeKinds.None || Volatile.Read(ref _count) == 0)
        {
            return;
        }

        lock (_gate)
        {
            foreach (var load in _open)
            {
                load.Hear(key, change);
            }
        }
    }
}
