namespace UiPath.Caching.FeatureFlags;

/// <summary>A setting per group, read in the background for every group and cached, so a call reads a field and never awaits.</summary>
internal sealed class PolledGroups<T> : IPolledSource
{
    private readonly Dictionary<string, Slot> _slots = [with(StringComparer.Ordinal)];
    private readonly GroupReading<T> _unread = new(default!, false, null);
    private readonly Func<string, CancellationToken, ValueTask<T>> _read;
    private readonly PollLoop _loop;

    public PolledGroups(IEnumerable<string> groups, Func<string, CancellationToken, ValueTask<T>> read, TimeSpan interval, TimeProvider time)
    {
        _read = read;
        foreach (var group in groups)
        {
            _slots.TryAdd(group, new Slot(_unread));
        }

        _loop = new PollLoop(interval, time, RefreshAsync);
    }

    /// <summary>Raised, on the polling thread, with each group whose value, read state or failure state changed.</summary>
    public event Action<string>? Changed;

    public Task FirstRefresh => _loop.FirstRefresh;

    /// <summary>A group that was not named at build reads as not yet read.</summary>
    public GroupReading<T> Get(string group) => _slots.TryGetValue(group, out var slot) ? slot.Current : _unread;

    /// <summary>Reads every group once. A read that throws keeps the last value of its group and marks it failed.</summary>
    public async ValueTask RefreshAsync(CancellationToken cancellationToken)
    {
        foreach (var (group, slot) in _slots)
        {
            var before = slot.Current;
            var after = await ReadAsync(before, group, cancellationToken).ConfigureAwait(false);
            slot.Current = after;
            if (!Same(before, after))
            {
                Raise(group);
            }
        }
    }

    public void Start(CancellationToken cancellationToken) => _loop.Start(cancellationToken);

    public ValueTask DisposeAsync() => _loop.DisposeAsync();

    private static bool Same(GroupReading<T> before, GroupReading<T> after) =>
        before.Read == after.Read && before.Failed == after.Failed && EqualityComparer<T>.Default.Equals(before.Value, after.Value);

    private async ValueTask<GroupReading<T>> ReadAsync(GroupReading<T> before, string group, CancellationToken cancellationToken)
    {
        try
        {
            return new GroupReading<T>(await _read(group, cancellationToken).ConfigureAwait(false), true, null);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return new GroupReading<T>(before.Value, before.Read, ex);
        }
    }

    private void Raise(string group)
    {
        try
        {
            Changed?.Invoke(group);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // A handler that throws must not stop the other groups from being read.
        }
    }

    private sealed class Slot(GroupReading<T> initial)
    {
        private volatile GroupReading<T> _current = initial;

        public GroupReading<T> Current
        {
            get => _current;
            set => _current = value;
        }
    }
}
