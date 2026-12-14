using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Broadcast.Redis;

/// <summary>Reports the latest snapshot of each stream as gauges read on collection, or through TrackMetric on a push-only provider.</summary>
internal sealed class StreamStatistics : IDisposable
{
    private const string StreamTag = "stream";
    private const string GroupTag = "group";
    private const int StalePeriods = 2;

    private readonly ICachingTelemetryProvider _telemetryProvider;
    private readonly IObservableTelemetryProvider? _observable;
    private readonly TimeProvider _clock;
    private readonly TimeSpan _maxAge;
    private readonly Dictionary<RedisKey, StreamEntry> _streams = [];
    private readonly Lock _gate = new();
    private volatile bool _stopped;

    public StreamStatistics(ICachingTelemetryProvider telemetryProvider, TimeProvider clock, TimeSpan period)
    {
        _telemetryProvider = telemetryProvider;
        _clock = clock;
        _maxAge = period * StalePeriods;
        ObservableTelemetry.TryGet(telemetryProvider, out _observable);
    }

    public void Publish(StreamSnapshot snapshot)
    {
        if (_stopped)
        {
            return;
        }

        if (_observable is null)
        {
            Push(snapshot);
            return;
        }

        lock (_gate)
        {
            if (_stopped)
            {
                return;
            }

            if (!_streams.TryGetValue(snapshot.Stream, out var entry))
            {
                entry = RegisterStream(snapshot.Stream, _observable);
                _streams.Add(snapshot.Stream, entry);
            }

            Reconcile(entry, snapshot, _observable);
            Volatile.Write(ref entry.Snapshot, snapshot);
        }
    }

    public void Remove(RedisKey stream)
    {
        lock (_gate)
        {
            if (_streams.Remove(stream, out var entry))
            {
                entry.Release();
            }
        }
    }

    public void Remove(RedisKey stream, string group)
    {
        lock (_gate)
        {
            if (_streams.TryGetValue(stream, out var entry) && entry.Groups.Remove(group, out var handles))
            {
                DisposeAll(handles);
            }
        }
    }

    /// <summary>Removes every stream that is not in <paramref name="present"/>.</summary>
    public void RemoveExcept(IReadOnlySet<RedisKey> present)
    {
        lock (_gate)
        {
            foreach (var stream in _streams.Keys.Where(key => !present.Contains(key)).ToList())
            {
                _streams.Remove(stream, out var entry);
                entry!.Release();
            }
        }
    }

    public void StopPublishing() => _stopped = true;

    public void Dispose()
    {
        _stopped = true;
        lock (_gate)
        {
            foreach (var entry in _streams.Values)
            {
                entry.Release();
            }

            _streams.Clear();
        }
    }

    private static void DisposeAll(List<IDisposable> handles)
    {
        foreach (var handle in handles)
        {
            try
            {
                handle.Dispose();
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // The remaining registrations are still disposed.
            }
        }
    }

    private static TelemetryTags<string> StreamTags(RedisKey stream) => [new(StreamTag, stream.ToString())];

    private static TelemetryTags<string> GroupTags(RedisKey stream, string group) => [new(StreamTag, stream.ToString()), new(GroupTag, group)];

    private static GroupSnapshot? Find(StreamSnapshot snapshot, string group)
    {
        var groups = snapshot.Groups;
        for (var i = 0; i < groups.Count; i++)
        {
            if (string.Equals(groups[i].Name, group, StringComparison.Ordinal))
            {
                return groups[i];
            }
        }

        return null;
    }

    private static double AgeSeconds(DateTimeOffset lastDelivered, DateTimeOffset now) => Math.Max(0, (now - lastDelivered).TotalSeconds);

    private StreamEntry RegisterStream(RedisKey stream, IObservableTelemetryProvider observable)
    {
        var entry = new StreamEntry();
        var tags = StreamTags(stream);
        try
        {
            entry.Registrations.Add(observable.RegisterObservableGauge(Metrics.StreamLength, () => ReadStream(entry, static s => s.Length), tags));
            entry.Registrations.Add(observable.RegisterObservableGauge(Metrics.StreamConsumerGroupCount, () => ReadStream(entry, static s => s.ConsumerGroupCount), tags));
            entry.Registrations.Add(observable.RegisterObservableGauge(Metrics.StreamRadixTreeKeys, () => ReadStream(entry, static s => s.RadixTreeKeys), tags));
            entry.Registrations.Add(observable.RegisterObservableGauge(Metrics.StreamRadixTreeNodes, () => ReadStream(entry, static s => s.RadixTreeNodes), tags));
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            DisposeAll(entry.Registrations);
            throw;
        }

        return entry;
    }

    private void Reconcile(StreamEntry entry, StreamSnapshot snapshot, IObservableTelemetryProvider observable)
    {
        foreach (var departed in entry.Groups.Keys.Where(name => Find(snapshot, name) is null).ToList())
        {
            entry.Groups.Remove(departed, out var handles);
            DisposeAll(handles!);
        }

        for (var i = 0; i < snapshot.Groups.Count; i++)
        {
            var name = snapshot.Groups[i].Name;
            if (!entry.Groups.ContainsKey(name))
            {
                entry.Groups.Add(name, RegisterGroup(entry, snapshot.Stream, name, observable));
            }
        }
    }

    private List<IDisposable> RegisterGroup(StreamEntry entry, RedisKey stream, string group, IObservableTelemetryProvider observable)
    {
        var handles = new List<IDisposable>(7);
        var tags = GroupTags(stream, group);
        try
        {
            handles.Add(observable.RegisterObservableGauge(Metrics.StreamGroupLag, () => ReadGroup(entry, group, static (g, _) => g.Lag), tags));
            handles.Add(observable.RegisterObservableGauge(Metrics.StreamGroupPendingMessageCount, () => ReadGroup(entry, group, static (g, _) => g.Pending), tags));
            handles.Add(observable.RegisterObservableGauge(Metrics.StreamGroupEntriesRead, () => ReadGroup(entry, group, static (g, _) => g.EntriesRead), tags));
            handles.Add(observable.RegisterObservableGauge(Metrics.StreamGroupConsumerCount, () => ReadGroup(entry, group, static (g, _) => g.ConsumerCount), tags));
            handles.Add(observable.RegisterObservableGauge(Metrics.StreamGroupLastDeliveredAge, () => ReadGroup(entry, group, static (g, now) => g.LastDelivered is { } delivered ? AgeSeconds(delivered, now) : null), tags));
            handles.Add(observable.RegisterObservableGauge(Metrics.StreamGroupConsumersMaxIdle, () => ReadGroup(entry, group, static (g, _) => g.ConsumersMaxIdleSeconds), tags));
            handles.Add(observable.RegisterObservableGauge(Metrics.StreamGroupConsumersPending, () => ReadGroup(entry, group, static (g, _) => g.ConsumersPending), tags));
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            DisposeAll(handles);
            throw;
        }

        return handles;
    }

    private StreamSnapshot? Fresh(StreamEntry entry, DateTimeOffset now)
    {
        if (_stopped)
        {
            return null;
        }

        var snapshot = Volatile.Read(ref entry.Snapshot);
        return snapshot is not null && now < snapshot.LeaseEnds && now - snapshot.SampledAt <= _maxAge ? snapshot : null;
    }

    private double? ReadStream(StreamEntry entry, Func<StreamSnapshot, double> select) =>
        Fresh(entry, _clock.GetUtcNow()) is { } snapshot ? select(snapshot) : null;

    private double? ReadGroup(StreamEntry entry, string group, Func<GroupSnapshot, DateTimeOffset, double?> select)
    {
        var now = _clock.GetUtcNow();
        return Fresh(entry, now) is { } snapshot && Find(snapshot, group) is { } found ? select(found, now) : null;
    }

    private void Push(StreamSnapshot snapshot)
    {
        var streamTags = StreamTags(snapshot.Stream);
        Track(Metrics.StreamLength, snapshot.Length, streamTags);
        Track(Metrics.StreamConsumerGroupCount, snapshot.ConsumerGroupCount, streamTags);
        Track(Metrics.StreamRadixTreeKeys, snapshot.RadixTreeKeys, streamTags);
        Track(Metrics.StreamRadixTreeNodes, snapshot.RadixTreeNodes, streamTags);
        var now = _clock.GetUtcNow();
        foreach (var group in snapshot.Groups)
        {
            var tags = GroupTags(snapshot.Stream, group.Name);
            if (group.Lag is { } lag)
            {
                Track(Metrics.StreamGroupLag, lag, tags);
            }

            Track(Metrics.StreamGroupPendingMessageCount, group.Pending, tags);
            if (group.EntriesRead is { } entriesRead)
            {
                Track(Metrics.StreamGroupEntriesRead, entriesRead, tags);
            }

            Track(Metrics.StreamGroupConsumerCount, group.ConsumerCount, tags);
            if (group.LastDelivered is { } delivered)
            {
                Track(Metrics.StreamGroupLastDeliveredAge, AgeSeconds(delivered, now), tags);
            }

            if (group.ConsumersMaxIdleSeconds is { } maxIdle)
            {
                Track(Metrics.StreamGroupConsumersMaxIdle, maxIdle, tags);
            }

            if (group.ConsumersPending is { } consumersPending)
            {
                Track(Metrics.StreamGroupConsumersPending, consumersPending, tags);
            }
        }
    }

    private void Track(string name, double value, TelemetryTags<string> tags)
    {
        try
        {
            _telemetryProvider.TrackMetric(name, value, tags);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // One failing field must not stop the others.
        }
    }

    private sealed class StreamEntry
    {
        public StreamSnapshot? Snapshot;

        public List<IDisposable> Registrations { get; } = [];

        public Dictionary<string, List<IDisposable>> Groups { get; } = [];

        public void Release()
        {
            StreamStatistics.DisposeAll(Registrations);
            foreach (var handles in Groups.Values)
            {
                StreamStatistics.DisposeAll(handles);
            }

            Groups.Clear();
        }
    }
}
