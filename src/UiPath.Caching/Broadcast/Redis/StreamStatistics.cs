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
    private volatile bool _leaseEnded;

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

        var live = _clock.GetTimestamp() < snapshot.LeaseEnds;
        if (_observable is null)
        {
            if (live)
            {
                _leaseEnded = false;
                Push(snapshot);
            }

            return;
        }

        lock (_gate)
        {
            if (_stopped)
            {
                return;
            }

            if (live)
            {
                _leaseEnded = false;
            }

            if (!_streams.TryGetValue(snapshot.Stream, out var entry))
            {
                entry = RegisterStream(snapshot.Stream, _observable);
                _streams.Add(snapshot.Stream, entry);
            }

            var published = new PublishedSnapshot(snapshot);
            Reconcile(entry, published, _observable);
            Volatile.Write(ref entry.Published, published);
        }
    }

    /// <summary>Stops every reading at once; a later publish with a live lease reopens them.</summary>
    public void EndLease() => _leaseEnded = true;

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

    private void Reconcile(StreamEntry entry, PublishedSnapshot published, IObservableTelemetryProvider observable)
    {
        var snapshot = published.Snapshot;
        foreach (var departed in entry.Groups.Keys.Where(name => !published.ByName.ContainsKey(name)).ToList())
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

    private PublishedSnapshot? Fresh(StreamEntry entry, long now)
    {
        if (_stopped || _leaseEnded)
        {
            return null;
        }

        var published = Volatile.Read(ref entry.Published);
        return published is not null && now < published.Snapshot.LeaseEnds && _clock.GetElapsedTime(published.Snapshot.SampledAt, now) <= _maxAge ? published : null;
    }

    private double? ReadStream(StreamEntry entry, Func<StreamSnapshot, double> select) =>
        Fresh(entry, _clock.GetTimestamp()) is { } published ? select(published.Snapshot) : null;

    private double? ReadGroup(StreamEntry entry, string group, Func<GroupSnapshot, DateTimeOffset, double?> select) =>
        Fresh(entry, _clock.GetTimestamp()) is { } published && published.ByName.TryGetValue(group, out var found) ? select(found, _clock.GetUtcNow()) : null;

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

    private sealed class PublishedSnapshot
    {
        public PublishedSnapshot(StreamSnapshot snapshot)
        {
            Snapshot = snapshot;
            ByName = new Dictionary<string, GroupSnapshot>(snapshot.Groups.Count, StringComparer.Ordinal);
            foreach (var group in snapshot.Groups)
            {
                ByName[group.Name] = group;
            }
        }

        public StreamSnapshot Snapshot { get; }

        public Dictionary<string, GroupSnapshot> ByName { get; }
    }

    private sealed class StreamEntry
    {
        public PublishedSnapshot? Published;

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
