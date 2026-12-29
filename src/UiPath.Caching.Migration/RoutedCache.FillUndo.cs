using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>A generated value that was stored after a peer removed the key: the check before the store cannot see a removal that is told later, so the event takes the value back.</summary>
internal sealed partial class RoutedCache<T>
{
    private readonly BatchLoads _batchLoads = new();
    private volatile RecentFills? _stored;
    private volatile RecentFills? _batchStored;
    private InvalidationRetrier? _undoneRetrier;
    private HeardCounts _allHeard = new(default);

    /// <summary>The fills a peer's removal takes back; null for a cache that hears no peers or has no origin.</summary>
    internal RecentFills? StoredFills => _stored;

    /// <summary>Test seam: from now on the cache keeps what it stored, as if it heard no peers.</summary>
    internal void TakeNothingBack() => _stored = _batchStored = null;

    // The cache without an origin keeps what it has: a removal that is late here could take a later write of a peer, which nothing can load again.
    private void RecordFills(IPathClient<T> library, ITopicProvider topics)
    {
        if (library.NoOrigin)
        {
            return;
        }

        _undoneRetrier = new InvalidationRetrier(_core, RetryBudget, (key, _) => PublishUndoneOnceAsync(key), () => PublishUndoneOnceAsync(null), CountPublishFailure);
        var fills = new RecentFills(_core.Clock, _core.Run, UndoFillAsync, FillUndone);

        // With no peers only this node's own changes take a fill back, and only a batch stores with no check of them.
        _batchStored = fills;
        _stored = topics is NullTopicProvider ? null : fills;
    }

    /// <summary>How long an event is sent again: for as long as a peer may hold a local copy, or remembers a fill that the event takes back.</summary>
    private TimeSpan RetryBudget() => _stored is not null && _registration.LocalCap < RecentFills.Lifetime ? RecentFills.Lifetime : _registration.LocalCap;

    private void PeerChanged(string key, PeerChangeKinds change)
    {
        _keys.Hear(key, change);
        _batchLoads.Hear(key, change);
        _stored?.Hear(key, change);
    }

    private void PeerChangedAll(PeerChangeKinds change)
    {
        _allHeard.Add(change);
        _batchLoads.Hear(null, change);
        _stored?.HearAll(change);
    }

    private HeardMark HeardOf(KeyState state) => state.Heard + _allHeard.Mark;

    /// <summary>Under the key's lock: this node changed the key. A fill remembered by <paramref name="mark"/> has nothing left to take back once the value was <paramref name="replaced"/>. A batch that stores with no check of the key finds the change as it finds a peer's removal, but for one that <paramref name="keepsValue"/>.</summary>
    private void NoteOwnChange(string key, bool replaced, bool keepsValue, KeyState state, long mark)
    {
        if (keepsValue)
        {
            return;
        }

        state.Hear(PeerChangeKinds.Removal);
        _batchLoads.Hear(key, PeerChangeKinds.Removal);
        if (_batchStored is not { } stored || !replaced)
        {
            return;
        }

        stored.Drop(key, mark);
        stored.HearOwn(key, mark);
    }

    /// <summary>The last fill remembered for each key of a batch that is about to be sent; null with none.</summary>
    private long[]? MarksOf(int count, Func<int, string> key)
    {
        if (_batchStored is not { Any: true } stored)
        {
            return null;
        }

        var marks = new long[count];
        for (var i = 0; i < count; i++)
        {
            marks[i] = stored.Mark(key(i));
        }

        return marks;
    }

    /// <summary>Under the key's lock, once a command has settled: a generated value the library took is remembered, and what was heard while it ran counts at once.</summary>
    private void NoteStored(string key, bool committed, KeyState state, Announcement announcement)
    {
        if (!announcement.Generated || !announcement.StoresValue)
        {
            NoteOwnChange(key, committed, announcement.Effect.KeepsValue, state, announcement.Mark);
        }
        else if (_stored is { } stored && !ReferenceEquals(announcement.Client, _source))
        {
            // The older client stores as it always did. A fill that an instance move checked against the read is remembered too: a clear leaves no trace of a key it did not find.
            stored.Add(key, committed);
            stored.Hear(key, HeardOf(state).Since(announcement.Heard));
        }
    }

    /// <summary>The cache's remove of the key as it goes now, in the key's lock, announced as an undo. It goes to the library client, which stored the value, whatever client the current route takes.</summary>
    private async Task<string> UndoFillAsync(RecentFills.Due due, CancellationToken stopping)
    {
        var undo = new FillUndo(_batchStored!, due);
        var announcement = new Announcement { Undoes = true };
        var outcome = WriteOutcome.NotSent;
        try
        {
            using var admission = Admit(out var admitted);
            if (!admitted.Stopped)
            {
                var route = admitted with { Path = RoutePath.Library, NoFallback = true };
                outcome = await MutateLockedAsync(due.Key, route, undo, static (client, undo, token) => undo.RemoveAsync(client, token), guard: null, announcement, fill: null, stopping).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is CacheUnavailableException or OperationCanceledException)
        {
            // Refused by the route or ended by the stop; one that was sent has settled as unknown and is still announced.
            outcome = announcement.Route is null ? WriteOutcome.NotSent : WriteOutcome.Unknown;
        }

        if (announcement.Route is { } settled)
        {
            await AnnounceUndoneAsync(due.Key, settled).ConfigureAwait(false);
        }

        if (outcome == WriteOutcome.NotSent)
        {
            _core.LogFillKept(_registration.Name);
        }

        return outcome switch
        {
            WriteOutcome.Committed => RecentFills.Undone,
            WriteOutcome.NotSent => RecentFills.Refused,
            WriteOutcome.Unknown => RecentFills.Unknown,
            _ => RecentFills.Superseded,
        };
    }

    /// <summary>A write or removal of the key was noted for after an outage. Once it has landed, it has replaced what was stored before the note, and the peers are told.</summary>
    private Func<ValueTask> NotedChange(string key, EventCause cause)
    {
        var mark = _batchStored?.Mark(key) ?? 0;
        return () =>
        {
            _batchStored?.Drop(key, mark);
            return AnnounceChangeAsync(key, LibraryRoute, cause);
        };
    }

    private async ValueTask AnnounceUndoneAsync(string key, Route route)
    {
        var bridged = PublishBridgeAsync(BridgeMessageKind.Key, key).AsTask();
        if (!await PublishUndoneOnceAsync(key).ConfigureAwait(false))
        {
            CountPublishFailure(route);
            _undoneRetrier!.ReportKey(key, route);
        }

        await bridged.ConfigureAwait(false);
    }

    /// <summary>One send of an undone key, or of the clear that stands for too many of them, on every topic whose nodes may have read the value: published only once each took it.</summary>
    private async ValueTask<bool> PublishUndoneOnceAsync(string? key)
    {
        if (_publisher is not { } publisher)
        {
            return false;
        }

        var channel = _instanceChannel;
        var state = channel?.State;
        var sends = new List<Task<bool>>();
        if (state is null || InstanceBroadcastPlan.Publishes(state, RecordSide.Src))
        {
            sends.Add(TryPublishUndoneAsync(publisher, _topic, key).AsTask());
        }

        if (_direct is { } direct)
        {
            sends.Add(TryPublishUndoneAsync(publisher, direct.Key, key).AsTask());
        }

        if (channel is not null && (state is null || InstanceBroadcastPlan.Publishes(state, RecordSide.Dst)))
        {
            sends.Add(TryPublishAsync((Channel: channel, Key: key, _core.Clock), static s => s.Channel.PublishAsync(s.Key, s.Clock, EventCause.Undo)).AsTask());
        }

        // The versions of a cache that share a standard key read the same value.
        if (_versions is { SharesStandardKeys: true } versions)
        {
            sends.AddRange(versions.Others.Select(version => TopicOf(version).PublishUndoneAsync(key).AsTask()));
        }

        return !(await Task.WhenAll(sends).ConfigureAwait(false)).Contains(false);
    }

    private ValueTask<bool> TryPublishUndoneAsync(CacheEventPublisher publisher, TopicKey topic, string? key) =>
        TryPublishAsync((Publisher: publisher, Topic: topic, Key: key, _core.Clock), static s => s.Publisher.RemovalAsync(s.Key, s.Topic, s.Clock, EventCause.Undo));

    private Task FlushUndoneAsync() => _undoneRetrier?.FlushAsync() ?? Task.CompletedTask;

    private void FillUndone(string result) => RouterTelemetry.CountFillUndone(_registration.Name, _registration.Group, result);

    /// <summary>A get-or-add of the library's own batch stores what its generator made with no check of the key. So a value whose key changed while the generator ran is not handed to it, and each key it stored is remembered as a single fill is.</summary>
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<KeyValuePair<TState, T?>[]> LoadPlainBatchAsync<TState>(ILibraryBatch<T> batch, KeyValuePair<string, TState>[] entries, Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, CacheExpiry expiry, CancellationToken token)
        where TState : notnull
    {
        if (_library.NoOrigin)
        {
            return await batch.GetOrAddAsync(entries, generator, Resolve(expiry), token).ConfigureAwait(false);
        }

        PlainBatchLoad<TState>? load = PlainBatchLoad<TState>.Take(this, batch, entries, generator);
        try
        {
            var loaded = load.Answer(await batch.GetOrAddAsync(entries, load.Generate, Resolve(expiry), token).ConfigureAwait(false));
            if (load.TryReuse())
            {
                load = null;
            }

            return loaded;
        }
        finally
        {
            load?.Settle(_batchStored);
        }
    }

    /// <summary>One plain batch: open from the start of its generator, which a read that finds every key never runs, to the end of the store.</summary>
    private sealed class PlainBatchLoad<TState> : IBatchLoad
        where TState : notnull
    {
        private const int ScannedStates = 16;
        private const int ScannedKeys = 64;

        private static PlainBatchLoad<TState>? Spare;

        private RoutedCache<T>? _owner;
        private ILibraryBatch<T>? _batch;
        private KeyValuePair<string, TState>[] _entries = [];
        private Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>>? _generator;
        private PeerChangeKinds[]? _heard;
        private Dictionary<string, int>? _places;
        private volatile bool _ended;
        private TState[] _asked = [];
        private KeyValuePair<TState, T?>[]? _made;
        private string[]? _redisKeys;
        private Dictionary<TState, T?>? _unstored;
        private long _epochAtStart;

        private PlainBatchLoad() => Generate = GenerateAsync;

        public Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> Generate { get; }

        public static PlainBatchLoad<TState> Take(RoutedCache<T> owner, ILibraryBatch<T> batch, KeyValuePair<string, TState>[] entries, Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator)
        {
            var load = Interlocked.Exchange(ref Spare, null) ?? new PlainBatchLoad<TState>();
            (load._owner, load._batch, load._entries, load._generator) = (owner, batch, entries, generator);
            return load;
        }

        /// <summary>A load that found every key serves the next batch, so a hit allocates nothing. One whose generator ran may still be held by it.</summary>
        public bool TryReuse()
        {
            if (_heard is not null)
            {
                return false;
            }

            (_owner, _batch, _entries, _generator) = (null, null, [], null);
            Volatile.Write(ref Spare, this);
            return true;
        }

        public void Hear(string? key, PeerChangeKinds change)
        {
            if (key is not null && _entries.Length > ScannedKeys)
            {
                if ((_places ??= Places()).TryGetValue(key, out var place))
                {
                    _heard![place] |= change;
                }

                return;
            }

            for (var i = 0; i < _entries.Length; i++)
            {
                if (key is null || string.Equals(_entries[i].Key, key, StringComparison.Ordinal))
                {
                    _heard![i] |= change;
                }
            }
        }

        /// <summary>What the library answered, with the made value of each key that was left out of its store.</summary>
        public KeyValuePair<TState, T?>[] Answer(KeyValuePair<TState, T?>[] loaded)
        {
            if (_unstored is not { } unstored)
            {
                return loaded;
            }

            for (var i = 0; i < loaded.Length; i++)
            {
                if (unstored.TryGetValue(loaded[i].Key, out var value))
                {
                    loaded[i] = new KeyValuePair<TState, T?>(loaded[i].Key, value);
                }
            }

            return loaded;
        }

        /// <summary>Remembers the keys the library stored: of the states it asked for, those the generator made, each under its first key. A change is told to this load first and to the record next, so one of the two finds it.</summary>
        public void Settle(RecentFills? stored)
        {
            _ended = true;
            if (stored is not null && _heard is not null)
            {
                Remember(stored);
            }

            _owner!._batchLoads.Close(this);
        }

        // What was heard so far is told with each key, since the later keys of a large batch can push it out of the record. The changes are read again once every key is remembered, so a change that is told in between is found by one of the two.
        private void Remember(RecentFills stored)
        {
            ForEachStored(stored, HeardByRedisKey(), remembers: true);
            if (HeardByRedisKey() is { } heard)
            {
                ForEachStored(stored, heard, remembers: false);
            }
        }

        /// <summary>What was heard of each Redis key, for all its places together; null when nothing was.</summary>
        private Dictionary<string, PeerChangeKinds>? HeardByRedisKey()
        {
            if (Array.TrueForAll(_heard!, static heard => heard == PeerChangeKinds.None))
            {
                return null;
            }

            var heard = new Dictionary<string, PeerChangeKinds>(StringComparer.Ordinal);
            var redisKeys = _redisKeys ??= RedisKeys();
            for (var i = 0; i < redisKeys.Length; i++)
            {
                heard[redisKeys[i]] = heard.GetValueOrDefault(redisKeys[i]) | _heard![i];
            }

            return heard;
        }

        /// <summary>Remembers each key the library stored, if <paramref name="remembers"/>, and tells the record what was <paramref name="heard"/> of its Redis key.</summary>
        private void ForEachStored(RecentFills stored, Dictionary<string, PeerChangeKinds>? heard, bool remembers)
        {
            var made = _made is { Length: > ScannedStates } || _entries.Length > ScannedStates ? MadeStates() : null;
            for (var i = 0; i < _entries.Length; i++)
            {
                // Taken out, so a later key of the same state finds nothing.
                if (!(made?.Remove(_entries[i].Value) ?? StoredScanned(i)))
                {
                    continue;
                }

                if (remembers)
                {
                    stored.Add(_entries[i].Key, won: false, overwrites: true);
                }

                if (heard is not null)
                {
                    stored.Hear(_entries[i].Key, heard[_redisKeys![i]]);
                }
            }
        }

        // One place of each key is enough: what was heard is read for all places of a Redis key together.
        private Dictionary<string, int> Places()
        {
            var places = new Dictionary<string, int>(_entries.Length, StringComparer.Ordinal);
            for (var i = 0; i < _entries.Length; i++)
            {
                places.TryAdd(_entries[i].Key, i);
            }

            return places;
        }

        private string[] RedisKeys() => Array.ConvertAll(_entries, entry => _batch!.RedisKeyOf(entry.Key));

        /// <summary>The made values without those whose Redis key changed since the generator began, which a load of the key alone would not store either.</summary>
        private KeyValuePair<TState, T?>[]? LeaveOutChanged(KeyValuePair<TState, T?>[]? made)
        {
            _unstored = null;
            var cleared = _owner!._epoch.Value != _epochAtStart;
            if (made is null || (!cleared && Array.TrueForAll(_heard!, static heard => heard == PeerChangeKinds.None)))
            {
                return made;
            }

            // The library stores a state under the Redis key of its first place, and asks for the first such state of a Redis key only.
            var redisKeys = _redisKeys ??= RedisKeys();
            var changed = redisKeys.Where((_, i) => cleared || _heard![i] != PeerChangeKinds.None).ToHashSet(StringComparer.Ordinal);
            var keyOfState = new Dictionary<TState, string>(_entries.Length);
            for (var i = 0; i < _entries.Length; i++)
            {
                keyOfState.TryAdd(_entries[i].Value, redisKeys[i]);
            }

            HashSet<TState> asked = [.. _asked];
            var kept = new List<KeyValuePair<TState, T?>>(made.Length);
            var leftOut = new Dictionary<string, T?>(StringComparer.Ordinal);
            foreach (var pair in made)
            {
                // The library passes over an answer for a state it did not ask for.
                if (!asked.Contains(pair.Key) || !changed.Contains(keyOfState[pair.Key]))
                {
                    kept.Add(pair);
                }
                else
                {
                    // The first answer for a state counts.
                    leftOut.TryAdd(keyOfState[pair.Key], pair.Value);
                }
            }

            _unstored = keyOfState.Where(pair => leftOut.ContainsKey(pair.Value)).ToDictionary(static pair => pair.Key, pair => leftOut[pair.Value]);
            return [.. kept];
        }

        private HashSet<TState> MadeStates()
        {
            HashSet<TState> asked = [.. _asked];

            // The first answer for a state counts.
            return [.. (_made ?? []).Where(pair => asked.Remove(pair.Key) && Keeps(pair.Value)).Select(static pair => pair.Key)];
        }

        private bool StoredScanned(int index)
        {
            var states = EqualityComparer<TState>.Default;
            var state = _entries[index].Value;
            for (var i = 0; i < index; i++)
            {
                if (states.Equals(_entries[i].Value, state))
                {
                    return false;
                }
            }

            if (Array.IndexOf(_asked, state) < 0)
            {
                return false;
            }

            var made = _made ?? [];
            var first = 0;
            while (first < made.Length && !states.Equals(made[first].Key, state))
            {
                first++;
            }

            return first < made.Length && Keeps(made[first].Value);
        }

        private bool Keeps(T? value) => _owner!.CacheNullValues || !CacheValueHelpers.IsDefault(value);

        private async Task<KeyValuePair<TState, T?>[]> GenerateAsync(TState[] states, CancellationToken token)
        {
            if (_heard is null)
            {
                _heard = new PeerChangeKinds[_entries.Length];
                _owner!._batchLoads.Open(this);
                _epochAtStart = _owner._epoch.Value;
                if (_ended)
                {
                    // A batch that gave up before its generator began.
                    _owner._batchLoads.Close(this);
                }
            }

            // A copy: the generator may write to the array it gets.
            _asked = [.. states];
            return _made = LeaveOutChanged(await _generator!(states, token).ConfigureAwait(false))!;
        }
    }

    /// <summary>The command of one undo: it asks first whether this node changed the key since, and a second client is asked in the same lock.</summary>
    private sealed class FillUndo(RecentFills stored, RecentFills.Due due)
    {
        private bool _taken;

        public ValueTask<WriteResult> RemoveAsync(IPathClient<T> client, CancellationToken token)
        {
            _taken = _taken || stored.Take(due);
            return _taken ? client.RemoveAsync(due.Key, token) : ValueTask.FromResult<WriteResult>(Unchanged);
        }
    }
}
