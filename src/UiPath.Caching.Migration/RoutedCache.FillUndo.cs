using System.Collections.Concurrent;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>A generated value that was stored after a peer removed the key: the check before the store cannot see a removal that is told later, so the event takes the value back.</summary>
internal sealed partial class RoutedCache<T>
{
    private readonly BatchLoads _batchLoads = new();

    // Keys whose undo was sent while the store it takes back could still land: taken back once more when their window ends, unless this node replaces the value first.
    private readonly ConcurrentDictionary<string, bool> _takeAgain = new(StringComparer.Ordinal);
    private volatile RecentFills? _stored;
    private InvalidationRetrier? _undoneRetrier;
    private HeardCounts _allHeard = new(default);

    /// <summary>The fills a peer's removal takes back; null for a cache that hears no peers or has no origin.</summary>
    internal RecentFills? StoredFills => _stored;

    /// <summary>Test seam: from now on the cache keeps what it stored, as if it heard no peers.</summary>
    internal void TakeNothingBack() => _stored = null;

    // The cache without an origin keeps what it has: a removal that is late here could take a later write of a peer, which nothing can load again.
    private void RecordFills(IPathClient<T> library, ITopicProvider topics)
    {
        if (topics is NullTopicProvider || library.NoOrigin)
        {
            return;
        }

        _undoneRetrier = new InvalidationRetrier(_core, RetryBudget, (key, _) => PublishUndoneOnceAsync(key), () => PublishUndoneOnceAsync(null), CountPublishFailure);
        _stored = new RecentFills(_core.Clock, _core.Run, UndoFillAsync, FillUndone);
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
        if (_stored is not { } stored || !replaced)
        {
            return;
        }

        _takeAgain.TryRemove(key, out _);
        stored.Drop(key, mark);
        stored.HearOwn(key, mark);
    }

    /// <summary>The last fill remembered for each key of a batch that is about to be sent; null with none.</summary>
    private long[]? MarksOf(int count, Func<int, string> key)
    {
        if (_stored is not { Any: true } stored)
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
            if (announcement.TakesAgain && _pending.Holds(key))
            {
                _takeAgain[key] = true;
            }
        }
        else if (_stored is { } stored && !ReferenceEquals(announcement.Client, _source))
        {
            // The older client stores as it always did.
            stored.Add(key, committed);
            stored.Hear(key, HeardOf(state).Since(announcement.Heard));
        }
    }

    /// <summary>The cache's remove of the key as it goes now, in the key's lock, announced as an undo. It goes to the library client, which stored the value, whatever client the current route takes.</summary>
    private Task<string> UndoFillAsync(RecentFills.Due due, CancellationToken stopping)
    {
        var announcement = new Announcement { Undoes = true };
        return TakeBackAsync(due.Key, announcement, Take, stopping);

        bool Take()
        {
            // Asked before the undo settles, which may begin a window of its own.
            announcement.TakesAgain = _pending.Holds(due.Key);
            return _stored!.Take(due);
        }
    }

    /// <summary>The window of a key has ended. A store of unknown outcome can no longer land, so what it left after its undo is taken back now.</summary>
    private async ValueTask AnnounceSettledAsync(string key, EventCause cause)
    {
        if (_takeAgain.ContainsKey(key))
        {
            FillUndone(await TakeBackAsync(key, new Announcement { Undoes = true }, () => _takeAgain.TryRemove(key, out _), CancellationToken.None).ConfigureAwait(false));
            _takeAgain.TryRemove(key, out _);
        }

        await AnnounceChangeAsync(key, ClearRoute, cause).ConfigureAwait(false);
    }

    /// <summary>A write or removal of the key was noted for after an outage. Once it has landed, it has replaced what was stored before the note, and the peers are told.</summary>
    private Func<ValueTask> NotedChange(string key, EventCause cause)
    {
        var mark = _stored?.Mark(key) ?? 0;
        return () =>
        {
            _stored?.Drop(key, mark);
            return AnnounceChangeAsync(key, LibraryRoute, cause);
        };
    }

    private async Task<string> TakeBackAsync(string key, Announcement announcement, Func<bool> take, CancellationToken stopping)
    {
        var undo = new FillUndo(key, take);
        var outcome = WriteOutcome.NotSent;
        try
        {
            using var admission = Admit(out var admitted);
            if (!admitted.Stopped)
            {
                var route = admitted with { Path = RoutePath.Library, NoFallback = true };
                outcome = await MutateLockedAsync(key, route, undo, static (client, undo, token) => undo.RemoveAsync(client, token), guard: null, announcement, fill: null, stopping).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is CacheUnavailableException or OperationCanceledException)
        {
            // Refused by the route or ended by the stop; one that was sent has settled as unknown and is still announced.
            outcome = announcement.Route is null ? WriteOutcome.NotSent : WriteOutcome.Unknown;
        }

        if (announcement.Route is { } settled)
        {
            await AnnounceUndoneAsync(key, settled).ConfigureAwait(false);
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

    /// <summary>A get-or-add of the library's own batch stores what its generator made with no check of the key, so each key it made is remembered as a single fill is.</summary>
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<KeyValuePair<TState, T?>[]> LoadPlainBatchAsync<TState>(ILibraryBatch<T> batch, KeyValuePair<string, TState>[] entries, Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, CacheExpiry expiry, CancellationToken token)
        where TState : notnull
    {
        if (_stored is not { } stored)
        {
            return await batch.GetOrAddAsync(entries, generator, Resolve(expiry), token).ConfigureAwait(false);
        }

        PlainBatchLoad<TState>? load = PlainBatchLoad<TState>.Take(this, entries, generator);
        try
        {
            var loaded = await batch.GetOrAddAsync(entries, load.Generate, Resolve(expiry), token).ConfigureAwait(false);
            if (load.TryReuse())
            {
                load = null;
            }

            return loaded;
        }
        finally
        {
            load?.Settle(stored);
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
        private KeyValuePair<string, TState>[] _entries = [];
        private Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>>? _generator;
        private PeerChangeKinds[]? _heard;
        private Dictionary<string, int>? _places;
        private volatile bool _ended;
        private TState[] _asked = [];
        private KeyValuePair<TState, T?>[]? _made;

        private PlainBatchLoad() => Generate = GenerateAsync;

        public Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> Generate { get; }

        public static PlainBatchLoad<TState> Take(RoutedCache<T> owner, KeyValuePair<string, TState>[] entries, Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator)
        {
            var load = Interlocked.Exchange(ref Spare, null) ?? new PlainBatchLoad<TState>();
            (load._owner, load._entries, load._generator) = (owner, entries, generator);
            return load;
        }

        /// <summary>A load that found every key serves the next batch, so a hit allocates nothing. One whose generator ran may still be held by it.</summary>
        public bool TryReuse()
        {
            if (_heard is not null)
            {
                return false;
            }

            (_owner, _entries, _generator) = (null, [], null);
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

        /// <summary>Remembers the keys the library stored: of the states it asked for, those the generator made, each under its first key. A change is told to this load first and to the record next, so one of the two finds it.</summary>
        public void Settle(RecentFills stored)
        {
            _ended = true;
            var made = _made is { Length: > ScannedStates } || _entries.Length > ScannedStates ? MadeStates() : null;
            for (var i = 0; i < _entries.Length; i++)
            {
                // Taken out, so a later key of the same state finds nothing.
                if (made?.Remove(_entries[i].Value) ?? StoredScanned(i))
                {
                    stored.Add(_entries[i].Key, won: false, overwrites: true);
                    stored.Hear(_entries[i].Key, _heard![i]);
                }
            }

            _owner!._batchLoads.Close(this);
        }

        // The library asks for the first state of a key only, so the first place of the key is the one that counts.
        private Dictionary<string, int> Places()
        {
            var places = new Dictionary<string, int>(_entries.Length, StringComparer.Ordinal);
            for (var i = 0; i < _entries.Length; i++)
            {
                places.TryAdd(_entries[i].Key, i);
            }

            return places;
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
                if (_ended)
                {
                    // A batch that gave up before its generator began.
                    _owner._batchLoads.Close(this);
                }
            }

            _asked = states;
            return _made = await _generator!(states, token).ConfigureAwait(false);
        }
    }

    /// <summary>The command of one undo: it asks first whether this node changed the key since, and a second client is asked in the same lock.</summary>
    private sealed class FillUndo(string key, Func<bool> take)
    {
        private bool _taken;

        public ValueTask<WriteResult> RemoveAsync(IPathClient<T> client, CancellationToken token)
        {
            _taken = _taken || take();
            return _taken ? client.RemoveAsync(key, token) : ValueTask.FromResult<WriteResult>(Unchanged);
        }
    }
}
