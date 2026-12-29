using System.Collections.Concurrent;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

internal sealed partial class RoutedCache<T> : IRouterParticipant, IInstanceReceiver, ICache<T>, IDisposable
    where T : class
{
    /// <summary>A command that changed nothing (a create that found the key held): neither retried on the other client nor settled.</summary>
    private const WriteOutcome Unchanged = (WriteOutcome)(-1);

    private static readonly Route ClearRoute = new(RoutePath.Source, Route.Flag);
    private static readonly Route LibraryRoute = new(RoutePath.Library, Route.Flag);
    /// <summary>What the local tier holds for a cached null, which it cannot hold itself.</summary>
    private static readonly object NullMarker = new();

    private readonly RouterCore _core;
    private readonly bool _moveManaged;
    private readonly bool _sourceClearAttested;
    private readonly bool _inKeyMoveGroup;
    private readonly RouterCacheRegistration<T> _registration;
    private readonly GroupCutover? _cutover;
    private readonly SourcePathClient<T> _source;
    private readonly IInPlaceSourceCache<T>? _inPlaceSource;
    private readonly TopicKey _topic;
    private readonly string _eventName;
    private readonly CacheEpoch _epoch = new();
    private readonly ConcurrentDictionary<string, SharedLoad<LoadResult>> _flights = new(StringComparer.Ordinal);
    private readonly KeyGates _keys = new();
    private readonly WriteFence _fence = new();
    private readonly PendingMutations _pending;
    private readonly InvalidationRetrier _retrier;
    private readonly VersionUnion? _versions;
    private readonly VersionRegistry.ServingStamp? _versionStamp;
    private readonly VersionedRedisKeys? _versionedKeys;
    private readonly ConcurrentDictionary<string, VersionTopic> _versionTopics = new(StringComparer.Ordinal);
    private readonly VersionDeleteRetries? _versionDeletes;
    private IVersionSweep? _sweep;
    /// <summary>The plain source while it may answer a batch read; null once it answered that it has none, and for an in-place source, which has its own.</summary>
    private volatile ISourceCache<T>? _batchSource;
    private volatile IPathClient<T> _library = UnavailablePathClient<T>.Instance;
    private volatile CacheEventPublisher? _publisher;
    private IDisposable? _subscription;
    private ITopic<ICacheEvent>? _topicHandle;
    private DirectPeerTopic? _direct;
    private volatile InstanceChannel? _instanceChannel;
    private volatile RemovalMerger? _removals;
    private VersionClients<IPathClient<T>>? _versionClients;
    private ITopicProvider? _topics;
    private ICacheEventFactory? _events;
    private int _attached;
    private int _noVersionSetLogged;
    private Announcement? _spareAnnouncement;

    /// <summary>A cache whose library is not there yet: <see cref="Prepare(LibraryParts)"/> brings it in.</summary>
    public RoutedCache(RouterCore core, RouterCacheRegistration<T> registration, string? version = null, bool moveManaged = false, bool sourceClearAttested = false)
    {
        _core = core;
        _sourceClearAttested = sourceClearAttested;
        _moveManaged = moveManaged || registration.KeyMove is not null;
        _inKeyMoveGroup = moveManaged;
        _registration = registration;
        _cutover = core.CutoverFor(registration.Group);
        _source = new SourcePathClient<T>(registration.Source ?? RetiredSource<T>.Instance, core.Clock, registration.CacheNulls, registration.SourcePolicy);
        _inPlaceSource = registration.Source as IInPlaceSourceCache<T>;
        _batchSource = _inPlaceSource is null ? registration.Source : null;
        _eventName = RouterTopics.EventName(registration.Name, version);
        _topic = RouterTopics.Of(_eventName);
        _pending = new PendingMutations(core, registration.Name, (key, cause) => AnnounceChangeAsync(key, ClearRoute, cause), DetachKey);
        _retrier = new InvalidationRetrier(core, RetryBudget, PublishRemovalOnceAsync, PublishClearOnceAsync, CountPublishFailure);
        _versions = version is null ? null : new VersionUnion(version, registration.PreviousVersion);
        _versionStamp = core.KeyMoveVersions?.StampOf(registration.Name);
        _versionedKeys = version is null || registration.StandardKeyFormat is not { } format ? null : VersionedRedisKeys.Create(format, registration.Parts, version, registration.RedisKey, registration.Name, nameof(registration), registration.Reserved);
        if (_versions is { } versions)
        {
            versions.Changed = others => _versionClients?.Retain(others);
            _versionDeletes = new VersionDeleteRetries(core, VersionDeleteRetries.LifeOf(registration.DefaultExpiry, registration.PendingWindow), RetryVersionDeleteAsync, SweepVersionAsync);
        }

        core.Register(this);
    }

    public RoutedCache(
        RouterCore core,
        RouterCacheRegistration<T> registration,
        IPathClient<T> library,
        ITopicProvider topics,
        ICacheEventFactory events,
        Uri ownSource,
        string? version = null,
        Func<string, IPathClient<T>>? versionClient = null,
        IVersionSweep? sweep = null,
        TopicKey? directTopic = null,
        bool sourceClearAttested = false)
        : this(core, registration, version, sourceClearAttested: sourceClearAttested) => Prepare(library, topics, events, ownSource, versionClient is null ? null : new VersionClients<IPathClient<T>>(versionClient), sweep, directTopic).Commit();

    public TopicKey? Topic => _topicHandle is null ? null : _topic;

    public TopicKey? DirectTopic => _direct?.Key;

    public bool IsSubscribed =>
        Subscribed(Volatile.Read(ref _topicHandle)) && (_direct is not { } direct || Subscribed(direct.Handle)) && (_instanceChannel is not { } channel || Subscribed(channel.Handle));

    public TimeSpan RegisteredPendingWindow => _registration.PendingWindow;

    public string Group => _registration.Group;

    public bool ReceivesOnDestination => _instanceChannel is { } channel && Subscribed(channel.Handle);

    /// <summary>The cache's topic on the destination of its instance move, once attached.</summary>
    internal ITopic<ICacheEvent>? DestinationTopic => _instanceChannel?.Handle;

    /// <summary>The merger of the removals on the own topic; null until the library is attached.</summary>
    internal RemovalMerger? Removals => _removals;

    internal CacheEpoch Epoch => _epoch;

    internal RouterCacheRegistration<T> Registration => _registration;

    internal string EventName => _eventName;

    /// <summary>The versions a delete reaches besides the own one; null for an unversioned cache.</summary>
    internal VersionUnion? Versions => _versions;

    /// <summary>The library clients of the other versions; null until the library is attached, and for an unversioned cache.</summary>
    internal VersionClients<IPathClient<T>>? VersionClients => _versionClients;

    /// <summary>The library path in force: the key move client once the library is up and the cache is bound to a key move group.</summary>
    internal IPathClient<T> Library => _library;

    internal InvalidationRetrier Retrier => _retrier;

    internal int HeldKeys => _keys.Count;

    internal int PendingKeyCount => _pending.Count;

    internal PendingMutations Pending => _pending;

    /// <summary>The library stores a null as a value, so a null write stores it, and a null create or fill is allowed.</summary>
    internal bool CacheNullValues { get; set; }

    private bool LibraryStampPending => _versionStamp is { Ready: false };

    private Action<string, TimeSpan, AdmittedUnit>? SourceSettlement =>
        _inPlaceSource is IKeyMoveSource<T> ? HoldSourceAdmission : null;

    public ValueTask<T?> GetOrAddAsync(string key, Func<CancellationToken, Task<T?>> factory, CacheExpiry expiry = default, CancellationToken cancellationToken = default) =>
        GetOrAddCoreAsync(key, factory, InvokeFactory, null, expiry, cancellationToken);

    public ValueTask<T?> TryGetAsync(string key, CancellationToken cancellationToken = default) =>
        TryGetCoreAsync(key, allowStale: true, cancellationToken);

    [AsyncMethodBuilder(typeof(Pooled<>))]
    public async ValueTask<WriteOutcome> SetAsync(string key, T value, CacheExpiry expiry = default, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        ArgumentNullException.ThrowIfNull(value);
        using var admission = Admit(out var route);
        return await WriteAsync(key, value, expiry, route, null, asFill: false, fill: null, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Added settles like a write; an entry already there changes nothing, so nothing is evicted or announced. A deadline already passed creates nothing.</summary>
    public async ValueTask<AddOutcome> TryCreateAsync(string key, T value, CacheExpiry expiry = default, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        ArgumentNullException.ThrowIfNull(value);
        using var admission = Admit(out var route);
        var deadline = Deadline(expiry);
        if (deadline is { } at && at <= _core.Clock.GetUtcNow())
        {
            return AddOutcome.NotSent;
        }

        var reported = AddOutcome.NotSent;
        var outcome = await MutateAsync(
            key,
            route,
            async (client, token) =>
            {
                var result = await client.TryCreateAsync(key, value, deadline, token).ConfigureAwait(false);

                // A source that answers anything else (Failed, or a value outside the enum) is settled and reported as unknown.
                reported = result.Outcome is AddOutcome.Added or AddOutcome.Exists or AddOutcome.NotSent ? result.Outcome : AddOutcome.Unknown;
                return result.Outcome switch
                {
                    AddOutcome.Added => WriteOutcome.Committed,
                    AddOutcome.Exists => Unchanged,
                    AddOutcome.NotSent => WriteOutcome.NotSent,
                    _ => result.SettleWithin is { } within ? WriteResult.UnknownWithin(within) : WriteOutcome.Unknown,
                };
            },
            deadline ?? DateTimeOffset.MaxValue,
            null,
            fill: null,
            cancellationToken).ConfigureAwait(false);
        return outcome == WriteOutcome.NotSent ? AddOutcome.NotSent : reported;
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    public async ValueTask<WriteOutcome> RemoveAsync(string key, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        using var admission = Admit(out var route);
        return await RemoveCoreAsync(key, route, null, cancellationToken).ConfigureAwait(false);
    }

    public ValueTask ClearAsync(CancellationToken cancellationToken = default)
    {
        if (_library is InstanceMoveClient<T> instance)
        {
            return ClearInstanceCacheAsync(instance, cancellationToken);
        }

        return ClearOwnAsync(cancellationToken);
    }

    ValueTask ICache<T>.ClearAsync(CancellationToken token)
    {
        _core.ThrowIfStopped();
        return ClearAsync(token);
    }

    public void Dispose()
    {
        _subscription?.Dispose();
        _direct?.Subscription.Dispose();
        _instanceChannel?.Dispose();
        (_library as IDisposable)?.Dispose();
        _versionClients?.Dispose();
    }

    public void ResetLocal() => ClearLocal();

    public void EvictLocal(string key)
    {
        _core.Tier.Evict(new LocalKey(_registration.Name, key));
        DetachKey(key);
    }

    public IRouterParticipant.IAttachment Prepare(LibraryParts library)
    {
        var (client, versions) = LibraryClient(library);
        // A strategy that names no topic for the value type leaves the cache on its own topic.
        var direct = library.DirectTopics?.GetTopicKey<T>() is { IsNull: false } key ? key : (TopicKey?)null;
        var transport = client is InstanceMoveClient<T> ? library.InstanceTransports?.Invoke(_registration.Group) : null;
        return Prepare(client, transport?.Source ?? library.Topics, library.Events, library.Source, versions, library.Sweep, direct, transport);
    }

    public Task WhenPendingSettledAsync() => _pending.WhenEmptyAsync();

    public IReadOnlyList<(string Cache, string Key, DateTimeOffset Until)> PendingKeys() => [.. _pending.Snapshot().Select(p => (_registration.Name, p.Key, p.Until))];

    public Task StopRetriesAsync() => _versionClients is { } versions
        ? Task.WhenAll(versions.All.Select(c => c.StopRetriesAsync()).Append(_library.StopRetriesAsync()))
        : _library.StopRetriesAsync();

    public void WarnRetriesInFlight()
    {
        var keys = _library.InFlightKeys;
        if (keys.Count > 0)
        {
            _core.LogRetriesInFlight(_registration.Name, string.Join(", ", keys));
        }
    }

    public async Task InvalidateAsync()
    {
        ClearLocal();
        await PublishClearOnceAsync().ConfigureAwait(false);
    }

    public async Task FlushAsync()
    {
        await _pending.FlushAsync().ConfigureAwait(false);
        await _retrier.FlushAsync().ConfigureAwait(false);
        await FlushUndoneAsync().ConfigureAwait(false);
        if (!_versionTopics.IsEmpty)
        {
            foreach (var version in _versionTopics.Values)
            {
                await version.Retrier.FlushAsync().ConfigureAwait(false);
            }
        }

        if (_versionDeletes is { } deletes)
        {
            await deletes.FlushAsync().ConfigureAwait(false);
        }

        // Last, since the retriers above hand it removals. Every call has ended by now, so once it is idle no send of the merger is under way when the topics are released.
        if (_removals is { } removals)
        {
            await removals.IdleAsync().ConfigureAwait(false);
        }
    }

    internal static InvalidOperationException NoStandardKeyOfVersion(string name) =>
        new($"Cache '{name}' is versioned and bound to a key move group, but no key move registration maps another version to its standard key, so a delete would reach the own version's standard key: register it with a StandardKeyFormat that declares the 'version' part.");

    internal static InvalidOperationException NoInstanceMoveBinding(string cache) =>
        new($"Cache '{cache}' is in a group with an instance move but has no key move binding for its codecs.");

    internal static InvalidOperationException InstanceMoveWithKeyMovePlane(string cache) =>
        new($"Cache '{cache}' is in a group with an instance move, and the router also moves its keys in place: a group moves one way, so one of them must be removed.");

    /// <summary>One send of a removal announcement, as the retry worker makes it.</summary>
    internal ValueTask<bool> AnnounceOnceAsync(string key) => PublishRemovalOnceAsync(key, EventCause.None);

    /// <summary>The retry worker of another version's topic; null until a publish to it was tried.</summary>
    internal InvalidationRetrier? VersionRetrier(string version) => _versionTopics.TryGetValue(version, out var topic) ? topic.Retrier : null;

    /// <summary>The worker that sends the failed deletes of another version again; null until a delete of it failed.</summary>
    internal InvalidationRetrier? VersionDeleteRetrier(string version) => _versionDeletes?.For(version);

    private static ValueTask<PathRead<T>> ReadPathAsync(IPathClient<T> client, string key, bool pointRead, CancellationToken cancellationToken) =>
        pointRead && client is LibraryPathClient<T> library
            ? library.ReadPointAsync(key, cancellationToken)
            : client.ReadAsync(key, cancellationToken);

    private static bool Subscribed(ITopic<ICacheEvent>? topic) => topic is not null && (topic is not ITopicSubscriptionState state || state.IsSubscribed);

    private static async ValueTask<bool> BothAsync(ValueTask<bool> first, ValueTask<bool> second)
    {
        var firstPublished = await first.ConfigureAwait(false);
        return await second.ConfigureAwait(false) && firstPublished;
    }

    private static bool NeitherClientAnswered(bool firstUnavailable, PathRead<T> second) =>
        firstUnavailable && second.Kind is ReadOutcome.Unreadable or ReadOutcome.Unavailable;

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<T?> TryGetCoreAsync(string key, bool allowStale, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        using var admission = Admit(out var route);
        var local = new LocalKey(_registration.Name, key);
        if (TryLocal(local, route, out var hit))
        {
            return hit;
        }

        var mark = ReadMark(local, route);
        var read = await ReadAsync(key, local, route, mark, pointRead: true, cancellationToken).ConfigureAwait(false);
        return PointValue(read, local, mark, route, allowStale, cancellationToken);
    }

    // What a point read gives its caller: the value read, else a copy the policy serves past its life, else a miss.
    private T? PointValue(in Loaded read, LocalKey local, FillMark mark, Route route, bool allowStale, CancellationToken cancellationToken)
    {
        if (allowStale && !read.Found && TryServeSourceStale(read.Stale, local, mark, pointRead: true, cancellationToken, out var stale))
        {
            RouterTelemetry.CountStale(_registration.Name, _registration.Group, route);
            return stale;
        }

        if (!read.Found)
        {
            RouterTelemetry.CountMiss(_registration.Name, _registration.Group, route);
        }

        return read.Value;
    }

    private (IPathClient<T> Client, VersionClients<IPathClient<T>>? Versions) LibraryClient(LibraryParts library)
    {
        if (_inPlaceSource is not null and not IKeyMoveSource<T>)
        {
            return (_source, null);
        }

        CacheNullValues = _inPlaceSource is null ? library.CacheNullValues : _registration.CacheNulls;
        IPathClient<T> plain = _inPlaceSource is null ? PlainClient(library, _registration.RedisKey) : _source;
        Func<string, string, string>? versioned = _versionedKeys is { } keys ? keys.KeyOf : null;
        // A registration that carries its own binding keeps it; otherwise the key move setup binds the library's codecs.
        var binding = _registration.KeyMove ?? library.Binder?.Bind<T>(_registration.Name);
        RequireMoveBinding(library.KeyMove, binding);
        if (library.InstanceMoves?.Invoke(_registration.Group) is { } runtime)
        {
            return (InstanceMoveClientFor(library, runtime, binding ?? throw NoInstanceMoveBinding(_registration.Name)), null);
        }

        if (library.KeyMove is not { } plane || binding is null)
        {
            return PlainOnly(library, plain, versioned);
        }

        if (_registration.Source is null)
        {
            NoSource.RequireDoneAndSwept(plane, _registration.Name, _registration.Group);
        }

        if (_registration.KeyMove is not null && library.Binder?.StandardKeyWithParts(_registration.Name) is { } standardKey)
        {
            binding = binding with { StandardKey = standardKey };
        }

        // The inventory judges the cache's values by the binding in force, whichever way it came.
        library.Binder?.Register(_registration.Name, binding);

        var parts = new KeyMoveClientParts<T>(_registration.Group, _registration.Name, binding.NoOrigin, binding.InPlaceKey, binding.StandardKey, binding.InPlace, binding.Standard, plain, plane, _core.Clock, library.LibrarySettleWithin)
        {
            Options = binding.Options,
            SourceLayout = _inPlaceSource as IKeyMoveSource<T>,
            SourceCachesNulls = _registration.CacheNulls,
            SourceTimeout = _core.SourceTimeout,
            SettleSourceAdmission = SourceSettlement,
        };
        var client = new KeyMoveClient<T>(parts);
        var others = versioned is null ? null : VersionedClients(library, plane, parts, versioned);

        if (library.Movers is { } movers)
        {
            RegisterMover(movers, client, others);
        }

        return (client, others);
    }

    private (IPathClient<T> Client, VersionClients<IPathClient<T>>? Versions) PlainOnly(LibraryParts library, IPathClient<T> plain, Func<string, string, string>? versioned)
    {
        if (versioned is null)
        {
            return (plain, null);
        }

        // Without a key move group no node keeps a version set, so the union is the own and the previous version.
        // Once per cache: a library start that keeps failing prepares the cache on every attempt.
        if (Interlocked.Exchange(ref _noVersionSetLogged, 1) == 0)
        {
            _core.LogNoVersionSet(_registration.Name);
        }

        return (plain, new VersionClients<IPathClient<T>>(v => PlainClient(library, key => versioned(key, v))));
    }

    // Another version runs the same state's delete steps over its own L and N, through a client of its own.
    private VersionClients<IPathClient<T>> VersionedClients(LibraryParts library, IKeyMovePlane plane, KeyMoveClientParts<T> parts, Func<string, string, string> versioned)
    {
        var standardOf = library.Binder?.StandardKeyOfVersion(_registration.Name) ?? throw NoStandardKeyOfVersion(_registration.Name);
        _versions!.Attach(() => plane.VersionsOf(_registration.Name), () => plane.SharesStandardKeys(_registration.Name));
        return new VersionClients<IPathClient<T>>(v => KeyMoveClient<T>.ForVersion(parts, v, versioned, standardOf, PlainClient(library, key => versioned(key, v))));
    }

    private InstanceMoveClient<T> InstanceMoveClientFor(LibraryParts library, IInstanceMoveRuntime runtime, KeyMoveBinding<T> binding)
    {
        if (_inKeyMoveGroup && library.KeyMove is not null)
        {
            throw InstanceMoveWithKeyMovePlane(_registration.Name);
        }

        if (_versionedKeys is not null)
        {
            throw new NotSupportedException($"Cache '{_registration.Name}' is versioned, and a versioned cache cannot be part of an instance move.");
        }

        var standardKey = _registration.KeyMove is not null && library.Binder?.StandardKeyWithParts(_registration.Name) is { } withParts ? withParts : binding.StandardKey;
        standardKey = StackReservedKeyspace.Guard(_registration.Reserved, _registration.Name, standardKey);
        var requirements = new InstanceMoveCacheRequirements(_registration.Name, binding.Durable, binding.NoOrigin, binding.AtMostOnce, binding.HardExpiry, AcceptRefill: binding.AcceptRefill);
        return new InstanceMoveClient<T>(_registration.Group, requirements, standardKey, binding.Standard, runtime, _core.Clock, library.LibrarySettleWithin, HoldSourceAdmission);
    }

    private void HoldSourceAdmission(string key, TimeSpan settleWithin, AdmittedUnit admission) =>
        _pending.Begin(key, PendingWindow(settleWithin), admission: admission);

    private TimeSpan PendingWindow(TimeSpan? settleWithin) =>
        settleWithin is { } settle && settle > _registration.PendingWindow ? settle : _registration.PendingWindow;

    private void RequireMoveBinding(IKeyMovePlane? plane, KeyMoveBinding<T>? binding)
    {
        if (_moveManaged && _inPlaceSource is IKeyMoveSource<T> && (plane is null || binding is null))
        {
            throw new InvalidOperationException($"Cache '{_registration.Name}' requires its move binding before it can use the library route.");
        }
    }

    // The mover helps a marked key the way the client does, and moves another live version's keys through that version's client.
    private void RegisterMover(MoveTargets movers, KeyMoveClient<T> client, VersionClients<IPathClient<T>>? others)
    {
        KeyMoveClientParts<T> Scheduled(KeyMoveClientParts<T> of) => movers.Schedule is { } schedule ? of with { Schedule = schedule } : of;
        var versionMovers = others is null ? null : new VersionMovers<KeyMoveClient<T>>(v => (KeyMoveClient<T>)others.For(v), c => new KeyMover<T>(Scheduled(c.Parts), c.Supersession));
        movers.Add(_registration.Group, new KeyMover<T>(Scheduled(client.Parts), client.Supersession) { Versions = versionMovers is null ? null : versionMovers.For });
    }

    private LibraryPathClient<T> PlainClient(LibraryParts library, Func<string, string> redisKey) =>
        new(
            library.Store,
            library.Connection,
            redisKey,
            library.LibrarySettleWithin,
            WritePolicy(),
            ReadPolicy(),
            tierless: _registration.LocalCap <= TimeSpan.Zero,
            usesSourceEnvelope: library.UsesSourceEnvelope)
        {
            CacheNulls = _registration.CacheNulls,
            Cache = library.Cache,
            Noted = NotedChange,
        };

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<bool> TryPublishAsync<TState>(TState state, Func<TState, ValueTask<bool>> publish)
    {
        try
        {
            // A publish that hangs counts as failed, so a stuck library cannot hold a write, a clear or a stop.
            return await _core.Publications.WaitAsync(publish(state), _core.SourceTimeout).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return false;
        }
    }

    private LibraryAttachment Prepare(
        IPathClient<T> library, ITopicProvider topics, ICacheEventFactory events, Uri ownSource, VersionClients<IPathClient<T>>? versions, IVersionSweep? sweep, TopicKey? directTopic, InstanceTransport? transport = null)
    {
        var publisher = new CacheEventPublisher(_eventName, topics, events, NullLogger.Instance);
        var topic = topics.Create(_topic);
        var peers = new PeerObserver(ownSource, EvictLocal, ClearLocal, changed: PeerChanged, allChanged: PeerChangedAll);
        var subscription = topic.Subscribe(transport is null ? peers : new ListeningObserver(RecordSide.Src, transport.Listening, peers));
        DirectPeerTopic? direct = null;
        InstanceChannel? channel = null;
        try
        {
            if (directTopic is { } key)
            {
                var handle = topics.Create(key);
                direct = new DirectPeerTopic(key, handle, handle.Subscribe(new PeerObserver(ownSource, EvictLocal, ClearLocal, skipRouters: true, PeerChanged, PeerChangedAll)));
            }

            if (transport is not null)
            {
                channel = InstanceChannel.Open(transport, ((InstanceMoveClient<T>)library).AdoptedState, _eventName, _topic, events, new PeerObserver(ownSource, EvictLocal, ClearLocal, changed: PeerChanged, allChanged: PeerChangedAll), ClearLocal);
            }
        }
        catch
        {
            subscription.Dispose();
            direct?.Subscription.Dispose();
            throw;
        }

        // A lone removal is the event it always was, so a node of any version reads it the same; only an entry of several keys is a new event.
        var removals = new RemovalMerger(
            key => TryPublishRemovalAsync(publisher, key, _topic),
            keys => TryPublishAsync((Cache: this, Topics: topics, Events: events, Keys: keys), static s => s.Cache.PublishMergedRemovalsAsync(s.Topics, s.Events, s.Keys)),
            waiting => TryPublishAsync(waiting, static entry => entry),
            _core.StopToken);
        return new LibraryAttachment(this, library, publisher, topic, subscription, direct, versions, (topics, events, sweep)) { Channel = channel, Removals = removals };
    }

    /// <summary>The one entry of the removals that waited for the same send, on the cache's own topic.</summary>
    private ValueTask<bool> PublishMergedRemovalsAsync(ITopicProvider topics, ICacheEventFactory events, IReadOnlyCollection<string> keys)
    {
        if (topics is NullTopicProvider)
        {
            return ValueTask.FromResult(true);
        }

        // The event of CacheEventPublisher.TopicInvalidatedAsync plus the keys it stands for. A node that does not know the property clears
        // the cache's local entries, which is always safe. So does a node on an older build, whose subject reports every invalidation as
        // missed events. A new event type, or a CacheRemoved that carries a list, would make an older node evict one key or drop the entry,
        // and it would miss removals.
        var data = new CacheEventData(KnownFieldNames.AllKeys, new Dictionary<string, object?> { [RemovalMerger.KeysProperty] = keys.ToArray() });
        return topics.Create(_topic).PublishAsync(events.Create(_eventName, KnownEventTypes.TopicInvalidated, data), CancellationToken.None);
    }

    /// <summary>Publishes on the cache's own topic and, with direct peer topics, on a direct cache's topic; published only once both took it, so the retrier sends both again.</summary>
    private ValueTask<bool> PublishOnTopicsAsync<TState>(TState state, Func<(TState State, TopicKey Topic), ValueTask<bool>> publish, bool ownTopic = true)
    {
        if (_direct is not { } direct)
        {
            return ownTopic ? TryPublishAsync((state, _topic), publish) : ValueTask.FromResult(true);
        }

        return ownTopic
            ? BothAsync(TryPublishAsync((state, _topic), publish), TryPublishAsync((state, direct.Key), publish))
            : TryPublishAsync((state, direct.Key), publish);
    }

    /// <summary>A caller that starts now must not join a load that began before, and a load that began before must not write.</summary>
    private void DetachKey(string key)
    {
        _library.KeyChanged(key);
        _flights.TryRemove(key, out _);
        _keys.Advance(key);
    }

    private void ClearLocal()
    {
        _library.Gap();
        _epoch.Advance();
        _flights.Clear();
    }

    private IPathClient<T> Client(RoutePath path)
    {
        if (path == RoutePath.Source)
        {
            return _source;
        }

        return LibraryStampPending ? UnavailablePathClient<T>.Instance : _library;
    }

    private IPathClient<T> Client(Route route) => route.Hold ? UnavailablePathClient<T>.Instance : Client(route.Path);

    private Func<WriteLease>? WritePolicy() => _core.WriteFormats is { } formats && _cutover is { } cutover ? () => formats.Select(cutover) : null;

    private Func<CachePolicy?>? ReadPolicy() => _core.WriteFormats is not null && _cutover is { } cutover ? () => WriteFormatSelector.ReadPolicy(cutover) : null;

    private bool MayFallBack(Route route) =>
        _inPlaceSource is null && (route.Other != RoutePath.Source || (_core.MaySourceFallback(_cutover) && !_library.NoFallback));

    private Admission Admit(out Route route)
    {
        var admission = _cutover is null ? _core.Admit(_registration.Group, out route) : _core.Admit(_cutover, _registration.Group, out route);
        if (route.Path == RoutePath.Library && LibraryStampPending)
        {
            route = route with { Tier = false };
        }

        return admission;
    }

    private bool TryLocal(LocalKey local, Route route, out T? value) => TryLocal(local, route, out value, out _);

    private bool TryLocal(LocalKey local, Route route, out T? value, out DateTimeOffset deadline)
    {
        if (!TryLocalValue(local, route, out value, out deadline))
        {
            return false;
        }

        RouterTelemetry.CountLocalHit(_registration.Name, _registration.Group, route);
        return true;
    }

    private bool TryLocalValue(LocalKey local, Route route, out T? value, out DateTimeOffset deadline)
    {
        value = null;
        deadline = default;
        if (route.Tier && _registration.LocalCap > TimeSpan.Zero && _core.Tier.TryGet(local, _epoch, out var found, out deadline) && (found is T || ReferenceEquals(found, NullMarker)))
        {
            value = found as T;
            return true;
        }

        return false;
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<LoadResult> LoadAsync<TArg>(string key, LocalKey local, Route route, TArg argument, Func<TArg, CancellationToken, Task<T?>>? plain, Func<TArg, CancellationToken, Task<GeneratedValue<T>>>? expiring, CacheExpiry expiry, CancellationToken cancellationToken)
    {
        var state = _keys.Acquire(key);
        try
        {
            var generation = state.Generation;
            var mark = _core.Tier.Capture(local, _epoch);
            var readIn = _library.QuietRun;
            var existing = await ReadAsync(key, local, route, mark, pointRead: false, cancellationToken).ConfigureAwait(false);
            if (existing.Found)
            {
                return new(existing.Value);
            }

            RouterTelemetry.CountMiss(_registration.Name, _registration.Group, route);
            RouterTelemetry.CountFactoryRun(_registration.Name, _registration.Group, route);
            using var origin = await OriginAdmission.EnterAsync(Client(existing.Write), _core, _registration.Name, _registration.Group, cancellationToken).ConfigureAwait(false);
            T? value;
            var storage = GeneratedStorage.Both;
            var guard = new FillGuard(generation, mark.Epoch, readIn);
            if (existing.Stale is { } candidate && MayServeSourceStale)
            {
                var load = new SourceFactoryRead(local, state, mark, guard, existing.Write, candidate);
                var result = await LoadSourceCandidateAsync(load, argument, plain, expiring, expiry, cancellationToken).ConfigureAwait(false);
                if (result.FromStorage)
                {
                    return new(result.Value, result.Stale, mark, result.Failure, result.HandedOff);
                }

                (value, expiry, storage) = (result.Value, result.Expiry, result.Storage);
            }
            else if (expiring is null)
            {
                value = await plain!(argument, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                var generated = await expiring(argument, cancellationToken).ConfigureAwait(false);
                value = generated.Value;
                expiry = FactoryExpiry(generated);
                storage = generated.Storage;
            }

            if (GeneratedStorageCheck.Defined(storage) != GeneratedStorage.Both)
            {
                // No instance is written during the move, and no peer is told.
                KeepScoped(local, mark, route.Tier, value, expiry, storage);
                return new(value);
            }

            if (value is null)
            {
                return default;
            }

            return new(await StoreLoadedAsync(new LoadedKey(key, local, state, mark, guard), value, expiry, existing, cancellationToken).ConfigureAwait(false));
        }
        finally
        {
            _keys.Release(key, state);
        }
    }

    // The made value goes to the store by a fill that never clobbers a newer value; the caller gets the winner of a lost fill, and otherwise what it made.
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<T?> StoreLoadedAsync(LoadedKey loaded, T value, CacheExpiry expiry, Loaded existing, CancellationToken cancellationToken)
    {
        var route = existing.Write;
        if (existing.NoAnswer)
        {
            // After a read with no answer nothing is written: the store may hold a value the read could not see.
            return FillGuardChanged(loaded.State, loaded.Guard) ? value : KeepUnstored(loaded, route, value, expiry);
        }

        // The key's lock and the write fence protect the fill guard through the send.
        var box = new FillBox<T> { ObservedStale = existing.Stale, ReadIn = loaded.Guard.ReadIn, Evidence = existing.Evidence };
        var sent = await FillAsync(loaded.Key, value, expiry, route, loaded.Guard, box, cancellationToken).ConfigureAwait(false);
        if (_inPlaceSource is not null && box.GuardRejected)
        {
            return (await ReadGuardedSourceFillAsync(loaded.Key, loaded.Local, value, loaded.State, cancellationToken).ConfigureAwait(false)).Read.Value;
        }

        if (TryKeepFillWinner(loaded.Local, loaded.Mark, route.Tier, box, cancellationToken, out var winner))
        {
            return winner;
        }

        return sent == WriteOutcome.NotSent && !box.Outdated ? KeepUnstored(loaded, route, value, expiry) : value;
    }

    // While the keys move, a value the store did not take is kept in the local tier under the read's mark and up to the local cap, so the next call does not run the factory again. A cache with no origin keeps none: its value lives in the store alone. One that is not subscribed keeps none: no peer event would evict the copy.
    private T KeepUnstored(LoadedKey loaded, Route route, T value, CacheExpiry expiry)
    {
        if (route.Tier && _library is { Moving: true, NoOrigin: false } && IsSubscribed && Deadline(expiry) is var deadline && (deadline is not { } at || at > _core.Clock.GetUtcNow()))
        {
            KeepStored(loaded.Local, loaded.Mark, value, deadline);
        }

        return value;
    }

    private bool TryKeepFillWinner(LocalKey local, FillMark mark, bool tier, FillBox<T> fill, CancellationToken cancellationToken, out T? winner)
    {
        winner = null;
        if (!fill.Lost)
        {
            return false;
        }

        if (fill.Stored is not { } stored)
        {
            if (!fill.CachedNull)
            {
                // Cancelled before it saw the winner: the callers that share this load read again, and none of them gets the value that lost.
                cancellationToken.ThrowIfCancellationRequested();
            }

            return fill.CachedNull;
        }

        // Keep the winner only under the original fill mark, and never one that may have come out of a windowed frame. As a hit, it is not kept while the local tier is closed to the call.
        if (tier && !fill.Uncached)
        {
            KeepStored(local, mark, stored, fill.StoredExpiration);
        }

        winner = stored;
        return true;
    }

    /// <summary>A hit, filled into the local tier; null for a miss. A call that got no answer says so, and what its factory makes is not stored.</summary>
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<Loaded> ReadAsync(string key, LocalKey local, Route route, FillMark mark, bool pointRead, CancellationToken cancellationToken)
    {
        var readStart = _core.Clock.GetUtcNow();
        PathRead<T> first;
        try
        {
            first = await ReadPathAsync(Client(route), key, pointRead, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (Faulted(ex, route, cancellationToken))
        {
            first = PathRead<T>.Of(ReadOutcome.Unavailable);
        }

        return TryAnswer(first, local, route, mark, readStart, out var loaded)
            ? loaded
            : await ReadOtherAsync(first, local, route, mark, readStart, pointRead, cancellationToken).ConfigureAwait(false);
    }

    // What the answer of the call's own client gives; false when the other client is asked next.
    private bool TryAnswer(in PathRead<T> first, LocalKey local, Route route, FillMark mark, DateTimeOffset readStart, out Loaded loaded)
    {
        if (first.Kind == ReadOutcome.Found)
        {
            loaded = new Loaded(Hit(first, local, mark, readStart, route.Path, route.Reason, route.Tier && !first.Uncached), route, Found: true, Expiration: first.Expiration);
            return true;
        }

        if (first.Kind == ReadOutcome.Absent)
        {
            loaded = new Loaded(null, route, Stale: first.Stale, Evidence: first.Evidence);
            return true;
        }

        CountFirstReadFailure(first.Kind, route);

        // In bypass the library is not asked, whatever the source said.
        if (route.Bypass || (first.Kind != ReadOutcome.Unreadable && route.Path == RoutePath.Source))
        {
            loaded = new Loaded(null, route);
            return true;
        }

        // A group that has cut over has no other client: an answer that is not one, from the library, is no answer. The source is asked again whether it may be taken, as the state may have expired or changed since admission.
        if (route.NoFallback || !MayFallBack(route))
        {
            loaded = new Loaded(null, route, NoAnswer: first.Kind == ReadOutcome.Unavailable, Evidence: first.Evidence);
            return true;
        }

        loaded = default;
        return false;
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<Loaded> ReadOtherAsync(PathRead<T> first, LocalKey local, Route route, FillMark mark, DateTimeOffset readStart, bool pointRead, CancellationToken cancellationToken)
    {
        PathRead<T> second;
        try
        {
            second = await ReadPathAsync(Client(route.Other), local.Key, pointRead, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (Faulted(ex, route, cancellationToken))
        {
            second = PathRead<T>.Of(ReadOutcome.Unavailable);
        }

        if (TryOtherHit(second, local, route, mark, readStart, out var value))
        {
            return new Loaded(value, route, Found: true, Expiration: second.Expiration);
        }

        var firstUnavailable = first.Kind == ReadOutcome.Unavailable;

        // The library could not answer and the source gave no answer either, or one that cannot be told from a miss.
        if (NeitherClientAnswered(firstUnavailable, second))
        {
            return new Loaded(null, route, NoAnswer: true);
        }

        // The library just failed, so what the factory makes goes to the source first; the library stays the fallback when the source refuses to send.
        return new Loaded(null, firstUnavailable && route.Path == RoutePath.Library && MayFallBack(route) ? new Route(RoutePath.Source, Route.OtherClientRead, Tier: route.Tier) : route, Stale: second.Stale, Evidence: first.Evidence);
    }

    // The answer of the client a call is not routed to, asked after its own client gave none.
    private bool TryOtherHit(PathRead<T> second, LocalKey local, Route route, FillMark mark, DateTimeOffset readStart, out T? value)
    {
        value = null;
        switch (second.Kind)
        {
            case ReadOutcome.Found:
                value = Hit(second, local, mark, readStart, route.Other, Route.OtherClientRead, route.Tier && !second.Uncached);
                return true;
            case ReadOutcome.Unreadable:
                RouterTelemetry.CountUnreadable(_registration.Name, _registration.Group, route.Other, Route.OtherClientUnreadable);
                break;
            case ReadOutcome.Unavailable:
                RouterTelemetry.CountUnavailable(_registration.Name, _registration.Group, route.Other, Route.OtherClientRead);
                break;
        }

        return false;
    }

    private void CountFirstReadFailure(ReadOutcome outcome, Route route)
    {
        if (outcome == ReadOutcome.Unreadable)
        {
            RouterTelemetry.CountUnreadable(_registration.Name, _registration.Group, route.Path, route.Reason);
        }
        else
        {
            RouterTelemetry.CountUnavailable(_registration.Name, _registration.Group, route.Path, route.Reason);
        }
    }

    private T? Hit(PathRead<T> read, LocalKey local, FillMark mark, DateTimeOffset readStart, RoutePath path, string reason, bool fill)
    {
        RouterTelemetry.CountRedisHit(_registration.Name, _registration.Group, path, reason);
        var value = read.Value;
        var cap = _registration.LocalCap;
        if (fill && cap > TimeSpan.Zero)
        {
            var lifetime = cap;
            if (read.Expiration is { } expiration)
            {
                // The deadline is as of the snapshot's reply; measured from the read start it can only be earlier than Redis's own.
                var remaining = expiration - _core.Clock.GetUtcNow();
                lifetime = remaining < cap ? remaining : cap;
            }

            if (lifetime > TimeSpan.Zero)
            {
                _core.Tier.TryFill(local, mark, _epoch, (object?)value ?? NullMarker, readStart + lifetime);
            }
        }

        return value;
    }

    /// <summary>A value its generator asked to keep in this node's memory only (<see cref="GeneratedStorage.MemoryOnly"/>) goes to the local tier, under the read's fill mark; one kept nowhere, or a null, goes nowhere.</summary>
    private void KeepScoped(LocalKey local, FillMark mark, bool tier, T? value, CacheExpiry expiry, GeneratedStorage storage)
    {
        if (GeneratedStorageCheck.Defined(storage) == GeneratedStorage.MemoryOnly && tier && value is not null && Deadline(expiry) is var deadline
            && (deadline is not { } at || at > _core.Clock.GetUtcNow()))
        {
            KeepStored(local, mark, value, deadline);
        }
    }

    // The winner's value is kept under the bound a read gives it: the cap, or what is left of its own life if that is less.
    private void KeepStored(LocalKey local, FillMark mark, T stored, DateTimeOffset? expiration)
    {
        if (_registration.LocalCap > TimeSpan.Zero)
        {
            var cap = _core.Clock.ToDateTimeOffset(_registration.LocalCap);
            var deadline = expiration is { } at && at < cap ? at : cap;
            _ = _core.Tier.TryFill(local, mark, _epoch, stored, deadline);
        }
    }

    // A fill the store is closed to is dropped: the caller keeps the value its factory made.
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<WriteOutcome> FillAsync(string key, T value, CacheExpiry expiry, Route route, FillGuard guard, FillBox<T>? fill, CancellationToken cancellationToken)
    {
        try
        {
            return await WriteAsync(key, value, expiry, route, guard, asFill: true, fill, cancellationToken).ConfigureAwait(false);
        }
        catch (CacheUnavailableException)
        {
            RouterTelemetry.CountFillDropped(_registration.Name, _registration.Group, route);
            return WriteOutcome.NotSent;
        }
    }

    private ValueTask<WriteOutcome> WriteAsync(string key, T value, CacheExpiry expiry, Route route, FillGuard? guard, bool asFill, FillBox<T>? fill, CancellationToken cancellationToken)
    {
        var deadline = Deadline(expiry);
        if (deadline is { } at && at <= _core.Clock.GetUtcNow())
        {
            // A fill never deletes: a value that is already dead is not stored.
            if (fill is not null)
            {
                if (guard is { } expected)
                {
                    fill.GuardRejected = FillGuardChanged(key, expected);
                }

                return ValueTask.FromResult(WriteOutcome.NotSent);
            }

            // A deadline already passed is a delete, as the older client ends up doing.
            return RemoveCoreAsync(key, route, guard, cancellationToken);
        }

        if (asFill)
        {
            return MutateAsync(key, route, (Key: key, Value: value, Deadline: deadline, Fill: fill), static (client, state, token) => client.FillAsync(state.Key, state.Value, state.Deadline, state.Fill, token), deadline ?? DateTimeOffset.MaxValue, guard, fill, cancellationToken);
        }

        return MutateAsync(key, route, (Key: key, Value: value, Deadline: deadline), static (client, state, token) => client.SetAsync(state.Key, state.Value, state.Deadline, token), deadline ?? DateTimeOffset.MaxValue, guard, fill: null, cancellationToken);
    }

    // A versioned cache deletes the key of every other live version after its own, and tells the peers of each version; a bypass stays on the older client alone.
    private ValueTask<WriteOutcome> RemoveCoreAsync(string key, Route route, FillGuard? guard, CancellationToken cancellationToken)
    {
        // Cutover can still send a bypassed call to the library, so choose its versions when the command runs.
        var plain = _versions is not { } versions || versions.Others.Length == 0 || (route.Bypass && _cutover is null);
        return plain
            ? MutateAsync(key, route, key, static (client, name, token) => client.RemoveAsync(name, token), KeyEffect.Removes, guard, fill: null, cancellationToken)
            : RemoveVersionsAsync(key, route, guard, cancellationToken);
    }

    private async ValueTask<WriteOutcome> RemoveVersionsAsync(string key, Route route, FillGuard? guard, CancellationToken cancellationToken)
    {
        var sent = false;
        string[] reached = [];
        WriteOutcome outcome;
        try
        {
            outcome = await MutateAsync(
                key,
                route,
                async (client, token) =>
                {
                    var sourceOnly = ReferenceEquals(client, _source) && LibraryStampPending;
                    var standards = sourceOnly ? null : CreateStandardDeleteSet();
                    var own = await DeleteOnAsync(client, key, standards, token).ConfigureAwait(false);
                    if (own.Outcome == WriteOutcome.NotSent)
                    {
                        return own;
                    }

                    sent = true;
                    reached = OthersOn(route, client);
                    return await DeleteOtherVersionsAsync(own, reached, key, route, standards, sourceOnly, token).ConfigureAwait(false);
                },
                KeyEffect.Removes,
                guard,
                fill: null,
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && sent)
        {
            // The delete may have landed: the peers of the other versions hear of it before the call throws, and nothing in that tells replaces the cause.
            await TryPublishVersionRemovalsAsync(reached, key, route).ConfigureAwait(false);
            throw;
        }

        if (sent)
        {
            await PublishVersionRemovalsAsync(reached, key, route).ConfigureAwait(false);
        }

        return outcome;
    }

    // The route was asked again right before the command: a bypass sends it to the older client and reaches no other version, and a cutover that applied meanwhile sends it to the library, which reaches every one.
    private string[] OthersOn(Route captured, IPathClient<T> client) =>
        captured.Bypass && ReferenceEquals(client, _source) ? [] : _versions!.Others;

    private ValueTask<WriteResult> DeleteOtherVersionsAsync(WriteResult own, string[] others, string key, Route route, StandardDeleteSet? standards, bool sourceOnly, CancellationToken token) =>
        UnionDelete.RunAsync(own, others, _versionClients, c => DeleteOnAsync(c, key, standards, token), v => VersionDeleteFailed(v, key, route), token, sourceDelete: sourceOnly ? v => _core.DeleteSourceVersionAsync(_cutover, _versionedKeys, v, key, null, token) : null);

    private async Task TryPublishVersionRemovalsAsync(string[] others, string key, Route route)
    {
        try
        {
            await PublishVersionRemovalsAsync(others, key, route).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // The caller's exception is the one to report; a publish that did not reach a peer leaves it to its local cap.
            _ = ex;
        }
    }

    private void VersionDeleteFailed(string version, string key, Route route) =>
        VersionDeleteRetries.Failed(_core, _versionDeletes, _registration.Name, _registration.Group, version, key, route);

    private ValueTask<bool> RetryVersionDeleteAsync(string version, string key) =>
        LibraryStampPending
            ? VersionDeleteRetries.RetrySourceAsync(_core, _cutover, _versions!, _versionedKeys, version, key)
            : VersionDeleteRetries.SendAgainAsync(_versionClients, _versions!, version, key, static (client, k, token) => client.RemoveAsync(k, token), _core.StopToken);

    private ValueTask<bool> SweepVersionAsync(string version) =>
        LibraryStampPending
            ? ValueTask.FromResult(false)
            : VersionDeleteRetries.SweepAsync(_versionedKeys, _sweep, version, _registration.Name, _core.StopToken);

    private Task PublishVersionRemovalsAsync(string[] others, string key, Route route, EventCause cause = EventCause.None) =>
        Task.WhenAll(others.Select(v => PublishVersionRemovalAsync(v, key, route, cause)));

    // The peers of another version listen on that version's topic only; a publish that failed is retried by that version's own worker, as the own topic's is.
    private async Task PublishVersionRemovalAsync(string version, string key, Route route, EventCause cause = EventCause.None)
    {
        var target = TopicOf(version);
        if (!await target.PublishRemovalAsync(key, cause).ConfigureAwait(false))
        {
            CountPublishFailure(route);
            target.Retrier.ReportKey(key, route, cause);
        }
    }

    private async Task PublishVersionClearAsync(string version)
    {
        var target = TopicOf(version);
        if (!await target.PublishClearAsync().ConfigureAwait(false))
        {
            CountPublishFailure(ClearRoute);
            target.Retrier.ReportClear(ClearRoute);
        }
    }

    // Two racing callers may each build a topic, but GetOrAdd hands both the one it stored; building one only sets fields, and its retrier starts no worker before a report, so the other is dropped unused.
    private VersionTopic TopicOf(string version) => _versionTopics.GetOrAdd(version, v => new VersionTopic(this, v));

    private DateTimeOffset? Deadline(CacheExpiry expiry) =>
        ExpiryDeadline.Of(expiry, _core.Clock, _registration.DefaultExpiry);

    private ValueTask<WriteOutcome> MutateAsync(string key, Route route, Func<IPathClient<T>, CancellationToken, ValueTask<WriteResult>> command, KeyEffect effect, FillGuard? guard, FillBox<T>? fill, CancellationToken cancellationToken) =>
        MutateAsync(key, route, command, static (client, send, token) => send(client, token), effect, guard, fill, cancellationToken);

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<WriteOutcome> MutateAsync<TCommand>(string key, Route route, TCommand arguments, Func<IPathClient<T>, TCommand, CancellationToken, ValueTask<WriteResult>> command, KeyEffect effect, FillGuard? guard, FillBox<T>? fill, CancellationToken cancellationToken)
    {
        // Before anything is sent: nothing to settle.
        cancellationToken.ThrowIfCancellationRequested();
        if (route.Stopped)
        {
            return WriteOutcome.NotSent;
        }

        var announcement = Interlocked.Exchange(ref _spareAnnouncement, null) ?? new Announcement();
        announcement.Effect = effect;
        try
        {
            return await MutateLockedAsync(key, route, arguments, command, guard, announcement, fill, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            var settled = announcement.Route;
            var publishedDeadline = announcement.Effect.Deadline;
            var cause = announcement.Cause;
            announcement.Reset();
            Interlocked.CompareExchange(ref _spareAnnouncement, announcement, null);

            // The key lock and the write slot are free by now: a slow publish holds back neither the next write of the key nor a clear.
            if (settled is { } announced)
            {
                // Start the bridge first and await it last so neither channel blocks the other. The bridge also runs in bypass.
                var bridged = PublishBridgeAsync(BridgeMessageKind.Key, key).AsTask();
                await PublishMutationAsync(key, publishedDeadline, announced, cause).ConfigureAwait(false);
                await bridged.ConfigureAwait(false);
            }
        }
    }

    private ValueTask PublishMutationAsync(string key, DateTimeOffset? setDeadline, Route route, EventCause cause)
    {
        if (route.Bypass)
        {
            AnnounceFromBypass(key, route, cause);
            return ValueTask.CompletedTask;
        }

        return PublishKeyAsync(key, setDeadline, route, cause);
    }

    private bool FillGuardChanged(string key, FillGuard expected)
    {
        var state = _keys.Acquire(key);
        try
        {
            return FillGuardChanged(state, expected);
        }
        finally
        {
            _keys.Release(key, state);
        }
    }

    private bool FillGuardChanged(KeyState state, FillGuard expected) =>
        state.Generation != expected.Generation || _epoch.Value != expected.Epoch;

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<WriteOutcome> MutateLockedAsync<TCommand>(string key, Route route, TCommand arguments, Func<IPathClient<T>, TCommand, CancellationToken, ValueTask<WriteResult>> command, FillGuard? guard, Announcement announcement, FillBox<T>? fill, CancellationToken cancellationToken)
    {
        await _fence.EnterWriteAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var state = _keys.Acquire(key);
            try
            {
                await state.Lock.WaitAsync(cancellationToken).ConfigureAwait(false);
                try
                {
                    // Read before the check: an event the check does not see is one the counts show once the store returns.
                    announcement.Heard = HeardOf(state);
                    announcement.Generated = guard is not null;
                    if (guard is { } expected && FillGuardChanged(state, expected))
                    {
                        fill?.GuardRejected = true;

                        return WriteOutcome.NotSent;
                    }

                    announcement.Mark = guard is null && _batchStored is { } stored ? stored.Mark(key) : 0;
                    return await SendAsync(key, route, arguments, command, state, announcement, fill, cancellationToken).ConfigureAwait(false);
                }
                finally
                {
                    state.Lock.Release();
                }
            }
            finally
            {
                _keys.Release(key, state);
            }
        }
        finally
        {
            _fence.ExitWrite();
        }
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<WriteOutcome> SendAsync<TCommand>(string key, Route captured, TCommand arguments, Func<IPathClient<T>, TCommand, CancellationToken, ValueTask<WriteResult>> command, KeyState state, Announcement announcement, FillBox<T>? fill, CancellationToken cancellationToken)
    {
        var route = _core.Revalidate(_cutover, captured);
        var result = await CommandAsync(Client(route), key, route, arguments, command, state, announcement, cancellationToken).ConfigureAwait(false);

        // A fill that lost to a stored value was sent and answered: the other client must not write over the winner. One held to what two copies showed goes to no client that cannot check it.
        if (result.Outcome == WriteOutcome.NotSent && !route.Bypass && !route.NoFallback && fill?.Final != true && MayFallBack(route))
        {
            // A token cancelled before the library sent anything must not reach the other client: that command would be sent already cancelled.
            cancellationToken.ThrowIfCancellationRequested();
            result = await CommandAsync(Client(route.Other), key, route, arguments, command, state, announcement, cancellationToken).ConfigureAwait(false);
        }

        Settle(key, result, route, state, announcement);
        return result.Outcome;
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<WriteResult> CommandAsync<TCommand>(IPathClient<T> client, string key, Route route, TCommand arguments, Func<IPathClient<T>, TCommand, CancellationToken, ValueTask<WriteResult>> command, KeyState state, Announcement announcement, CancellationToken cancellationToken)
    {
        announcement.Client = client;
        try
        {
            return await command(client, arguments, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Cancelled in flight: the command may still land, for as long as its client says.
            Settle(key, client.SettleWithin is { } within ? WriteResult.UnknownWithin(within) : WriteOutcome.Unknown, route, state, announcement);
            throw;
        }
        catch (Exception ex) when (Faulted(ex, route, cancellationToken))
        {
            // The command may have landed: the caller settles it as a write of unknown outcome.
            return client.SettleWithin is { } within ? WriteResult.UnknownWithin(within) : WriteOutcome.Unknown;
        }
    }

    // A store fault of a client step is counted, logged and answered. The caller's own error or cancellation is thrown.
    private bool Faulted(Exception exception, Route route, CancellationToken cancellationToken)
    {
        if (!ClientFaults.Answers(exception, cancellationToken))
        {
            return false;
        }

        RouterTelemetry.CountClientFault(_registration.Name, _registration.Group, route);
        _core.LogClientFault(_registration.Name, exception);
        return true;
    }

    private bool Unserved(Exception exception, Route route, CancellationToken cancellationToken) =>
        exception is CacheUnavailableException || Faulted(exception, route, cancellationToken);

    /// <summary>Evict on this node and advance the mark; a write of unknown outcome stays off the local tier until it can no longer land, then does both again. The caller publishes once the key's lock is released.</summary>
    private void Settle(string key, WriteResult result, Route route, KeyState state, Announcement announcement)
    {
        if (result.Outcome is WriteOutcome.NotSent or Unchanged)
        {
            return;
        }

        if (result.RemovedValue)
        {
            announcement.Effect = KeyEffect.Removes;
        }

        if (result.Outcome == WriteOutcome.Unknown)
        {
            var window = PendingWindow(result.SettleWithin);
            var settlement = Client(route).SettledAsync(key);
            _pending.Begin(key, window, ReferenceEquals(settlement, PathClientTasks.NoPendingRetry) ? null : settlement, cause: announcement.Cause);
            RouterTelemetry.CountPending(_registration.Name, _registration.Group, route);
        }

        _core.Tier.Evict(new LocalKey(_registration.Name, key));
        _library.KeyChanged(key);
        if (_inPlaceSource is not null && announcement.StoresValue && result.Outcome == WriteOutcome.Committed)
        {
            state.AdvanceForLocalWrite();
        }
        else
        {
            state.Advance();
        }

        // A caller that starts now must not join a load that began before this write.
        _flights.TryRemove(key, out _);
        announcement.Route = route;
        NoteStored(key, result.Outcome == WriteOutcome.Committed, state, announcement);
    }
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask PublishKeyAsync(string key, DateTimeOffset? setDeadline, Route route, EventCause cause)
    {
        bool published;
        if (_instanceChannel is { } channel)
        {
            published = await PublishOnInstancesAsync(channel, key, cause, setDeadline, announce: true).ConfigureAwait(false);
        }
        else
        {
            published = await PublishSourceKeyAsync(key, setDeadline, cause).ConfigureAwait(false);
        }

        if (!published)
        {
            CountPublishFailure(route);
            _retrier.ReportKey(key, route, cause);
        }
    }

    private ValueTask<bool> PublishSourceKeyAsync(string key, DateTimeOffset? setDeadline, EventCause cause, bool ownTopic = true) =>
        _publisher is { } publisher && setDeadline is null && cause == EventCause.None && Merging(ownTopic) is { } merger
            ? PublishMergingAsync(publisher, merger, key)
            : PublishUnmergedSourceKeyAsync(key, setDeadline, cause, ownTopic);

    /// <summary>The merger of the removals on the cache's own topic; null where they are not merged: on the destination of an instance move, whose entries are held and replayed one per key.</summary>
    private RemovalMerger? Merging(bool ownTopic) => ownTopic && _instanceChannel is null ? _removals : null;

    /// <summary>The own topic takes the removal through the merger; a direct peer topic still gets its own event per key. Published only once both took it.</summary>
    private ValueTask<bool> PublishMergingAsync(CacheEventPublisher publisher, RemovalMerger merger, string key)
    {
        var own = merger.PublishAsync(key);
        return _direct is { } direct ? BothAsync(own, TryPublishRemovalAsync(publisher, key, direct.Key)) : own;
    }

    private ValueTask<bool> PublishUnmergedSourceKeyAsync(string key, DateTimeOffset? setDeadline, EventCause cause, bool ownTopic)
    {
        if (_publisher is not { } publisher)
        {
            return ValueTask.FromResult(false);
        }

        if (setDeadline is not { } expiration)
        {
            return PublishOnTopicsAsync(
                (Publisher: publisher, Key: key, Expiration: _core.Clock.GetUtcNow(), Cause: cause),
                static s => s.State.Publisher.CacheRemovedAsync(new RouterEntryOptions(s.State.Key, s.Topic, s.State.Expiration), entryType: null, s.State.Cause),
                ownTopic);
        }

        // The type of a set tells a write already.
        return PublishOnTopicsAsync(
            (Publisher: publisher, Key: key, Expiration: expiration, Cause: cause == EventCause.Write ? EventCause.None : cause),
            static s => s.State.Publisher.CacheSetAsync(new RouterEntryOptions(s.State.Key, s.Topic, s.State.Expiration), entryType: null, s.State.Cause),
            ownTopic);
    }

    /// <summary>Hands the announcement to the retrier worker, so the caller never waits on the library.</summary>
    private void AnnounceFromBypass(string key, Route route, EventCause cause)
    {
        // No node of this cache has a local copy to evict (the cap is the cache's own setting) or remembers a fill to take back.
        if (_registration.LocalCap <= TimeSpan.Zero && _stored is null)
        {
            return;
        }

        if (_publisher is null)
        {
            CountPublishFailure(route);
            return;
        }

        _retrier.ReportKey(key, route, cause);
    }

    // A pending key that settles is announced again on every topic its write reached: the own and each other live version's.
    private async ValueTask AnnounceChangeAsync(string key, Route route, EventCause cause)
    {
        if (cause == EventCause.Undo)
        {
            await AnnounceUndoneAsync(key, route).ConfigureAwait(false);
            return;
        }

        var bridged = PublishBridgeAsync(BridgeMessageKind.Key, key).AsTask();
        if (!await PublishRemovalOnceAsync(key, cause).ConfigureAwait(false))
        {
            CountPublishFailure(route);
            _retrier.ReportKey(key, route, cause);
        }

        if (_versions?.Others is { Length: > 0 } others)
        {
            await PublishVersionRemovalsAsync(others, key, route, cause).ConfigureAwait(false);
        }

        await bridged.ConfigureAwait(false);
    }

    private ValueTask ClearLocalAndPublishAsync()
    {
        ClearLocal();
        _allHeard.Add(PeerChangeKinds.Removal);
        _batchLoads.Hear(null, PeerChangeKinds.Removal);
        return PublishClearAsync();
    }

    private async ValueTask PublishClearAsync()
    {
        var bridged = PublishBridgeAsync(BridgeMessageKind.Clear, null).AsTask();
        if (!await PublishClearOnceAsync().ConfigureAwait(false))
        {
            CountPublishFailure(ClearRoute);
            _retrier.ReportClear(ClearRoute);
        }

        if (_versions?.Others is { Length: > 0 } others)
        {
            await Task.WhenAll(others.Select(PublishVersionClearAsync)).ConfigureAwait(false);
        }

        await bridged.ConfigureAwait(false);
    }

    private ValueTask PublishBridgeAsync(BridgeMessageKind kind, string? key, long? batchStarted = null) =>
        _core.Bridge is { } bridge ? bridge.PublishAsync(kind, _registration.Name, key, batchStarted) : ValueTask.CompletedTask;

    // Without a started library nothing can be published; the failure is counted and retried like any other.
    private ValueTask<bool> PublishRemovalOnceAsync(string key, EventCause cause) =>
        _instanceChannel is { } channel ? PublishOnInstancesAsync(channel, key, cause) : PublishSourceRemovalAsync(key, cause);

    private ValueTask<bool> PublishClearOnceAsync() =>
        _instanceChannel is { } channel ? PublishOnInstancesAsync(channel, null, EventCause.None) : PublishSourceClearAsync();

    // A key, or the clear for null, goes on each instance the adopted state publishes on, and on both while none is known; it is published only
    // once each of them took it, so the retrier sends it again on both. On the destination a key is always a removal, which evicts as a set does.
    private ValueTask<bool> PublishOnInstancesAsync(InstanceChannel channel, string? key, EventCause cause, DateTimeOffset? setDeadline = null, bool announce = false)
    {
        var state = channel.State;
        var onSource = state is null || InstanceBroadcastPlan.Publishes(state, RecordSide.Src);

        // Direct caches of the value type stay on the source, so its direct peer topic is published in every state.
        var source = onSource || _direct is not null
            ? PublishOnSourceAsync(key, setDeadline, announce, ownTopic: onSource, cause)
            : ValueTask.FromResult(true);
        var destination = state is null || InstanceBroadcastPlan.Publishes(state, RecordSide.Dst)
            ? TryPublishAsync((Channel: channel, Key: key, _core.Clock, Cause: cause), static s => s.Channel.PublishAsync(s.Key, s.Clock, s.Cause))
            : ValueTask.FromResult(true);
        return BothAsync(source, destination);
    }

    private ValueTask<bool> PublishOnSourceAsync(string? key, DateTimeOffset? setDeadline, bool announce, bool ownTopic, EventCause cause)
    {
        if (key is null)
        {
            return PublishSourceClearAsync(ownTopic);
        }

        return announce ? PublishSourceKeyAsync(key, setDeadline, cause, ownTopic) : PublishSourceRemovalAsync(key, cause, ownTopic);
    }

    private ValueTask<bool> PublishSourceRemovalAsync(string key, EventCause cause, bool ownTopic = true) =>
        _publisher is { } publisher && cause == EventCause.None && Merging(ownTopic) is { } merger
            ? PublishMergingAsync(publisher, merger, key)
            : PublishUnmergedSourceRemovalAsync(key, cause, ownTopic);

    private ValueTask<bool> PublishUnmergedSourceRemovalAsync(string key, EventCause cause, bool ownTopic) =>
        _publisher is { } publisher
            ? PublishOnTopicsAsync((Publisher: publisher, Key: key, _core.Clock, Cause: cause), static s => s.State.Publisher.RemovalAsync(s.State.Key, s.Topic, s.State.Clock, s.State.Cause), ownTopic)
            : ValueTask.FromResult(false);

    private ValueTask<bool> PublishSourceClearAsync(bool ownTopic = true) =>
        _publisher is { } publisher ? PublishOnTopicsAsync(publisher, static s => s.State.TopicInvalidatedAsync(s.Topic), ownTopic) : ValueTask.FromResult(false);

    private ValueTask<bool> TryPublishRemovalAsync(CacheEventPublisher publisher, string key, TopicKey topic, EventCause cause = EventCause.None) =>
        TryPublishAsync((Publisher: publisher, Key: key, Topic: topic, _core.Clock, Cause: cause), static state => state.Publisher.RemovalAsync(state.Key, state.Topic, state.Clock, state.Cause));

    private void CountPublishFailure(Route route)
    {
        RouterTelemetry.CountPublishFailed(_registration.Name, _registration.Group, route);
        _core.LogPublishFailed(_registration.Name);
    }

    private readonly record struct FillGuard(long Generation, long Epoch, string? ReadIn = null);

    private readonly record struct LoadedKey(string Key, LocalKey Local, KeyState State, FillMark Mark, FillGuard Guard);

    private readonly record struct Loaded(T? Value, Route Write, bool Found = false, SourceStaleCandidate<T>? Stale = null, DateTimeOffset? Expiration = null, bool NoAnswer = false, FillEvidence? Evidence = null);

    /// <summary>One key of a batch that the local tier did not answer, held from before its read; the default is one it did.</summary>
    private readonly record struct RoutedRead(LoadedKey Key, ValueTask<Loaded> Pending);

    /// <summary>The topic a direct cache of the value type uses, and this cache's subscription to it.</summary>
    private sealed record DirectPeerTopic(TopicKey Key, ITopic<ICacheEvent> Handle, IDisposable Subscription);

    /// <summary>The topic of another version: its publisher, made once the library is up, and its own retry worker.</summary>
    private sealed class VersionTopic
    {
        private readonly RoutedCache<T> _owner;
        private readonly string _eventName;
        private readonly TopicKey _topic;
        private CacheEventPublisher? _publisher;

        public VersionTopic(RoutedCache<T> owner, string version)
        {
            _owner = owner;
            _eventName = RouterTopics.EventName(owner._registration.Name, version);
            _topic = RouterTopics.Of(_eventName);
            Retrier = new InvalidationRetrier(owner._core, owner.RetryBudget, PublishRemovalAsync, PublishClearAsync, owner.CountPublishFailure);
        }

        public InvalidationRetrier Retrier { get; }

        public ValueTask<bool> PublishRemovalAsync(string key, EventCause cause) =>
            Publisher() is { } publisher
                ? _owner.TryPublishRemovalAsync(publisher, key, _topic, cause)
                : ValueTask.FromResult(false);

        public ValueTask<bool> PublishUndoneAsync(string? key) =>
            Publisher() is { } publisher ? _owner.TryPublishUndoneAsync(publisher, _topic, key) : ValueTask.FromResult(false);

        public ValueTask<bool> PublishClearAsync() =>
            Publisher() is { } publisher ? _owner.TryPublishAsync((Publisher: publisher, Topic: _topic), static state => state.Publisher.TopicInvalidatedAsync(state.Topic)) : ValueTask.FromResult(false);

        private CacheEventPublisher? Publisher()
        {
            if (_publisher is null && _owner._topics is { } topics && _owner._events is { } events)
            {
                _publisher = new CacheEventPublisher(_eventName, topics, events, NullLogger.Instance);
            }

            return _publisher;
        }
    }

    private sealed class Announcement
    {
        public Route? Route { get; set; }

        public KeyEffect Effect { get; set; }

        public bool StoresValue => Effect.Deadline is not null;

        /// <summary>The value came from a generator, so a change by a peer since is newer than it.</summary>
        public bool Generated { get; set; }

        /// <summary>The command takes back a generated value.</summary>
        public bool Undoes { get; init; }

        /// <summary>The last fill of the key that was remembered when the command was sent.</summary>
        public long Mark { get; set; }

        /// <summary>What the peers are told of the change.</summary>
        public EventCause Cause => this switch
        {
            { Undoes: true } => EventCause.Undo,
            { StoresValue: true } => Generated ? EventCause.Fill : EventCause.Write,
            _ => Effect.KeepsValue ? EventCause.Refresh : EventCause.None,
        };

        /// <summary>What was heard before the guard of the generated value was checked: nothing of it came after the load began.</summary>
        public HeardMark Heard { get; set; }

        /// <summary>The client the last command went to.</summary>
        public IPathClient<T>? Client { get; set; }

        public void Reset()
        {
            Route = null;
            Client = null;
            Generated = false;
        }
    }

    private sealed class LibraryAttachment(RoutedCache<T> owner, IPathClient<T> library, CacheEventPublisher publisher, ITopic<ICacheEvent> topic, IDisposable subscription, DirectPeerTopic? direct, VersionClients<IPathClient<T>>? versions, (ITopicProvider Topics, ICacheEventFactory Events, IVersionSweep? Sweep) channel) : IRouterParticipant.IAttachment
    {
        private bool _committed;

        public InstanceChannel? Channel { get; init; }

        public RemovalMerger? Removals { get; init; }

        public void Commit()
        {
            if (Interlocked.CompareExchange(ref owner._attached, 1, 0) != 0)
            {
                subscription.Dispose();
                direct?.Subscription.Dispose();
                Channel?.Dispose();
                versions?.Dispose();
                return;
            }

            _committed = true;
            owner._topics = channel.Topics;
            owner._events = channel.Events;
            owner._sweep = channel.Sweep;
            owner._versionClients = versions;
            owner._subscription = subscription;

            // Before the own topic: IsSubscribed reads the own topic first and must not see it without the direct one.
            owner._direct = direct;
            owner._instanceChannel = Channel;
            Volatile.Write(ref owner._topicHandle, topic);

            // Before the publisher: whoever sees the publisher sees the merger.
            owner._removals = Removals;
            owner._publisher = publisher;
            owner.RecordFills(library, channel.Topics);
            owner._library = library;
        }

        public void Dispose()
        {
            if (!_committed)
            {
                subscription.Dispose();
                direct?.Subscription.Dispose();
                Channel?.Dispose();
                versions?.Dispose();
            }
        }
    }
}
