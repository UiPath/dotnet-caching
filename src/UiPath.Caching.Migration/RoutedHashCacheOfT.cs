using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

internal sealed partial class RoutedHashCache<T> : IRouterParticipant, IHashCache<T>, ISpanKeyHashCache<T>, IDisposable
    where T : class
{
    private static readonly CompositeFormat VersionedInInstanceMove = CompositeFormat.Parse("Cache '{0}' is versioned, and a versioned cache cannot be part of an instance move.");

    private static readonly CacheEntryFactory Entries = new();

    private readonly RouterCore _core;
    private readonly RouterHashCacheRegistration<T> _registration;
    private readonly GroupCutover? _cutover;
    private readonly IHashPathClient<T> _source;
    private readonly ConcurrentDictionary<string, SharedLoad<IDictionary<string, T?>>> _flights = new(StringComparer.Ordinal);
    private readonly CacheEpoch _epoch = new();
    private readonly KeyGates _keys = new();
    private readonly WriteFence _fence = new();
    private readonly PendingMutations _pending;
    private readonly VersionUnion? _versions;
    private readonly VersionRegistry.ServingStamp? _versionStamp;
    private readonly VersionedRedisKeys? _versionedKeys;
    private readonly VersionDeleteRetries? _versionDeletes;
    private IVersionSweep? _sweep;
    private VersionClients<IHashPathClient<T>>? _versionClients;
    private volatile IHashPathClient<T> _library = UnavailableHashPathClient<T>.Instance;
    private int _attached;
    private int _noVersionSetLogged;

    /// <summary>A cache whose library is not there yet: <see cref="Prepare(LibraryParts)"/> brings it in.</summary>
    public RoutedHashCache(RouterCore core, RouterHashCacheRegistration<T> registration, string? version = null)
    {
        _core = core;
        _registration = registration;
        _cutover = core.CutoverFor(registration.Group);
        _source = new SourceHashPathClient<T>(registration.Source ?? RetiredHashSource<T>.Instance, registration.Name, core.Clock);
        _pending = new PendingMutations(core, registration.Name, static (_, _) => ValueTask.CompletedTask, DetachKey);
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

    public RoutedHashCache(RouterCore core, RouterHashCacheRegistration<T> registration, IHashPathClient<T> library, string? version = null, Func<string, IHashPathClient<T>>? versionClient = null, IVersionSweep? sweep = null)
        : this(core, registration, version) => Attach(library, versionClient is null ? null : new VersionClients<IHashPathClient<T>>(versionClient), sweep);

    public bool IsSubscribed => Volatile.Read(ref _attached) == 1;

    public TimeSpan RegisteredPendingWindow => _registration.PendingWindow;

    public TopicKey? Topic => null;

    /// <summary>The library path in force: the key move client once the library is up and the cache is bound to a key move group.</summary>
    internal IHashPathClient<T> Library => _library;

    internal int HeldKeys => _keys.Count;

    internal int PendingCount => _pending.Count;

    internal PendingMutations Pending => _pending;

    /// <summary>The versions a delete reaches besides the own one; null for an unversioned cache.</summary>
    internal VersionUnion? Versions => _versions;

    /// <summary>The library clients of the other versions; null until the library is attached, and for an unversioned cache.</summary>
    internal VersionClients<IHashPathClient<T>>? VersionClients => _versionClients;

    private bool LibraryStampPending => _versionStamp is { Ready: false };

    public async ValueTask ClearAsync(CancellationToken cancellationToken = default)
    {
        var source = _registration.Source ?? throw NoSource.ClearRefused(_registration.Name);
        ThrowIfMoving();
        Route route = default;
        var stampPending = LibraryStampPending;
        using var admission = stampPending ? Admit(out route) : _core.Admit();
        if (stampPending)
        {
            _core.RequireSourceForUnstampedClear(_cutover, route, _registration.Name);
        }

        cancellationToken.ThrowIfCancellationRequested();
        var started = !stampPending;
        if (started)
        {
            Forget();
        }

        // Writes of this cache that are under way finish first and none starts until the own clear ends, so none lands in the middle of the scan.
        await _fence.EnterClearAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ThrowIfMoving();
            if (stampPending)
            {
                if (LibraryStampPending)
                {
                    _core.RequireSourceForUnstampedClear(_cutover, route, _registration.Name);
                }

                started = true;
                Forget();
            }

            await source.ClearAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            try
            {
                if (started)
                {
                    Forget();
                }
            }
            finally
            {
                _fence.ExitClear();
            }
        }

        // The writes of this node reach its own version only, so the sweep of the other versions holds none of them back.
        if (_versions?.Others is { Length: > 0 } others && _versionedKeys is { } keys)
        {
            await keys.SweepAsync(LibraryStampPending ? null : _sweep, others, _registration.Name, cancellationToken).ConfigureAwait(false);
        }
    }

    public void Dispose()
    {
        (_library as IDisposable)?.Dispose();
        _versionClients?.Dispose();
    }

    public void ResetLocal() => Forget();

    public void EvictLocal(string key) => DetachKey(key);

    public IReadOnlyList<(string Cache, string Key, DateTimeOffset Until)> PendingKeys() => [.. _pending.Snapshot().Select(p => (_registration.Name, p.Key, p.Until))];

    public IRouterParticipant.IAttachment Prepare(LibraryParts library)
    {
        var (client, versions) = LibraryClient(library);
        return new LibraryAttachment(this, client, versions, library.Sweep);
    }

    public Task WhenPendingSettledAsync() => _pending.WhenEmptyAsync();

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

    public Task InvalidateAsync() => Task.CompletedTask;

    public async Task FlushAsync()
    {
        await _pending.FlushAsync().ConfigureAwait(false);
        if (_versionDeletes is { } deletes)
        {
            await deletes.FlushAsync().ConfigureAwait(false);
        }
    }

    /// <summary>The worker that sends the failed deletes of another version again; null until a delete of it failed.</summary>
    internal InvalidationRetrier? VersionDeleteRetrier(string version) => _versionDeletes?.For(version);

    private void ThrowIfMoving()
    {
        if (_library.Moving)
        {
            throw new NotSupportedException($"Cache '{_registration.Name}' cannot be cleared by the router while its group's keys move: the move has its own clear, which closes the cache's gate on both sides.");
        }
    }

    private (IHashPathClient<T> Client, VersionClients<IHashPathClient<T>>? Versions) LibraryClient(LibraryParts library)
    {
        var store = library.HashStore ?? throw new InvalidOperationException($"The router has no library hash cache for '{_registration.Name}'.");
        Func<WriteLease>? writePolicy = _core.WriteFormats is { } formats && _cutover is { } cutover ? () => formats.Select(cutover) : null;
        LibraryHashPathClient<T> Plain(Func<string, string> redisKey) => new(store, library.Connection, redisKey, library.LibrarySettleWithin) { Cache = library.HashCache, Tier = library.HashTier, WritePolicy = writePolicy };
        var plain = Plain(_registration.RedisKey);
        Func<string, string, string>? versioned = _versionedKeys is { } keys ? keys.KeyOf : null;

        // A registration that carries its own binding keeps it; otherwise the key move setup binds the library's codecs.
        var binding = _registration.KeyMove ?? library.Binder?.BindHash<T>(_registration.Name, _registration.MaxHashFields);
        if (library.InstanceMoves?.Invoke(_registration.Group) is { } runtime)
        {
            return (InstanceMoveClientFor(library, runtime, binding ?? throw RoutedCache<object>.NoInstanceMoveBinding(_registration.Name)), null);
        }

        if (library.KeyMove is not { } plane || binding is null)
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

            return (plain, new VersionClients<IHashPathClient<T>>(v => Plain(key => versioned(key, v))));
        }

        if (_registration.Source is null)
        {
            NoSource.RequireDoneAndSwept(plane, _registration.Name, _registration.Group);
        }

        if (_registration.KeyMove is not null && library.Binder?.StandardKeyWithParts(_registration.Name) is { } standardKey)
        {
            binding = binding with { StandardKey = standardKey };
        }

        // The inventory judges the cache's hashes by the binding in force, whichever way it came.
        library.Binder?.RegisterHash(_registration.Name, binding);
        var client = new KeyMoveHashClient<T>(KeyMoveHashClientParts<T>.From(_registration.Group, _registration.Name, binding, plain, plane, _core.Clock, library.LibrarySettleWithin));

        VersionClients<IHashPathClient<T>>? others = null;
        if (versioned is not null)
        {
            // Another version runs the same state's delete steps over its own L and N, through a client of its own.
            var standardOf = library.Binder?.StandardKeyOfVersion(_registration.Name) ?? throw RoutedCache<T>.NoStandardKeyOfVersion(_registration.Name);
            _versions!.Attach(() => plane.VersionsOf(_registration.Name), () => plane.SharesStandardKeys(_registration.Name));
            others = new VersionClients<IHashPathClient<T>>(v => new KeyMoveHashClient<T>(client.Parts.ForVersion(v, versioned, standardOf, Plain(key => versioned(key, v)))));
        }

        if (library.Movers is { } movers)
        {
            RegisterMover(movers, client, others);
        }

        return (client, others);
    }

    private InstanceMoveHashClient<T> InstanceMoveClientFor(LibraryParts library, IInstanceMoveRuntime runtime, KeyMoveHashBinding<T> binding)
    {
        if (_versionedKeys is not null)
        {
            throw new NotSupportedException(string.Format(CultureInfo.InvariantCulture, VersionedInInstanceMove, _registration.Name));
        }

        var standardKey = _registration.KeyMove is not null && library.Binder?.StandardKeyWithParts(_registration.Name) is { } withParts ? withParts : binding.StandardKey;
        standardKey = StackReservedKeyspace.Guard(_registration.Reserved, _registration.Name, standardKey);
        var requirements = new InstanceMoveCacheRequirements(_registration.Name, binding.Durable, binding.NoOrigin, binding.AtMostOnce, binding.HardExpiry, MaxHashFields: binding.MaxHashFields, AcceptRefill: binding.AcceptRefill);
        return new InstanceMoveHashClient<T>(_registration.Group, requirements, standardKey, binding.Standard, runtime, _core.Clock, library.LibrarySettleWithin, HoldSourceAdmission);
    }

    private void HoldSourceAdmission(string key, TimeSpan settleWithin, AdmittedUnit admission) =>
        _pending.Begin(key, settleWithin > _registration.PendingWindow ? settleWithin : _registration.PendingWindow, admission: admission);

    // The mover promotes through the client's own promotion, so it helps a marked key the way the client does; another live version's keys go through that version's client.
    private void RegisterMover(MoveTargets movers, KeyMoveHashClient<T> client, VersionClients<IHashPathClient<T>>? others)
    {
        var versionMovers = others is null ? null : new VersionMovers<KeyMoveHashClient<T>>(v => (KeyMoveHashClient<T>)others.For(v), c => new HashMover<T>(c.Parts, c.Promotion, c.ReversePromotion));
        movers.Add(_registration.Group, new HashMover<T>(client.Parts, client.Promotion, client.ReversePromotion) { Versions = versionMovers is null ? null : versionMovers.For });
    }

    private bool Attach(IHashPathClient<T> library, VersionClients<IHashPathClient<T>>? versions, IVersionSweep? sweep)
    {
        if (Interlocked.CompareExchange(ref _attached, 1, 0) != 0)
        {
            return false;
        }

        _versionClients = versions;
        _sweep = sweep;
        _library = library;
        return true;
    }

    /// <summary>A load that began before this point must not write, and a caller that starts now must not join it.</summary>
    private void Forget()
    {
        _library.Gap();
        _epoch.Advance();
        _flights.Clear();
    }

    /// <summary>A caller that starts now must not join a load that began before, and a load that began before must not write.</summary>
    private void DetachKey(string key)
    {
        _keys.Advance(key);
        _library.KeyChanged(key);
        _flights.TryRemove(key, out _);
    }

    private IHashPathClient<T> Client(RoutePath path)
    {
        if (path == RoutePath.Source)
        {
            return _source;
        }

        return LibraryStampPending ? UnavailableHashPathClient<T>.Instance : _library;
    }

    private IHashPathClient<T> Client(Route route) => route.Hold ? UnavailableHashPathClient<T>.Instance : Client(route.Path);

    private bool MayFallBack(Route route) =>
        route.Other != RoutePath.Source || (_core.MaySourceFallback(_cutover) && !_library.NoFallback);

    private Admission Admit(out Route route) =>
        _cutover is null ? _core.Admit(_registration.Group, out route) : _core.Admit(_cutover, _registration.Group, out route);

    private DateTimeOffset? Deadline(CacheExpiry expiry) =>
        ExpiryDeadline.Of(expiry, _core.Clock, _registration.DefaultExpiry);

    private readonly record struct Loaded(HashRead<T> Read, Route Write, bool NoAnswer = false, bool InPlaceUnreadable = false)
    {
        /// <summary>What the first client answered when it did not read the hash and no other client had it; a get-or-add takes such a read as a miss.</summary>
        public ReadOutcome? Unread { get; init; }
    }

    private sealed class LibraryAttachment(RoutedHashCache<T> owner, IHashPathClient<T> library, VersionClients<IHashPathClient<T>>? versions, IVersionSweep? sweep) : IRouterParticipant.IAttachment
    {
        private bool _committed;

        public void Commit() => _committed = owner.Attach(library, versions, sweep);

        public void Dispose()
        {
            if (!_committed)
            {
                (library as IDisposable)?.Dispose();
                versions?.Dispose();
            }
        }
    }
}
