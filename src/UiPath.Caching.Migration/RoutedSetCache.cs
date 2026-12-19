using System.Globalization;
using System.Text;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>A set cache of the router: the application's set cache, or the drain switch while its group moves. A cache the key move setup names refuses every call until the library is up.</summary>
internal sealed class RoutedSetCache : IRouterParticipant, ISetCache
{
    private const string NoClear = "A set cache has no clear through the router: remove its keys with RemoveAsync.";
    private static readonly CompositeFormat InstanceMoveNeedsRedis = CompositeFormat.Parse("Set cache '{0}' is in a group with an instance move, so it must be the Redis-only set cache.");

    private readonly RouterCore _core;
    private readonly RouterSetCacheRegistration _registration;
    private readonly ISetCache _cache;
    private readonly bool _inKeyMoveGroup;
    private volatile ISetCache? _library;

    public RoutedSetCache(RouterCore core, RouterSetCacheRegistration registration, bool moves, bool instanceMove = false)
    {
        _core = core;
        _registration = registration;
        _cache = registration.Cache ?? throw new ArgumentException($"Set cache '{registration.Name}' has no cache.", nameof(registration));
        _inKeyMoveGroup = moves;
        _library = moves || instanceMove ? null : _cache;
        core.Register(this);
    }

    public bool IsSubscribed => _library is not null;

    public TimeSpan RegisteredPendingWindow => TimeSpan.Zero;

    public TopicKey? Topic => null;

    public string Name => _cache.Name;

    internal ISetCache? Library => _library;

    private ISetCache Path => _library ?? throw new CacheUnavailableException($"Set cache '{_registration.Name}' is not ready: the router's library has not started.");

    public IRouterParticipant.IAttachment Prepare(LibraryParts library) => new Attachment(this, LibraryClient(library));

    public async ValueTask<bool> AddAsync<T>(CacheKey cacheKey, T item, CachePolicy? policy, CancellationToken token = default)
    {
        using var admission = _core.Admit();
        Guard(cacheKey);
        return await Path.AddAsync(cacheKey, item, policy, token).ConfigureAwait(false);
    }

    public async ValueTask<long> AddAsync<T>(CacheKey cacheKey, IEnumerable<T> items, CachePolicy? policy, CancellationToken token = default)
    {
        using var admission = _core.Admit();
        Guard(cacheKey);
        return await Path.AddAsync(cacheKey, items, policy, token).ConfigureAwait(false);
    }

    public async ValueTask<long> AddAsync<T>(CacheKey cacheKey, IEnumerable<T> items, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default)
    {
        using var admission = _core.Admit();
        Guard(cacheKey);
        return await Path.AddAsync(cacheKey, items, expiration, policy, token).ConfigureAwait(false);
    }

    public async ValueTask<long> AddAsync<T>(CacheKey cacheKey, IEnumerable<T> items, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default)
    {
        using var admission = _core.Admit();
        Guard(cacheKey);
        return await Path.AddAsync(cacheKey, items, expiration, policy, token).ConfigureAwait(false);
    }

    public async ValueTask<T?> PopAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        using var admission = _core.Admit();
        Guard(cacheKey);
        return await Path.PopAsync<T>(cacheKey, policy, token).ConfigureAwait(false);
    }

    public async ValueTask<IReadOnlyCollection<T?>> PopAsync<T>(CacheKey cacheKey, long count, CachePolicy? policy, CancellationToken token = default)
    {
        using var admission = _core.Admit();
        Guard(cacheKey);
        return await Path.PopAsync<T>(cacheKey, count, policy, token).ConfigureAwait(false);
    }

    public async ValueTask<IReadOnlyCollection<T?>> MembersAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        using var admission = _core.Admit();
        Guard(cacheKey);
        return await Path.MembersAsync<T>(cacheKey, policy, token).ConfigureAwait(false);
    }

    public async ValueTask<bool> ContainsItemAsync<T>(CacheKey cacheKey, T item, CancellationToken token = default)
    {
        using var admission = _core.Admit();
        Guard(cacheKey);
        return await Path.ContainsItemAsync(cacheKey, item, token).ConfigureAwait(false);
    }

    public async ValueTask<long> CountAsync<T>(CacheKey cacheKey, CancellationToken token = default)
    {
        using var admission = _core.Admit();
        Guard(cacheKey);
        return await Path.CountAsync<T>(cacheKey, token).ConfigureAwait(false);
    }

    public async ValueTask<bool> RemoveItemAsync<T>(CacheKey cacheKey, T item, CancellationToken token = default)
    {
        using var admission = _core.Admit();
        Guard(cacheKey);
        return await Path.RemoveItemAsync(cacheKey, item, token).ConfigureAwait(false);
    }

    public async ValueTask<long> RemoveItemsAsync<T>(CacheKey cacheKey, IEnumerable<T> items, CancellationToken token = default)
    {
        using var admission = _core.Admit();
        Guard(cacheKey);
        return await Path.RemoveItemsAsync(cacheKey, items, token).ConfigureAwait(false);
    }

    public async ValueTask<bool> RemoveAsync<T>(CacheKey cacheKey, CancellationToken token = default)
    {
        using var admission = _core.Admit();
        Guard(cacheKey);
        return await Path.RemoveAsync<T>(cacheKey, token).ConfigureAwait(false);
    }

    public async ValueTask<bool> ContainsAsync<T>(CacheKey cacheKey, CancellationToken token = default)
    {
        using var admission = _core.Admit();
        Guard(cacheKey);
        return await Path.ContainsAsync<T>(cacheKey, token).ConfigureAwait(false);
    }

    public ValueTask ClearAsync(CancellationToken cancellationToken = default) => throw new NotSupportedException(NoClear);

    public Task WhenPendingSettledAsync() => Task.CompletedTask;

    public IReadOnlyList<(string Cache, string Key, DateTimeOffset Until)> PendingKeys() => [];

    public Task StopRetriesAsync() => Task.CompletedTask;

    public void WarnRetriesInFlight()
    {
        // A set call has no retry that outlives it.
    }

    public void ResetLocal()
    {
        // A set cache keeps no local copy.
    }

    public void EvictLocal(string key)
    {
        // A set cache keeps no local copy.
    }

    public Task FlushAsync() => Task.CompletedTask;

    public Task InvalidateAsync() => Task.CompletedTask;

    public void Dispose()
    {
        // The application's set cache belongs to the application.
    }

    // The application's own set cache is called directly outside a move and never maps the key itself. When it is served on the connection the stack's maintainer writes to, the registration's guarded map is asked here: a key in the maintainer's keyspace is refused before it reaches the cache. A set served on another connection cannot collide with it.
    private void Guard(CacheKey cacheKey)
    {
        if (_registration.Reserved is { } reserved && ReferenceEquals(_library, _cache) && reserved.Serves(_cache) && !cacheKey.IsNull)
        {
            _ = reserved.CheckPhysical(_registration.Name, _registration.RedisKey(cacheKey.Name), _cache);
        }
    }

    // The drain switch across the two instances of an instance move, or on one instance when the key move setup binds the cache; the application's set cache otherwise.
    private ISetCache LibraryClient(LibraryParts library)
    {
        if (library.InstanceMoves?.Invoke(_registration.Group) is { } runtime)
        {
            return InstanceClientFor(library, runtime);
        }

        if (library.KeyMove is not { } plane || library.Binder?.BindSet(_registration.Name) is not { } keys || _cache is not RedisSetCache redis)
        {
            return _cache;
        }

        return new KeyMoveSetClient(new KeyMoveSetClientParts(_registration.Group, _registration.Name, keys.InPlace, keys.Standard, redis, plane, _core.Clock, SetCacheRuntime.Of(redis))
        {
            Options = library.Binder.Options,
            KeysOnNewSide = keys.KeysOnNewSide,
        });
    }

    private KeyMoveSetClient InstanceClientFor(LibraryParts library, IInstanceMoveRuntime runtime)
    {
        if (_inKeyMoveGroup && library.KeyMove is not null)
        {
            throw RoutedCache<object>.InstanceMoveWithKeyMovePlane(_registration.Name);
        }

        if (_cache is not RedisSetCache redis)
        {
            throw new InvalidOperationException(string.Format(CultureInfo.InvariantCulture, InstanceMoveNeedsRedis, _registration.Name));
        }

        return new KeyMoveSetClient(new KeyMoveSetClientParts(_registration.Group, _registration.Name, _registration.RedisKey, _registration.RedisKey, redis, new InstanceMovePlane(runtime), _core.Clock, SetCacheRuntime.Of(redis))
        {
            Ends = () => new SetEnds(runtime.DataOf(RecordSide.Src), runtime.DataOf(RecordSide.Dst)),
            SourceBreaker = runtime.Breaker,
            ControlsAgree = id => runtime.ControlsAgree(_registration.Group, id),
        });
    }

    private sealed class Attachment(RoutedSetCache owner, ISetCache library) : IRouterParticipant.IAttachment
    {
        public void Commit() => owner._library = library;

        public void Dispose()
        {
            // Nothing is held until the commit.
        }
    }
}
