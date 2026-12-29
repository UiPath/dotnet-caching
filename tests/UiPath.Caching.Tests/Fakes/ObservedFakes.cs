using System.Collections.Concurrent;
using System.Reflection;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Primitives;

namespace UiPath.Caching.Tests.Fakes;

/// <summary>A store the test can reach, to write beside the cache.</summary>
internal interface IHeldStore
{
    IMemoryCache Store { get; }
}

/// <summary>A clock over a <see cref="ManualTimeProvider"/> that counts its timestamp readings and can hold the next caller inside <see cref="GetTimestamp"/> until the test lets it go.</summary>
internal sealed class CallClock(ManualTimeProvider time) : TimeProvider
{
    private readonly ManualResetEventSlim _release = new(true);
    private TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _armed;
    private int _calls;

    public ManualTimeProvider Time => time;

    /// <summary>How many timestamp readings were made.</summary>
    public int Calls => Volatile.Read(ref _calls);

    /// <summary>Completes when a caller is held.</summary>
    public Task Entered => Volatile.Read(ref _entered).Task;

    public override long TimestampFrequency => time.TimestampFrequency;

    public override DateTimeOffset GetUtcNow() => time.GetUtcNow();

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) => time.CreateTimer(callback, state, dueTime, period);

    public override long GetTimestamp()
    {
        Interlocked.Increment(ref _calls);
        if (Interlocked.CompareExchange(ref _armed, 0, 1) == 1)
        {
            Volatile.Read(ref _entered).TrySetResult();
            _release.Wait(TestContext.Current.CancellationToken);
        }

        return time.GetTimestamp();
    }

    /// <summary>Holds the next timestamp reading, whichever thread makes it.</summary>
    public void Hold()
    {
        _release.Reset();
        Volatile.Write(ref _entered, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
        Volatile.Write(ref _armed, 1);
    }

    /// <summary>Lets the held caller go.</summary>
    public void Let()
    {
        Volatile.Write(ref _armed, 0);
        _release.Set();
    }

    public void ResetCalls() => Interlocked.Exchange(ref _calls, 0);
}

/// <summary>A plain <see cref="MemoryCache"/>, which a span lookup can use, that the test can reach.</summary>
internal sealed class OpenMemoryCacheFactory(TimeProvider clock) : IMemoryCacheFactory, IHeldStore
{
    public IMemoryCache Store { get; private set; } = null!;

    public IMemoryCache Get(IMemoryCacheOptions memoryOptions) =>
        Store ??= new MemoryCacheFactory(clock, NullLoggerFactory.Instance).Get(memoryOptions);
}

/// <summary>A real <see cref="MemoryCache"/> that tells the test every eviction: the value, and why it left.</summary>
internal sealed class LoggedMemoryCacheFactory(TimeProvider clock) : IMemoryCacheFactory, IHeldStore
{
    private readonly Lock _gate = new();
    private readonly List<(object? Value, EvictionReason Reason)> _evictions = [];

    public AsyncTestSignal Changes { get; } = new();

    public IMemoryCache Store { get; private set; } = null!;

    public IReadOnlyList<(object? Value, EvictionReason Reason)> Evictions
    {
        get
        {
            lock (_gate)
            {
                return [.. _evictions];
            }
        }
    }

    public IMemoryCache Get(IMemoryCacheOptions memoryOptions) =>
        Store ??= new Logged(new MemoryCacheFactory(clock, NullLoggerFactory.Instance).Get(memoryOptions), this);

    private void Left(object? value, EvictionReason reason)
    {
        lock (_gate)
        {
            _evictions.Add((value, reason));
        }

        Changes.Pulse();
    }

    private sealed class Logged(IMemoryCache inner, LoggedMemoryCacheFactory owner) : IMemoryCache
    {
        public Microsoft.Extensions.Caching.Memory.ICacheEntry CreateEntry(object key) => new LoggedEntry(inner.CreateEntry(key), owner);

        public void Remove(object key) => inner.Remove(key);

        public bool TryGetValue(object key, out object? value) => inner.TryGetValue(key, out value);

        public void Dispose() => inner.Dispose();
    }

    /// <summary>Registers the log as the last eviction callback, so the cache's own callbacks have run when the log shows the leaving.</summary>
    private sealed class LoggedEntry(Microsoft.Extensions.Caching.Memory.ICacheEntry inner, LoggedMemoryCacheFactory owner) : Microsoft.Extensions.Caching.Memory.ICacheEntry
    {
        public object Key => inner.Key;

        public object? Value
        {
            get => inner.Value;
            set => inner.Value = value;
        }

        public DateTimeOffset? AbsoluteExpiration
        {
            get => inner.AbsoluteExpiration;
            set => inner.AbsoluteExpiration = value;
        }

        public TimeSpan? AbsoluteExpirationRelativeToNow
        {
            get => inner.AbsoluteExpirationRelativeToNow;
            set => inner.AbsoluteExpirationRelativeToNow = value;
        }

        public TimeSpan? SlidingExpiration
        {
            get => inner.SlidingExpiration;
            set => inner.SlidingExpiration = value;
        }

        public IList<IChangeToken> ExpirationTokens => inner.ExpirationTokens;

        public IList<PostEvictionCallbackRegistration> PostEvictionCallbacks => inner.PostEvictionCallbacks;

        public CacheItemPriority Priority
        {
            get => inner.Priority;
            set => inner.Priority = value;
        }

        public long? Size
        {
            get => inner.Size;
            set => inner.Size = value;
        }

        public void Dispose()
        {
            inner.RegisterPostEvictionCallback(static (_, value, reason, state) => ((LoggedMemoryCacheFactory)state!).Left(value, reason), owner);
            inner.Dispose();
        }
    }
}

/// <summary>A store that asks no token and expires nothing: it holds what it was given until a removal names the key.</summary>
internal sealed class PlainMemoryCacheFactory : IMemoryCacheFactory, IHeldStore
{
    public PlainMemoryCache Store { get; } = new();

    IMemoryCache IHeldStore.Store => Store;

    public IMemoryCache Get(IMemoryCacheOptions memoryOptions) => Store;
}

/// <summary>The store of <see cref="PlainMemoryCacheFactory"/>.</summary>
internal sealed class PlainMemoryCache : IMemoryCache
{
    private readonly ConcurrentDictionary<object, object?> _values = new();
    private readonly ConcurrentQueue<object> _removed = new();
    private readonly ConcurrentDictionary<object, int> _tokens = new();
    private int _hidden;

    /// <summary>The keys a removal was sent for, in order.</summary>
    public IReadOnlyCollection<object> Removed => _removed;

    /// <summary>Puts a value under a key, as another cache on the store would.</summary>
    public void Put(object key, object? value) => _values[key] = value;

    /// <summary>How many expiration tokens the entry committed under <paramref name="key"/> held.</summary>
    public int TokensOf(object key) => _tokens[key];

    public Microsoft.Extensions.Caching.Memory.ICacheEntry CreateEntry(object key) => new Entry(this, key);

    public void Remove(object key)
    {
        _removed.Enqueue(key);
        _values.TryRemove(key, out _);
    }

    public bool TryGetValue(object key, out object? value)
    {
        if (Volatile.Read(ref _hidden) > 0 && Interlocked.Decrement(ref _hidden) >= 0)
        {
            value = null;
            return false;
        }

        return _values.TryGetValue(key, out value);
    }

    /// <summary>Answers that the next <paramref name="lookups"/> lookups find nothing, whatever the store holds.</summary>
    public void HideFor(int lookups) => Volatile.Write(ref _hidden, lookups);

    public void Dispose()
    {
    }

    private sealed class Entry(PlainMemoryCache owner, object key) : Microsoft.Extensions.Caching.Memory.ICacheEntry
    {
        public object Key => key;

        public object? Value { get; set; }

        public DateTimeOffset? AbsoluteExpiration { get; set; }

        public TimeSpan? AbsoluteExpirationRelativeToNow { get; set; }

        public TimeSpan? SlidingExpiration { get; set; }

        public IList<IChangeToken> ExpirationTokens { get; } = [];

        public IList<PostEvictionCallbackRegistration> PostEvictionCallbacks { get; } = [];

        public CacheItemPriority Priority { get; set; }

        public long? Size { get; set; }

        public void Dispose()
        {
            owner._tokens[key] = ExpirationTokens.Count;
            owner._values[key] = Value;
        }
    }
}

/// <summary>An inner tier that implements no interface of the library's own, counts every call by member and answers a miss, or the entry the test holds out for it.</summary>
internal class TierDouble : DispatchProxy
{
    private readonly ConcurrentQueue<string> _calls = new();

    /// <summary>The entry a read answers; a miss when null. Its value must be of the type the read asks for.</summary>
    public ICacheEntry? Held { get; set; }

    /// <summary>Runs on each call, with the member's name, before the tier answers.</summary>
    public Action<string>? OnCall { get; set; }

    /// <summary>The members called, in order.</summary>
    public IReadOnlyCollection<string> Calls => _calls;

    public int Total => _calls.Count;

    /// <summary>The tier as an <typeparamref name="T"/>, and the object that counts.</summary>
    public static (T Cache, TProxy Tier) Make<T, TProxy>()
        where T : class
        where TProxy : TierDouble
    {
        var proxy = Create<T, TProxy>();
        return (proxy, (TProxy)(object)proxy);
    }

    public int Count(string member) => _calls.Count(call => call == member);

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        var method = targetMethod!;
        _calls.Enqueue(method.Name);
        OnCall?.Invoke(method.Name);
        if (method.Name is "get_Name")
        {
            return "Tier";
        }

        if (method.ReturnType == typeof(void))
        {
            return null;
        }

        if (method.ReturnType == typeof(ValueTask<bool>))
        {
            return new ValueTask<bool>(method.Name is not nameof(ICache.ContainsAsync));
        }

        var result = method.ReturnType.GetGenericArguments()[0];
        var answer = method.Name is nameof(IHashCache.GetMetadataAsync) ? null : Miss(result, args!);
        // By the constructor that takes the result: a null answer matches the task and source constructors too.
        return typeof(ValueTask<>).MakeGenericType(result).GetConstructor([result])!.Invoke([answer]);
    }

    private static object Absent(Type entry) =>
        Activator.CreateInstance(typeof(TestCacheEntry<>).MakeGenericType(entry.GetGenericArguments()[0]))!;

    private object? Miss(Type result, object?[] args)
    {
        if (result.IsGenericType && result.GetGenericTypeDefinition() == typeof(ICacheEntry<>))
        {
            return Held is { } held && result.IsInstanceOfType(held) ? held : Absent(result);
        }

        if (result.IsArray && result.GetElementType() is { IsGenericType: true } pair && pair.GetGenericTypeDefinition() == typeof(KeyValuePair<,>))
        {
            var keys = (CacheKey[])args[0]!;
            var values = Array.CreateInstance(pair, keys.Length);
            var valueType = pair.GetGenericArguments()[1];
            for (var i = 0; i < keys.Length; i++)
            {
                var answer = valueType.IsGenericType && valueType.GetGenericTypeDefinition() == typeof(ICacheEntry<>) ? Miss(valueType, args) : null;
                values.SetValue(Activator.CreateInstance(pair, keys[i], answer), i);
            }

            return values;
        }

        if (result.IsGenericType && result.GetGenericTypeDefinition() == typeof(IDictionary<,>) && result.GetGenericArguments()[0] == typeof(string))
        {
            return Activator.CreateInstance(typeof(Dictionary<,>).MakeGenericType(result.GetGenericArguments()));
        }

        return result.IsValueType ? Activator.CreateInstance(result) : null;
    }
}

/// <summary>A <see cref="TierDouble"/> that implements the library's frame-tier interface.</summary>
internal class FrameTierDouble : TierDouble, IFrameTier
{
    public bool MetWindowedFrame { get; set; }

    public bool KeepsBounds { get; set; } = true;

    public TimeProvider? ObservedClock { get; private set; }

    /// <summary>The tier as an <see cref="ICache"/>, and the object that counts.</summary>
    public static (ICache Cache, FrameTierDouble Tier) ForCache(TimeProvider clock, bool keepsBounds = true)
    {
        var (cache, tier) = Make<ICache, FrameTierDouble>();
        tier.KeepsBounds = keepsBounds;
        tier.ObservedClock = clock;
        return (cache, tier);
    }

    /// <summary>The tier as an <see cref="IHashCache"/>, and the object that counts.</summary>
    public static (IHashCache Cache, FrameTierDouble Tier) ForHashCache(bool keepsBounds = true)
    {
        var (cache, tier) = Make<IHashCache, HashFrameTierDouble>();
        tier.KeepsBounds = keepsBounds;
        return (cache, tier);
    }
}

/// <summary>A <see cref="FrameTierDouble"/> of a hash cache, which takes every write and tells of each merge that it found a hash.</summary>
internal class HashFrameTierDouble : FrameTierDouble, ISharedHashTier
{
    void ISharedTier.Invalidated(CacheKey key)
    {
    }

    void ISharedTier.InvalidatedAll()
    {
    }

    IDisposable ISharedTier.DemandMaster() => NoMasterScope.Instance;

    ValueTask<VersionedWrite> ISharedHashTier.SetVersionedAsync<T>(CacheKey cacheKey, IDictionary<string, T?> values, HashCacheEntryOptions options, CachePolicy? policy, PeerFieldLimits limits, CancellationToken token)
        where T : default => throw new NotSupportedException();

    ValueTask<VersionedWrite> ISharedHashTier.MergeUncountedAsync<T>(CacheKey cacheKey, IDictionary<string, T?> values, HashCacheEntryOptions options, CachePolicy? policy, CancellationToken token)
        where T : default => new(new VersionedWrite(true, 0, null, Existed: true));

    ValueTask<VersionedWrite> ISharedHashTier.FillVersionedAsync<T>(CacheKey cacheKey, IDictionary<string, T?> values, HashCacheEntryOptions options, CachePolicy? policy, PeerFieldLimits limits, bool counted, CancellationToken token)
        where T : default => new(new VersionedWrite(true, 0, null));

    ValueTask<bool> ISharedHashTier.RemoveIfUnreadableAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token) => throw new NotSupportedException();

    bool ISharedHashTier.TryDecodeFields<T>(IReadOnlyDictionary<string, byte[]?> encoded, CachePolicy? policy, [System.Diagnostics.CodeAnalysis.MaybeNullWhen(false)] out Dictionary<string, T?> values)
        where T : default => throw new NotSupportedException();

    ValueTask<ICacheEntry<IDictionary<string, T?>>> ISharedHashTier.ReadForAdoptionAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token)
        where T : default => throw new NotSupportedException();
}

/// <summary>A string layered cache with no peers over a <see cref="FrameTierDouble"/>, on a clock a test moves; the cache adopts the observed entries the tier is told to hand up.</summary>
internal sealed class ObservedHarness : IDisposable
{
    public const string Key = "k";

    private static readonly DateTimeOffset Start = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    public ObservedHarness(Func<TimeProvider, IMemoryCacheFactory>? memory = null, IChangeTokenFactory? tokens = null, bool keepsBounds = true, bool shared = true)
    {
        Time = new ManualTimeProvider(Start);
        Clock = new CallClock(Time);
        (Inner, Tier) = FrameTierDouble.ForCache(Clock, keepsBounds);
        Memory = memory?.Invoke(Clock);
        Cache = InMemoryMultilayer.Cache(inner: shared ? Inner : null, clock: Clock, memory: Memory, tokens: tokens);
    }

    public ManualTimeProvider Time { get; }

    public CallClock Clock { get; }

    public ICache Inner { get; }

    public FrameTierDouble Tier { get; }

    public IMemoryCacheFactory? Memory { get; }

    public MultilayerCache Cache { get; }

    /// <summary>The store the cache holds its entries in.</summary>
    public IMemoryCache Store => ((IHeldStore)Memory!).Store;

    /// <summary>The bounds of a judgment made now.</summary>
    public ObservedBounds Life(TimeSpan fresh, TimeSpan window) => ObservedBounds.From(Clock, Clock.GetTimestamp(), fresh, window);

    /// <summary>An observed entry whose bounds were judged now and whose UTC expiration is <paramref name="utcLeft"/> from now; the fresh length when left out.</summary>
    public ICacheEntry<string> Observed(string value, TimeSpan fresh, TimeSpan window, TimeSpan? utcLeft = null) =>
        CacheEntryFactory.CreateObserved(value, Clock.GetUtcNow() + (utcLeft ?? fresh), Life(fresh, window));

    /// <summary>Has the cache read <paramref name="entry"/> from its inner tier and adopt it, then lets the tier answer a miss again.</summary>
    public async Task AdoptAsync(ICacheEntry<string> entry, CachePolicy policy)
    {
        Tier.Held = entry;
        (await Cache.GetAsync<string>(Key, policy, TestContext.Current.CancellationToken)).Should().Be(entry.Value);
        Tier.Held = null;
    }

    public void Dispose()
    {
        Clock.Let();
        Cache.Dispose();
    }
}
