using System.Collections.Concurrent;
using System.Net;
using System.Reflection;
using StackExchange.Redis;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Benchmarks;

/// <summary>A Redis connector with no server: GET and SET hit a dictionary, and each GET completes on one reader thread that hands its continuation to the thread pool, as StackExchange.Redis does.</summary>
internal sealed class FakeRedisConnector : IRedisConnector
{
    private readonly FakeRedisStore _store = new();

    public FakeRedisConnector()
    {
        Database = FakeProxy<IDatabase>.Create(_store);
        Subscriber = FakeProxy<ISubscriber>.Create(_store);
    }

    public event EventHandler? OnConnectionFailed
    {
        add { /* Never raised: the fake connection does not fail. */ }
        remove { /* Never raised: the fake connection does not fail. */ }
    }

    public event EventHandler? OnConnectionRestored
    {
        add { /* Never raised: the fake connection does not fail. */ }
        remove { /* Never raised: the fake connection does not fail. */ }
    }

    public event EventHandler? OnReconnected
    {
        add { /* Never raised: the fake connection does not fail. */ }
        remove { /* Never raised: the fake connection does not fail. */ }
    }

    public bool IsConnected => true;

    public Version Version { get; } = new(7, 4);

    public IDatabase Database { get; }

    public ISubscriber Subscriber { get; }

    /// <summary>GETs sent so far.</summary>
    public long Gets => Volatile.Read(ref _store.GetCount);

    /// <summary>The key whose commands <see cref="WatchedCommands"/> counts, whatever they are; null counts nothing.</summary>
    public RedisKey? Watched
    {
        get => _store.Watched;
        set => _store.Watched = value;
    }

    /// <summary>Every command so far that names <see cref="Watched"/>, so a benchmark can check that its measured calls sent none for that key.</summary>
    public long WatchedCommands => Volatile.Read(ref _store.WatchedCount);

    /// <summary>The key of the last write, so a benchmark can check that its measured calls sent none.</summary>
    public RedisKey? LastSet => _store.LastSet;

    /// <summary>Stores a hash for HGETALL to answer.</summary>
    public void SeedHash(RedisKey key, HashEntry[] entries) => _store.Hashes[key] = entries;

    /// <summary>Removes the key most recently SET, in constant time.</summary>
    public void ForgetLastWrite()
    {
        var key = _store.LastSet;
        if (key is { } k)
        {
            _store.Values.TryRemove(k, out _);
        }
    }

    /// <summary>Wraps the value most recently SET in a windowed frame and gives its key a TTL, for the anchored read.</summary>
    public void FrameLastWrite(DateTimeOffset expiration, TimeSpan window, TimeSpan timeToLive)
    {
        var key = _store.LastSet!.Value;
        var inner = (byte[])_store.Values[key]!;
        _store.Values[key] = EntryFrame.Write(inner, expiration, window, validators: null);
        _store.TimeToLives[key] = timeToLive;
    }

    public void ForceReconnect()
    {
    }

    public EndPoint[] GetEndPoints(bool configuredOnly = false) => [new DnsEndPoint("fake", 6379)];

    public void Dispose() => _store.Dispose();
}

internal sealed class FakeRedisStore : IDisposable
{
    public readonly ConcurrentDictionary<RedisKey, RedisValue> Values = new();
    public readonly ConcurrentDictionary<RedisKey, HashEntry[]> Hashes = new();
    public readonly ConcurrentDictionary<RedisKey, TimeSpan> TimeToLives = new();
    public long GetCount;
    public long WatchedCount;
    public RedisKey? Watched;
    public RedisKey? LastSet;
    private readonly BlockingCollection<(TaskCompletionSource<RedisValue> Reply, RedisValue Value)> _replies = [];

    public FakeRedisStore()
    {
        var reader = new Thread(Read) { IsBackground = true, Name = "fake-redis-reader" };
        reader.Start();
    }

    public Task<RedisValue> Get(RedisKey key)
    {
        Interlocked.Increment(ref GetCount);
        var reply = new TaskCompletionSource<RedisValue>(TaskCreationOptions.RunContinuationsAsynchronously);
        _replies.Add((reply, Values.TryGetValue(key, out var v) ? v : RedisValue.Null));
        return reply.Task;
    }

    /// <summary>Counts a command whose arguments name the watched key.</summary>
    public void Count(object?[]? args)
    {
        if (Watched is not { } watched || args is null)
        {
            return;
        }

        foreach (var arg in args)
        {
            if ((arg is RedisKey key && key == watched) || (arg is RedisKey[] keys && Array.IndexOf(keys, watched) >= 0))
            {
                Interlocked.Increment(ref WatchedCount);
                return;
            }
        }
    }

    public void Dispose() => _replies.CompleteAdding();

    private void Read()
    {
        foreach (var (reply, value) in _replies.GetConsumingEnumerable())
        {
            reply.TrySetResult(value);
        }
    }
}

/// <summary>Answers every member with its default, except the string GET and SET the store serves.</summary>
internal class FakeProxy<T> : DispatchProxy
    where T : class
{
#pragma warning disable S2743 // the cache is per proxied interface on purpose
    private static readonly ConcurrentDictionary<Type, object?> Defaults = new();
#pragma warning restore S2743
    private FakeRedisStore _store = default!;

    public static T Create(FakeRedisStore store)
    {
        var proxy = DispatchProxy.Create<T, FakeProxy<T>>();
        ((FakeProxy<T>)(object)proxy)._store = store;
        return proxy;
    }

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        var method = targetMethod!;
        _store.Count(args);
        if (method.Name == "StringGetAsync" && args is [RedisKey key, ..])
        {
            return _store.Get(key);
        }

        if (method.Name == "KeyTimeToLiveAsync" && args is [RedisKey ttlKey, ..])
        {
            return Task.FromResult(_store.TimeToLives.TryGetValue(ttlKey, out var ttl) ? (TimeSpan?)ttl : null);
        }

        if (method.Name == "CreateTransaction")
        {
            return FakeProxy<ITransaction>.Create(_store);
        }

        if (method.Name == "ExecuteAsync" && typeof(T) == typeof(ITransaction))
        {
            return Task.FromResult(true);
        }

        if (method.Name == "HashGetAllAsync" && args is [RedisKey hashKey, ..])
        {
            return Task.FromResult(_store.Hashes.TryGetValue(hashKey, out var entries) ? entries : []);
        }

        if (method.Name == "StringSetAsync" && args is [RedisKey setKey, RedisValue value, ..])
        {
            // The caller returns a pooled buffer to its pool once the call completes, so the store keeps its own bytes.
            _store.Values[setKey] = value.IsNull ? value : (byte[])value!;
            _store.LastSet = setKey;
            return Task.FromResult(true);
        }

        return Defaults.GetOrAdd(method.ReturnType, DefaultOf);
    }

    private static object? DefaultOf(Type type)
    {
        if (type == typeof(void))
        {
            return null;
        }

        if (type == typeof(Task))
        {
            return Task.CompletedTask;
        }

        if (type.IsGenericType && type.GetGenericTypeDefinition() == typeof(Task<>))
        {
            var arg = type.GetGenericArguments()[0];
            var value = arg.IsValueType ? Activator.CreateInstance(arg) : null;
            return typeof(Task).GetMethod(nameof(Task.FromResult))!.MakeGenericMethod(arg).Invoke(null, [value]);
        }

        return type.IsValueType ? Activator.CreateInstance(type) : null;
    }
}
