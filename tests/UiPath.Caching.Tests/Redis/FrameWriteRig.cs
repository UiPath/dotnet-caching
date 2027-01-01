using System.Net;
using System.Reflection;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Locking;
using UiPath.Caching.Policies;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Redis;

/// <summary>Nodes over a real Redis for the write side of the entry frame: a write gate a test closes, a write pipeline whose attempts a test can hold or repeat, a serializer hook, a counting clock whose UTC reading and timestamp move apart, and the command log of the read tests.</summary>
internal sealed class FrameWriteRig : IAsyncDisposable
{
    public static readonly TimeSpan Window = TimeSpan.FromSeconds(60);

    private readonly RedisContainerFixture _fixture;
    private readonly string _run = Guid.NewGuid().ToString("N")[..10];
    private readonly List<(ServiceProvider Provider, ConnectionMultiplexer Mux)> _nodes = [];
    private readonly List<IDisposable> _layers = [];
    private ConnectionMultiplexer? _admin;

    public FrameWriteRig(RedisContainerFixture fixture)
    {
        _fixture = fixture;
        Manual = new ManualTimeProvider(fixture.TimeOrigin);
        Clock = new CountingClock(Manual);
    }

    public ManualTimeProvider Manual { get; }

    public CountingClock Clock { get; }

    public Gate WriteGate { get; } = new();

    public HookedPipelines Pipelines { get; } = new();

    public EntryFrameReadIntegrationTests.CommandLog Log { get; } = new();

    /// <summary>Runs as each command is asked of the client, before it is sent, with the name the command log gives it.</summary>
    public Action<string>? OnCommand { get; set; }

    /// <summary>Runs as each command is asked of the client, with its name and its arguments, so a test can read what it sends.</summary>
    public Action<string, object?[]?>? OnSend { get; set; }

    /// <summary>Replaces the TTL returned by the connector while all other commands still go to Redis.</summary>
    public Func<TimeSpan?>? ReadTtl { get; set; }

    /// <summary>Runs inside the serializer, after the write took its deadline and before its send.</summary>
    public Action? OnSerialize { get; set; }

    /// <summary>Wraps the next transaction reply before the cache can observe it.</summary>
    public Func<Task<bool>, Task<bool>>? HoldExecReply { get; set; }

    public IDatabase Db => _admin!.GetDatabase();

    public static CachePolicy Windowed(TimeSpan? window = null, TimeSpan? distributed = null) =>
        new() { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeDistributedMaxStaleAge = window ?? Window, DistributedExpiration = distributed };

    /// <summary>Records the requested write TTL before extending the real key's life for wire assertions.</summary>
    public void KeepWrittenKeysAlive(Action<TimeSpan>? captureTtl = null)
    {
        var hold = TimeSpan.FromHours(1);
        OnSend = (command, args) =>
        {
            if (command == "SET" && args is not null)
            {
                var ttlIndex = Array.FindIndex(args, static argument => argument is TimeSpan);
                if (ttlIndex >= 0 && args[ttlIndex] is TimeSpan ttl)
                {
                    captureTtl?.Invoke(ttl);
                    args[ttlIndex] = hold;
                }
            }
            else if (command == "EVAL" && args is [string script, _, RedisValue[] scriptArgs, ..]
                && script.Contains("'PX', ARGV[", StringComparison.Ordinal)
                && scriptArgs is [.., var milliseconds] && (long)milliseconds > 0)
            {
                captureTtl?.Invoke(TimeSpan.FromMilliseconds((long)milliseconds));
                scriptArgs[^1] = (long)hold.TotalMilliseconds;
            }
        };
    }

    public async Task<Node> NodeAsync(Action<RedisCacheOptions>? configure = null, ISerializerProxy<byte[]>? serializer = null, bool metadata = true, Func<string, string>? user = null, CachePolicy? defaultPolicy = null, Microsoft.Extensions.Logging.ILoggerProvider? logs = null, Action<IServiceCollection>? services = null, Action<InMemoryRedisCacheOptions>? layered = null, TimeProvider? clock = null)
    {
        Assert.SkipUnless(_fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        _admin ??= await ConnectionMultiplexer.ConnectAsync(_fixture.ConnectionString + ",allowAdmin=true");

        // The pipelines of a node have no timeout. The client's own, five seconds of real time by default, would turn a slow reply into a miss.
        var connectionString = _fixture.ConnectionString + ",asyncTimeout=30000";
        if (user is not null)
        {
            Assert.SkipUnless(_fixture.SupportsAcl, "Needs ACL SETUSER, which this server does not allow.");
            var name = $"it-fw-{Guid.NewGuid():N}";
            await RedisTestKeys.OnPrimariesAsync(_admin, "ACL", "SETUSER", name, "on", ">pw", "~*", "&*", "+@all", user(name));
            connectionString += $",user={name},password=pw";
        }

        var mux = await ConnectionMultiplexer.ConnectAsync(connectionString);
        var connector = new Connector(mux, Log, this);
        var collection = new ServiceCollection()
            .AddSingleton<TimeProvider>(clock ?? Clock)
            .AddSingleton<IRedisConnector>(connector)
            .AddSingleton<IFormatWriteGate>(WriteGate)
            .AddSingleton<IResiliencePipelineProvider>(Pipelines)
            .AddSingleton<ISerializerProxy<byte[]>>(serializer is null ? new HookedJsonSerializer(this) : new HookedSerializer(serializer, this));
        if (logs is not null)
        {
            collection.AddLogging().AddSingleton(logs);
        }

        services?.Invoke(collection);
        var provider = collection
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = connectionString);
                    b.AddRedis(o =>
                    {
                        o.ReadScriptsEnabled = false;
                        o.EntryMetadataEnabled = metadata;
                        o.FormatNegotiation.Mode = FormatNegotiationMode.Force;
                        o.CacheNullValues = true;
                        configure?.Invoke(o);
                    });
                    b.AddInMemoryRedis(o =>
                    {
                        o.LocalMaxExpiration = TimeSpan.FromHours(2);
                        layered?.Invoke(o);
                    });
                },
                o =>
                {
                    o.KeyNamespace = "fw" + _run;
                    o.DefaultCachePolicy = defaultPolicy;
                })
            .BuildServiceProvider();
        _nodes.Add((provider, mux));
        return new Node(provider, connector, this);
    }

    /// <summary>The raw key a cache key landed on.</summary>
    public RedisKey Raw(string id) => RedisTestKeys.Keys(_admin!, $"*{id}").Single();

    public async Task<(byte[]? Bytes, TimeSpan? Ttl)> ReadRawAsync(string id)
    {
        var keys = RedisTestKeys.Keys(_admin!, $"*{id}").ToArray();
        if (keys.Length == 0)
        {
            return (null, null);
        }

        return ((byte[]?)await Db.StringGetAsync(keys[0]), await Db.KeyTimeToLiveAsync(keys[0]));
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var layer in _layers)
        {
            layer.Dispose();
        }

        foreach (var (provider, mux) in _nodes)
        {
            await provider.DisposeAsync();
            await mux.DisposeAsync();
        }

        if (_admin is not null)
        {
            await _admin.DisposeAsync();
        }
    }

    public sealed class Node(ServiceProvider provider, Connector connector, FrameWriteRig rig)
    {
        public ICacheFactory Factory => provider.GetRequiredService<ICacheFactory>();

        public RedisCache Redis => (RedisCache)Factory.CreateCache(KnownCacheProviderNames.Redis);

        public ICache Cache => Redis;

        public ICache Layered => Factory.CreateCache(KnownCacheProviderNames.InMemoryRedis);

        public Connector Connector => connector;

        public FrameWriteRig Rig => rig;

        /// <summary>A layered cache over <paramref name="inner"/> on the rig's clock, with no broadcast.</summary>
        public MultilayerCache LayeredOver(ICache inner, string name, ICacheKeyStrategy? keyStrategy = null, ICachingTelemetryProvider? telemetry = null)
        {
            var options = new InMemoryRedisCacheOptions { LocalMaxExpiration = TimeSpan.FromHours(2), CacheNullValues = true, CacheKeyStrategy = keyStrategy };
            var cache = new MultilayerCache(
                name + rig._run,
                inner,
                provider.GetRequiredService<IMemoryCacheFactory>(),
                NullChangeTokenFactory.Instance,
                NullTopicFactory.Instance,
                NullCacheEventFactory.Instance,
                telemetry ?? NullTelemetryProvider.Instance,
                options,
                options,
                provider.GetRequiredService<IOptions<CacheOptions>>().Value,
                NullDistributedLock.Instance,
                provider.GetRequiredService<ICachePolicyFactory>(),
                provider.GetRequiredService<TimeProvider>(),
                NullLogger.Instance);
            rig._layers.Add(cache);
            return cache;
        }

        /// <summary>The layered cache a test calls, over the shape of tiers it names, and the probes that count what reaches each tier below it.</summary>
        public Stack StackOf(TierShape shape, ICacheKeyStrategy? keyStrategy = null, bool seam = true)
        {
            var bottom = new Probe();
            var middle = new Probe();
            switch (shape)
            {
                case TierShape.AppCache:
                    var app = Proxy<ICache>(Redis, bottom);
                    return new Stack(LayeredOver(app, "app", keyStrategy), bottom, middle);
                case TierShape.TwoLevels:
                    var inner = LayeredOver(Proxy<IWriteTier>(Redis, bottom), "inner");
                    return new Stack(LayeredOver(Proxy<ILayeredTier>(inner, middle), "outer", keyStrategy), bottom, middle);
                default:
                    return seam
                        ? new Stack(LayeredOver(Proxy<IWriteTier>(Redis, bottom), "one", keyStrategy), bottom, middle)
                        : new Stack(LayeredOver(Proxy<IBareTier>(Redis, bottom), "one", keyStrategy), bottom, middle);
            }
        }

        /// <summary>A proxy of <typeparamref name="T"/> over a target that offers every member of it through the interfaces it implements itself.</summary>
        private static T Proxy<T>(object target, Probe probe)
            where T : class =>
            Forwarding<T>.Wrap(System.Runtime.CompilerServices.Unsafe.As<T>(target), probe.Before);
    }

    public sealed class Gate : IFormatWriteGate
    {
        public Func<string?>? Holding { get; set; }

        public string? Hold() => Holding?.Invoke();

        public void Close() => Holding = static () => "test";

        public void Open() => Holding = null;
    }

    /// <summary>A clock over the manual one that counts its readings and can run a hook after a UTC reading or between a timestamp and the next UTC reading.</summary>
    public sealed class CountingClock(ManualTimeProvider inner) : TimeProvider
    {
        private int _timestamps;
        private int _utcReadings;

        public int Timestamps => Volatile.Read(ref _timestamps);

        public int UtcReadings => Volatile.Read(ref _utcReadings);

        /// <summary>Runs once after the next UTC reading, which it is handed.</summary>
        public Action<DateTimeOffset>? AfterUtc { get; set; }

        /// <summary>Runs once between the next timestamp and the UTC reading after it.</summary>
        public Action? AfterTimestamp { get; set; }

        public List<char> Readings { get; } = [];

        public override long TimestampFrequency => inner.TimestampFrequency;

        public override DateTimeOffset GetUtcNow()
        {
            var now = inner.GetUtcNow();
            Interlocked.Increment(ref _utcReadings);
            lock (Readings)
            {
                Readings.Add('U');
            }

            if (AfterUtc is { } hook)
            {
                AfterUtc = null;
                hook(now);
            }

            return now;
        }

        public override long GetTimestamp()
        {
            var stamp = inner.GetTimestamp();
            Interlocked.Increment(ref _timestamps);
            lock (Readings)
            {
                Readings.Add('T');
            }

            if (AfterTimestamp is { } hook)
            {
                AfterTimestamp = null;
                hook();
            }

            return stamp;
        }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) => inner.CreateTimer(callback, state, dueTime, period);

        public void Reset()
        {
            Volatile.Write(ref _timestamps, 0);
            Volatile.Write(ref _utcReadings, 0);
            lock (Readings)
            {
                Readings.Clear();
            }
        }
    }

    /// <summary>The write pipeline: a hook before each attempt, an optional first attempt that fails before its command, and a hook after the reply.</summary>
    public sealed class HookedPipelines : IResiliencePipelineProvider
    {
        private int _attempts;

        /// <summary>Runs once before the next write attempt.</summary>
        public Func<Task>? BeforeWrite { get; set; }

        /// <summary>Runs once instead of the next write attempt, which then fails before its command, and the pipeline tries again.</summary>
        public Func<Task>? FailFirst { get; set; }

        /// <summary>Runs once after the next write reply, before the caller sees it.</summary>
        public Func<Task>? AfterWrite { get; set; }

        public int Attempts => Volatile.Read(ref _attempts);

        /// <summary>Asked before each read; true gives that read up, so it answers its default and sends nothing, as a pipeline whose circuit is open does.</summary>
        public Func<bool>? GiveUpRead { get; set; }

        /// <summary>Asked before each write; true gives that write up, so it answers its default and sends nothing, as a pipeline whose circuit is open does.</summary>
        public Func<bool>? GiveUpWrite { get; set; }

        public IResiliencePipeline Get(string? name) => name switch
        {
            ResiliencePipelineNames.Write => new Write(this),
            ResiliencePipelineNames.Read => new Read(this),
            _ => EmptyResiliencePipeline.Instance,
        };

        private sealed class Read(HookedPipelines owner) : IResiliencePipeline
        {
            public ValueTask<TResult> ExecuteAsync<TResult>(Func<CancellationToken, ValueTask<TResult>> callback, TResult defaultValue, CancellationToken cancellationToken = default) =>
                owner.GiveUpRead?.Invoke() == true ? new ValueTask<TResult>(defaultValue) : callback(cancellationToken);

            public ValueTask<TResult> ExecuteAsync<TResult, TState>(Func<TState, CancellationToken, ValueTask<TResult>> callback, TState state, TResult defaultValue, CancellationToken cancellationToken = default) =>
                owner.GiveUpRead?.Invoke() == true ? new ValueTask<TResult>(defaultValue) : callback(state, cancellationToken);
        }

        private sealed class Write(HookedPipelines owner) : IResiliencePipeline
        {
            public ValueTask<TResult> ExecuteAsync<TResult>(Func<CancellationToken, ValueTask<TResult>> callback, TResult defaultValue, CancellationToken cancellationToken = default) =>
                ExecuteAsync(static (c, t) => c(t), callback, defaultValue, cancellationToken);

            public async ValueTask<TResult> ExecuteAsync<TResult, TState>(Func<TState, CancellationToken, ValueTask<TResult>> callback, TState state, TResult defaultValue, CancellationToken cancellationToken = default)
            {
                if (owner.GiveUpWrite?.Invoke() == true)
                {
                    return defaultValue;
                }

                if (owner.FailFirst is { } fail)
                {
                    owner.FailFirst = null;
                    Interlocked.Increment(ref owner._attempts);
                    await fail();
                }

                if (owner.BeforeWrite is { } before)
                {
                    owner.BeforeWrite = null;
                    await before();
                }

                Interlocked.Increment(ref owner._attempts);
                var result = await callback(state, cancellationToken);
                if (owner.AfterWrite is { } after)
                {
                    owner.AfterWrite = null;
                    await after();
                }

                return result;
            }
        }
    }

    /// <summary>A connector over the test's connection that records commands and can keep its connect pending.</summary>
    public sealed class Connector(IConnectionMultiplexer mux, EntryFrameReadIntegrationTests.CommandLog log, FrameWriteRig rig) : IRedisConnector
    {
        private readonly IDatabase _database = HookedRecorder.Wrap<IDatabase>(mux.GetDatabase(), log, rig);

        public event EventHandler? OnConnectionFailed
        {
            add { /* Expected: this connector never raises the event. */ }
            remove { /* Expected: nothing is attached. */ }
        }

        public event EventHandler? OnConnectionRestored
        {
            add { /* Expected: this connector never raises the event. */ }
            remove { /* Expected: nothing is attached. */ }
        }

        public event EventHandler? OnReconnected
        {
            add { /* Expected: this connector never raises the event. */ }
            remove { /* Expected: nothing is attached. */ }
        }

        /// <summary>Set to keep the next connect pending until it completes.</summary>
        public TaskCompletionSource? PendingConnect { get; set; }

        public bool IsConnected => mux.IsConnected;

        public Version Version => mux.GetServer(mux.GetEndPoints()[0]).Version;

        public IDatabase Database => _database;

        public ISubscriber Subscriber => mux.GetSubscriber();

        public ValueTask ConnectAsync(CancellationToken cancellationToken = default)
        {
            if (PendingConnect is { } pending)
            {
                PendingConnect = null;
                return new ValueTask(pending.Task);
            }

            return ValueTask.CompletedTask;
        }

        public void ForceReconnect()
        {
        }

        public EndPoint[] GetEndPoints(bool configuredOnly = false) => mux.GetEndPoints(configuredOnly);

        public void Dispose()
        {
        }
    }

    /// <summary>The command log of the read tests, with the rig's hook before each command.</summary>
    public class HookedRecorder : DispatchProxy
    {
        private object _target = null!;
        private EntryFrameReadIntegrationTests.CommandLog _log = null!;
        private FrameWriteRig _rig = null!;

        public static T Wrap<T>(T target, EntryFrameReadIntegrationTests.CommandLog log, FrameWriteRig rig)
            where T : class
        {
            var proxy = Create<T, HookedRecorder>();
            var recorder = (HookedRecorder)(object)proxy;
            recorder._target = target;
            recorder._log = log;
            recorder._rig = rig;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            var method = targetMethod!;
            var command = Name(method, args);
            if (command is not null)
            {
                _log.Add(command, args?.OfType<CommandFlags>().LastOrDefault() ?? CommandFlags.None);
                _rig.OnCommand?.Invoke(command);
                _rig.OnSend?.Invoke(command, args);
            }

            if (method.Name == nameof(IDatabase.KeyTimeToLiveAsync) && _rig.ReadTtl is { } readTtl)
            {
                return Task.FromResult(readTtl());
            }

            object? result;
            try
            {
                result = method.Invoke(_target, args);
            }
            catch (TargetInvocationException ex) when (ex.InnerException is not null)
            {
                ExceptionDispatchInfo.Throw(ex.InnerException);
                throw;
            }

            if (command == "EXEC" && _rig.HoldExecReply is { } hold)
            {
                _rig.HoldExecReply = null;
                return hold((Task<bool>)result!);
            }

            return result switch
            {
                ITransaction transaction => Wrap(transaction, _log, _rig),
                IBatch batch => Wrap(batch, _log, _rig),
                _ => result,
            };
        }

        private static string? Name(MethodInfo method, object?[]? args) =>
            method.Name switch
            {
                _ when method.IsSpecialName => null,
                "StringGetAsync" => args is [RedisKey[], ..] ? "MGET" : "GET",
                "KeyTimeToLiveAsync" => "PTTL",
                "CreateTransaction" => "MULTI",
                "CreateBatch" => "BATCH",
                "ExecuteAsync" when method.DeclaringType == typeof(ITransaction) => "EXEC",
                "ExecuteAsync" when args is ["PTTL", ..] => "PTTL",
                "ScriptEvaluateReadOnlyAsync" => "EVAL_RO",
                "ScriptEvaluateAsync" => "EVAL",
                "StringSetAsync" => "SET",
                "KeyExistsAsync" => "EXISTS",
                _ => method.Name,
            };
    }

    private sealed class HookedSerializer(ISerializerProxy<byte[]> inner, FrameWriteRig rig) : ISerializerProxy<byte[]>
    {
        public byte[]? Serialize(object? value)
        {
            rig.OnSerialize?.Invoke();
            return inner.Serialize(value);
        }

        public T? Deserialize<T>(byte[]? value) => inner.Deserialize<T>(value);

        public bool TryDeserialize<T>(string? value, out T? result) => inner.TryDeserialize(value, out result);

        public bool TryDeserialize<T>(object? value, out T? result) => inner.TryDeserialize(value, out result);
    }

    /// <summary>The hook over the default JSON proxy, marked header-free as the default is, so reads classify bytes as they do without the hook.</summary>
    private sealed class HookedJsonSerializer(FrameWriteRig rig) : ISerializerProxy<byte[]>, IHeaderFreeSerializerProxy
    {
        private readonly SystemJsonByteSerializerProxy _inner = new();

        public byte[]? Serialize(object? value)
        {
            rig.OnSerialize?.Invoke();
            return _inner.Serialize(value);
        }

        public T? Deserialize<T>(byte[]? value) => _inner.Deserialize<T>(value);

        public bool TryDeserialize<T>(string? value, out T? result) => _inner.TryDeserialize(value, out result);

        public bool TryDeserialize<T>(object? value, out T? result) => _inner.TryDeserialize(value, out result);
    }
}
