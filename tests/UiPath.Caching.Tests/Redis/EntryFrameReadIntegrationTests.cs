using System.Net;
using System.Reflection;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Policies;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Tests.Redis;

// Frames are written raw, with StringSet and a TTL. Redis counts a TTL on real time while the reader judges on its
// ManualTimeProvider, so every deadline is compared within Slack, and every hold of a reply is a step of that clock.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed partial class EntryFrameReadIntegrationTests(RedisContainerFixture fixture) : IAsyncDisposable
{
    private static readonly TimeSpan Window = TimeSpan.FromSeconds(60);
    private static readonly TimeSpan Long = TimeSpan.FromMinutes(10);
    private static readonly TimeSpan Slack = TimeSpan.FromSeconds(2);
    private static readonly TimeSpan Hold = TimeSpan.FromSeconds(5);

    private readonly ManualTimeProvider _time = new(fixture.TimeOrigin);
    private readonly string _run = Guid.NewGuid().ToString("N")[..10];
    private readonly List<Node> _nodes = [];
    private ConnectionMultiplexer? _admin;

    public enum Scripts
    {
        Off,
        On,
        Refused,
    }

    public enum Read
    {
        Get,
        BatchGet,
        Probe,
        Entry,
        BatchEntry,
        Snapshot,
        Result,
        Layered,
        LayeredBatch,
        Fill,
        Change,
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private IDatabase Db => _admin!.GetDatabase();

    public async ValueTask DisposeAsync()
    {
        foreach (var node in _nodes)
        {
            await node.DisposeAsync();
        }

        if (_admin is not null)
        {
            await _admin.DisposeAsync();
        }
    }

    private static TheoryData<Read, Scripts> Cross(Read[] reads, Scripts[] scripts)
    {
        var data = new TheoryData<Read, Scripts>();
        foreach (var read in reads)
        {
            foreach (var mode in scripts)
            {
                data.Add(read, mode);
            }
        }

        return data;
    }

    private static bool IsScript(string command) => command is "EVAL_RO" or "EVALSHA_RO";

    private static async Task<Answer> ProbeAsync(ICache cache, CacheKey key)
    {
        var ran = false;
        var value = await cache.GetOrAddAsync<string>(
            key,
            _ =>
            {
                ran = true;
                return Task.FromResult<string?>("generated");
            },
            Long,
            Ct);
        return new Answer(!ran, ran ? null : value, null, ran);
    }

    /// <summary>A frame whose frame expiration is <paramref name="life"/> from the reader's now, on a key whose TTL is <paramref name="keyTtl"/>, the life plus the window by default.</summary>
    private static void OnceAfterReply(Node node, Action act)
    {
        node.Redis.AfterAnchoredRead = () =>
        {
            node.Redis.AfterAnchoredRead = null;
            act();
            return Task.CompletedTask;
        };
    }

    private static async Task<Answer> ReadAsync(Node node, Read read, CacheKey key, string equalTo = "A")
    {
        var cache = node.Cache;
        switch (read)
        {
            case Read.Get:
                var value = await cache.GetAsync<string>(key, null, Ct);
                return new Answer(value is not null, value, null, false);
            case Read.BatchGet:
                var values = await cache.GetAsync<string>([key], null, Ct);
                return new Answer(values[0].Value is not null, values[0].Value, null, false);
            case Read.Probe:
                return await ProbeAsync(cache, key);
            case Read.Entry:
                return Answer.Of(await cache.GetCacheEntryAsync<string>(key, null, Ct));
            case Read.BatchEntry:
                return Answer.Of((await cache.GetCacheEntriesAsync<string>([key], null, Ct))[0].Value);
            case Read.Snapshot:
                var snapshot = await ((IMigrationCache)node.Redis).ReadSnapshotAsync<string>(key, null, Ct);
                return snapshot.Outcome == SnapshotOutcome.Found ? Answer.Of(snapshot.Entry!) : new Answer(false, null, null, false, snapshot.Outcome);
            case Read.Result:
                var result = await cache.GetOrAddResultAsync<string>(key, _ => Task.FromResult<string?>("generated"), Long, null, Ct);
                return new Answer(!result.WasGenerated, result.WasGenerated ? null : result.Value, result.Expiration, result.WasGenerated);
            case Read.Layered:
                var layered = await node.Layered.GetAsync<string>(key, null, Ct);
                return new Answer(layered is not null, layered, null, false);
            case Read.LayeredBatch:
                var batch = await node.Layered.GetAsync<string>([key], null, Ct);
                return new Answer(batch[0].Value is not null, batch[0].Value, null, false);
            case Read.Fill:
                var fill = await cache.TryFillAsync(key, "filler", Long, null, Ct);
                return new Answer(fill.Outcome == FillOutcome.Existed, fill.Existing, fill.Expiration, fill.Outcome == FillOutcome.Added, Fill: fill.Outcome);
            default:
                var change = await cache.SetIfChangedAsync(key, equalTo, StringComparer.Ordinal, Long, null, Ct);
                return new Answer(change.Outcome == ChangeOutcome.Unchanged, change.Current, change.Expiration, change.Outcome != ChangeOutcome.Unchanged, Change: change.Outcome);
        }
    }

    private async Task StoreFrameAsync(Node node, RedisKey raw, string? value, TimeSpan life, TimeSpan? keyTtl = null, EntryValidators? validators = null, TimeSpan? window = null)
    {
        var inner = value is null ? [] : node.Encode(value, null);
        var bytes = EntryFrame.Write(inner, life == TimeSpan.MaxValue ? DateTimeOffset.MaxValue : _time.GetUtcNow() + life, window ?? Window, validators);
        await StoreAsync(raw, bytes, keyTtl ?? life + (window ?? Window));
    }

    private async Task StoreAsync(RedisKey raw, byte[] bytes, TimeSpan? keyTtl)
    {
        (await Db.StringSetAsync(raw, bytes)).Should().BeTrue();
        if (keyTtl is { } ttl)
        {
            (await Db.KeyExpireAsync(raw, ttl)).Should().BeTrue();
        }
    }

    private Task StorePlainAsync(Node node, RedisKey raw, string value, TimeSpan? keyTtl) => StoreAsync(raw, node.Encode(value, null), keyTtl);

    private async Task<(CacheKey Key, RedisKey Raw)> KeyAsync(Node node, string? tag = null)
    {
        var id = Guid.NewGuid().ToString("N");
        CacheKey key = $"{{{tag ?? id}}}{id}";
        (await node.Cache.SetAsync(key, "seed", Long, Ct)).Should().BeTrue();
        return (key, RedisTestKeys.Keys(_admin!, $"*{id}").Single());
    }

    private async Task<Node> NodeAsync(Scripts scripts = Scripts.Off, Action<RedisCacheOptions>? configure = null, Action<IServiceCollection>? services = null, Func<string, string>? user = null)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        if (scripts == Scripts.On)
        {
            Assert.SkipUnless(fixture.SupportsEvalRo && fixture.ServerVersion.Major >= 7, "The read script needs EVAL_RO and PEXPIRETIME.");
        }

        _admin ??= await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString + ",allowAdmin=true");
        var connectionString = fixture.ConnectionString;
        string? aclUser = null;
        var rules = scripts == Scripts.Refused ? "-@scripting" : null;
        if (user is not null || rules is not null)
        {
            Assert.SkipUnless(fixture.SupportsAcl, "Needs ACL SETUSER, which this server does not allow.");
            aclUser = $"it-frame-{Guid.NewGuid():N}";
            var extra = user?.Invoke(aclUser) ?? rules!;
            await RedisTestKeys.OnPrimariesAsync(_admin, "ACL", "SETUSER", aclUser, "on", ">pw", "~*", "&*", "+@all", extra);
            connectionString += $",user={aclUser},password=pw";
        }

        var mux = await ConnectionMultiplexer.ConnectAsync(connectionString);
        var log = new CommandLog();
        var collection = new ServiceCollection().AddSingleton<TimeProvider>(_time).AddSingleton<IRedisConnector>(new TestConnector(mux, log));
        services?.Invoke(collection);
        var provider = collection
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = connectionString);
                    b.AddRedis(o =>
                    {
                        o.ReadScriptsEnabled = scripts != Scripts.Off;
                        configure?.Invoke(o);
                    });
                    b.AddInMemoryRedis(o => o.LocalMaxExpiration = TimeSpan.FromHours(2));
                },
                o => o.KeyNamespace = "fr" + _run)
            .BuildServiceProvider();
        var node = new Node(provider, mux, log, aclUser, _admin);
        _nodes.Add(node);
        return node;
    }

    /// <summary>Whether the layered cache answers from a local copy: Redis is rewritten raw, which no local copy hears.</summary>
    private async Task<bool> HoldsLocalCopyAsync(Node node, CacheKey key, RedisKey raw)
    {
        await StorePlainAsync(node, raw, "redis-now", Long);
        var local = await node.Layered.GetAsync<string>(key, null, Ct) != "redis-now";
        // The probe's own value is not left in the local tier.
        await node.Layered.RemoveAsync<string>(key, Ct);
        return local;
    }

    private readonly record struct Answer(bool Found, string? Value, DateTimeOffset? Expiration, bool Generated, SnapshotOutcome Snapshot = SnapshotOutcome.Found, FillOutcome Fill = FillOutcome.Failed, ChangeOutcome Change = ChangeOutcome.Failed)
    {
        public static Answer Of(ICacheEntry<string?> entry) =>
            new(entry.Found, entry.Value, entry.Found ? entry.Expiration : null, false);
    }

    /// <summary>The commands the cache asked its client for, in the order it asked, with their flags; a transaction is MULTI, its queued commands, then EXEC.</summary>
    public sealed class CommandLog
    {
        private readonly List<(string Command, CommandFlags Flags)> _entries = [];

        /// <summary>Runs on the calling thread for each command, before it is sent; a test writes the key there.</summary>
        public Action<string>? OnCommand { get; set; }

        /// <summary>The answer to a TTL read in place of the server's, which counts down on real time.</summary>
        public Func<TimeSpan?>? ReadTtl { get; set; }

        public void Add(string command, CommandFlags flags)
        {
            lock (_entries)
            {
                _entries.Add((command, flags));
            }

            OnCommand?.Invoke(command);
        }

        public List<(string Command, CommandFlags Flags)> Take()
        {
            lock (_entries)
            {
                var taken = _entries.ToList();
                _entries.Clear();
                return taken;
            }
        }
    }

    /// <summary>Records each command a database or a transaction is asked for, then forwards it.</summary>
    public class Recorder : DispatchProxy
    {
        private object _target = null!;
        private CommandLog _log = null!;

        public static T Wrap<T>(T target, CommandLog log)
            where T : class
        {
            var proxy = Create<T, Recorder>();
            var recorder = (Recorder)(object)proxy;
            recorder._target = target;
            recorder._log = log;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            var method = targetMethod!;
            if (Name(method, args) is { } command)
            {
                _log.Add(command, args?.OfType<CommandFlags>().LastOrDefault() ?? CommandFlags.None);
            }

            if (method.Name == nameof(IDatabaseAsync.KeyTimeToLiveAsync) && _log.ReadTtl is { } readTtl)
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

            return result is ITransaction transaction ? Wrap(transaction, _log) : result;
        }

        private static string? Name(MethodInfo method, object?[]? args) =>
            method.Name switch
            {
                _ when method.IsSpecialName => null,
                "StringGetAsync" => args is [RedisKey[], ..] ? "MGET" : "GET",
                "KeyTimeToLiveAsync" => "PTTL",
                "CreateTransaction" => "MULTI",
                "ExecuteAsync" when method.DeclaringType == typeof(ITransaction) => "EXEC",
                "ExecuteAsync" when args is ["PTTL", ..] => "PTTL",
                "ScriptEvaluateReadOnlyAsync" => "EVAL_RO",
                "ScriptEvaluateAsync" => "EVAL",
                "StringSetAsync" => "SET",
                "KeyExistsAsync" => "EXISTS",
                _ => method.Name,
            };
    }

    /// <summary>A connector over the test's own connection, so its commands can be profiled.</summary>
    internal sealed class TestConnector(IConnectionMultiplexer mux, CommandLog log) : IRedisConnector
    {
        private readonly IDatabase _database = Recorder.Wrap<IDatabase>(mux.GetDatabase(), log);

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

        public bool IsConnected => mux.IsConnected;

        public Version Version => mux.GetServer(mux.GetEndPoints()[0]).Version;

        public IDatabase Database => _database;

        public ISubscriber Subscriber => mux.GetSubscriber();

        public void ForceReconnect()
        {
        }

        public EndPoint[] GetEndPoints(bool configuredOnly = false) => mux.GetEndPoints(configuredOnly);

        public void Dispose()
        {
        }
    }

    private sealed class Node(ServiceProvider provider, ConnectionMultiplexer mux, CommandLog log, string? aclUser, ConnectionMultiplexer admin) : IAsyncDisposable
    {
        public ICacheFactory Factory => provider.GetRequiredService<ICacheFactory>();

        public RedisCache Redis => (RedisCache)Factory.CreateCache(KnownCacheProviderNames.Redis);

        public RedisCache Cache => Redis;

        public ICache Layered => Factory.CreateCache(KnownCacheProviderNames.InMemoryRedis);

        public byte[] Encode<T>(T value, CachePolicy? policy) => ((IByteCodecCache)Redis).Encode(value, policy);

        public void ClearLog() => log.Take();

        public void AnswerTtlWith(Func<TimeSpan?>? ttl) => log.ReadTtl = ttl;

        public List<string> Log() => [.. log.Take().Select(c => c.Command)];

        public List<(string Command, CommandFlags Flags)> RawLog() => log.Take();

        public async ValueTask DisposeAsync()
        {
            await provider.DisposeAsync();
            await mux.DisposeAsync();
            if (aclUser is not null)
            {
                await RedisTestKeys.OnPrimariesAsync(admin, "ACL", "DELUSER", aclUser);
            }
        }
    }

    /// <summary>A read pipeline that runs a failed attempt once more, as a retry strategy does.</summary>
    private sealed class RetryOnceProvider : IResiliencePipelineProvider
    {
        public IResiliencePipeline Get(string? name) => name == ResiliencePipelineNames.Read ? RetryOnce.Instance : EmptyResiliencePipeline.Instance;

        private sealed class RetryOnce : IResiliencePipeline
        {
            public static readonly RetryOnce Instance = new();

            public async ValueTask<TResult> ExecuteAsync<TResult>(Func<CancellationToken, ValueTask<TResult>> callback, TResult defaultValue, CancellationToken cancellationToken = default)
            {
                try
                {
                    return await callback(cancellationToken);
                }
                catch (InjectedFault)
                {
                    return await callback(cancellationToken);
                }
            }
        }
    }

    private sealed class InjectedFault() : Exception("injected");
}
