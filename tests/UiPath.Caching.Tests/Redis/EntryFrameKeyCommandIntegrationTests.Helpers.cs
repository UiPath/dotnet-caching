using System.Text;
using StackExchange.Redis;
using UiPath.Caching.Policies;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Tests.Redis;

public sealed partial class EntryFrameKeyCommandIntegrationTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private IDatabase Db => _rig.Db;

    private DateTimeOffset Now => _rig.Manual.GetUtcNow();

    private static TheoryData<T, bool> Cross<T>(T[] values)
    {
        var data = new TheoryData<T, bool>();
        foreach (var value in values)
        {
            data.Add(value, false);
            data.Add(value, true);
        }

        return data;
    }

    private static void OnceAfterReply(FrameWriteRig.Node node, Action act) =>
        node.Redis.AfterAnchoredRead = () =>
        {
            node.Redis.AfterAnchoredRead = null;
            act();
            return Task.CompletedTask;
        };

    private static DateTimeOffset Millisecond(DateTimeOffset at) => DateTimeOffset.FromUnixTimeMilliseconds(at.ToUnixTimeMilliseconds());

    private static async Task<(bool? Contains, TimeSpan? Left, DateTimeOffset? Expiration)> AskAsync(FrameWriteRig.Node node, CacheKey key, Command command)
    {
        switch (command)
        {
            case Command.Contains:
                return (await node.Cache.ContainsAsync<string>(key, Ct), null, null);
            case Command.TimeToLive:
                return (null, await node.Cache.TimeToLiveAsync<string>(key, Ct), null);
            default:
                return (null, null, await node.Cache.ExpireTimeAsync<string>(key, Ct));
        }
    }

    private static async Task<(bool Contains, TimeSpan? Left, DateTimeOffset? Expiration)> Ask3Async(FrameWriteRig.Node node, CacheKey key) =>
        (await node.Cache.ContainsAsync<string>(key, Ct), await node.Cache.TimeToLiveAsync<string>(key, Ct), await node.Cache.ExpireTimeAsync<string>(key, Ct));

    private async Task<FrameWriteRig.Node> NodeAsync(bool scripts = false, bool metadata = true, Action<RedisCacheOptions>? configure = null, ISerializerProxy<byte[]>? serializer = null)
    {
        if (scripts)
        {
            Assert.SkipUnless(fixture.SupportsEvalRo && fixture.ServerVersion.Major >= 7, "The read script needs EVAL_RO and PEXPIRETIME.");
        }

        return await _rig.NodeAsync(
            o =>
            {
                o.ReadScriptsEnabled = scripts;
                configure?.Invoke(o);
            },
            serializer,
            metadata);
    }

    private async Task<(CacheKey Key, string Id, RedisKey Raw)> SeedAsync(FrameWriteRig.Node node)
    {
        var id = Guid.NewGuid().ToString("N");
        CacheKey key = $"k{id}";
        (await node.Cache.SetAsync(key, "seed", Long, Ct)).Should().BeTrue();
        return (key, id, _rig.Raw(id));
    }

    /// <summary>A frame whose frame expiration is <paramref name="life"/> from the node's now, on a key whose TTL is <paramref name="keyTtl"/>, the life plus the window by default.</summary>
    private async Task StoreFrameAsync(FrameWriteRig.Node node, RedisKey raw, string value, TimeSpan life, TimeSpan? keyTtl = null)
    {
        var inner = ((IByteCodecCache)node.Redis).Encode(value, null);
        var bytes = EntryFrame.Write(inner, Now + life, Window, null);
        await StoreAsync(raw, bytes, keyTtl ?? life + Window);
    }

    private async Task StoreAsync(RedisKey raw, byte[] bytes, TimeSpan? keyTtl)
    {
        (await Db.StringSetAsync(raw, bytes)).Should().BeTrue();
        if (keyTtl is { } ttl)
        {
            (await Db.KeyExpireAsync(raw, ttl)).Should().BeTrue();
        }
    }

    private Task StorePlainAsync(FrameWriteRig.Node node, RedisKey raw, string value, TimeSpan? keyTtl) =>
        StoreAsync(raw, ((IByteCodecCache)node.Redis).Encode(value, null), keyTtl);

    /// <summary>An expired frame: its frame expiration has passed, with or without validators, its key's TTL is inside the window, or its key has no TTL.</summary>
    private Task StoreExpiredAsync(FrameWriteRig.Node node, RedisKey raw, Expired how)
    {
        var inner = ((IByteCodecCache)node.Redis).Encode("old", null);
        return how switch
        {
            Expired.ByFrame => StoreFrameAsync(node, raw, "old", TimeSpan.FromSeconds(-5), Window),
            Expired.ByTtl => StoreFrameAsync(node, raw, "old", Long, Window - TimeSpan.FromSeconds(30)),
            Expired.NoTtl => StoreAsync(raw, EntryFrame.Write(inner, Now + Long, Window, null), null),
            _ => StoreAsync(raw, EntryFrame.Write(inner, Now - TimeSpan.FromSeconds(5), Window, EntryValidators.From("tag", Now - Long)), Window),
        };
    }

    /// <summary>The first call runs the probe of the key and is held at its first command until the result call has started and joined it.</summary>
    private async Task<CacheResult<string>> JoinedAsync(FrameWriteRig.Node node, CacheKey key, CachePolicy? policy)
    {
        using var atProbe = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        _rig.OnCommand = _ =>
        {
            _rig.OnCommand = null;
            atProbe.Set();
            release.Wait();
        };
        var first = Task.Run(() => node.Cache.GetOrAddAsync<string>(key, _ => Task.FromResult<string?>("generated"), Long, policy, Ct).AsTask(), Ct);
        atProbe.Wait(Ct);
        var joined = node.Cache.GetOrAddResultAsync<string>(key, _ => Task.FromResult<string?>("generated"), Long, policy, Ct).AsTask();
        release.Set();
        await first;
        return await joined;
    }

    /// <summary>The log entries that carry an exception, which a failed command writes.</summary>
    private sealed class FailureLogs : Microsoft.Extensions.Logging.ILoggerProvider, Microsoft.Extensions.Logging.ILogger
    {
        private readonly System.Collections.Concurrent.ConcurrentQueue<Exception> _failures = new();

        public IReadOnlyCollection<Exception> Failures => [.. _failures];

        public Microsoft.Extensions.Logging.ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(Microsoft.Extensions.Logging.LogLevel logLevel) => true;

        public void Log<TState>(Microsoft.Extensions.Logging.LogLevel logLevel, Microsoft.Extensions.Logging.EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (exception is not null)
            {
                _failures.Enqueue(exception);
            }
        }

        public void Dispose()
        {
            // Expected: nothing to release.
        }
    }

    /// <summary>A header-free serializer that reads any bytes as one string, so a value that only starts like a frame is still a readable value.</summary>
    private sealed class RawStringSerializer : ISerializerProxy<byte[]>, IHeaderFreeSerializerProxy
    {
        public byte[]? Serialize(object? value) => value is string text ? Encoding.UTF8.GetBytes(text) : null;

        public T? Deserialize<T>(byte[]? value) => value is null ? default : (T?)(object)"raw";

        public bool TryDeserialize<T>(string? value, out T? result)
        {
            result = (T?)(object?)value;
            return true;
        }

        public bool TryDeserialize<T>(object? value, out T? result)
        {
            result = (T?)value;
            return true;
        }
    }
}
