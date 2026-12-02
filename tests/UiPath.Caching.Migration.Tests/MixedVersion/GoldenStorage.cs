using System.Buffers;
using System.Text.Json;
using StackExchange.Redis;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration.Tests.MixedVersion;

internal static class GoldenStorage
{
    public static string Key(string scope, string key) => $"n:{scope},c:{key}";

    // v0 string fast path in src/Core/Redis/Caching/UiRedisCacheSerializer.cs:32-57 at ab6ccc79eec8.
    // The string alias is defined in UiRedisCacheSerializerOptions.cs:12 and 33 at the same revision.
    public static byte[] Encode(string value)
    {
        var bytes = new ArrayBufferWriter<byte>();
        using var writer = new Utf8JsonWriter(bytes);
        writer.WriteStartObject();
        writer.WriteString("t", "string");
        writer.WriteString("v", value);
        writer.WriteEndObject();
        writer.Flush();
        return bytes.WrittenSpan.ToArray();
    }

    public static string? Decode(byte[]? bytes)
    {
        if (bytes is null)
        {
            return null;
        }

        using var document = JsonDocument.Parse(bytes);
        var root = document.RootElement;
        return root.GetProperty("t").GetString() == "string" ? root.GetProperty("v").GetString() : null;
    }
}

internal sealed class GoldenRedisKeys(string scope) : IRedisKeyStrategyFactory, ICacheKeyStrategy
{
    private readonly PrefixRedisKeyStrategy _keys = new($"n:{scope},c", ':');

    public IRedisKeyStrategy Create(CacheOptions options, Type cacheType) => _keys;

    public IRedisKeyStrategy Create(CacheOptions options, string differentiator) => _keys;

    public CacheKey GetCacheKey<T>(CacheKey key) => key;
}

internal sealed class GoldenEnvelope : ISerializerProxy<byte[]>
{
    public byte[]? Serialize(object? value) => value is string text ? GoldenStorage.Encode(text) : null;

    public T? Deserialize<T>(byte[]? value) => GoldenStorage.Decode(value) is T result ? result : default;

    public bool TryDeserialize<T>(string? value, out T? result)
    {
        result = default;
        return false;
    }

    public bool TryDeserialize<T>(object? value, out T? result)
    {
        result = default;
        return false;
    }
}

// The pre-library peer uses only Redis and the captured string envelope.
internal sealed class GoldenRedisPeer(ConnectionMultiplexer redis, string scope) : IAsyncDisposable
{
    public async Task<PeerReply> ExecuteAsync(PeerCommand command, CancellationToken token)
    {
        var key = GoldenStorage.Key(scope, command.Key);
        var db = redis.GetDatabase();
        switch (command.Operation)
        {
            case "version":
                return new PeerReply("v0");
            case "seed" or "write" or "raw-write":
                var physicalKey = command.Operation == "raw-write" ? command.Key : key;
                if (!await db.StringSetAsync(physicalKey, GoldenStorage.Encode(command.Value!), TimeSpan.FromMinutes(10)).WaitAsync(token))
                {
                    throw new InvalidOperationException($"Could not write {physicalKey}.");
                }
                break;
            case "read" or "shared":
                return new PeerReply(GoldenStorage.Decode((byte[]?)await db.StringGetAsync(key).WaitAsync(token)));
            case "remove" or "cleanup":
                await db.KeyDeleteAsync(key).WaitAsync(token);
                break;
            default:
                throw new InvalidOperationException($"Unknown v0 operation {command.Operation}.");
        }
        return new PeerReply();
    }

    public ValueTask DisposeAsync() => redis.DisposeAsync();
}
