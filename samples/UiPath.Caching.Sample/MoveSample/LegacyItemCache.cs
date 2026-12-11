using System.Text.Json;
using System.Text.Json.Serialization;
using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Migration;

namespace UiPath.Caching.Sample.MoveSample;

/// <summary>The older client of the moved cache: a JSON envelope under one plain Redis string per key, under the app's connection prefix, as an app wrote it before the library.</summary>
public sealed class LegacyItemCache(IConnectionMultiplexer redis, string connectionPrefix) : ISourceCache<SampleItem>
{
    public const string KeyPrefix = "legacy:items:";

    private const string ScanPattern = KeyPrefix + "*";

    public static string RedisKey(string key) => KeyPrefix + key;

    public static string? ParseRedisKey(string redisKey) =>
        redisKey.StartsWith(KeyPrefix, StringComparison.Ordinal) ? redisKey[KeyPrefix.Length..] : null;

    public async ValueTask<SourceRead<SampleItem>> GetAsync(string key, CancellationToken cancellationToken)
    {
        RedisValue raw;
        try
        {
            raw = await Database().StringGetAsync(RedisKey(key));
        }
        catch (RedisException)
        {
            return SourceRead<SampleItem>.Unavailable;
        }

        if (raw.IsNull)
        {
            return SourceRead<SampleItem>.Absent;
        }

        try
        {
            return LegacyEnvelope.Read<SampleItem>((byte[]?)raw) is { } value ? SourceRead<SampleItem>.Found(value) : SourceRead<SampleItem>.Unreadable;
        }
        catch (JsonException)
        {
            return SourceRead<SampleItem>.Unreadable;
        }
    }

    public async ValueTask<WriteResult> SetAsync(string key, SampleItem value, CacheExpiry expiry, CancellationToken cancellationToken)
    {
        await WriteAsync(RedisKey(key), LegacyEnvelope.Write(value), expiry.Deadline, When.Always);
        return WriteOutcome.Committed;
    }

    public async ValueTask<AddResult> TryAddAsync(string key, SampleItem value, CacheExpiry expiry, CancellationToken cancellationToken) =>
        await WriteAsync(RedisKey(key), LegacyEnvelope.Write(value), expiry.Deadline, When.NotExists) ? AddOutcome.Added : AddOutcome.Exists;

    public async ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken)
    {
        await Database().KeyDeleteAsync(RedisKey(key));
        return WriteOutcome.Committed;
    }

    public async ValueTask ClearAsync(CancellationToken cancellationToken)
    {
        // The scan sees the full keys, so they are deleted on the database without the prefix.
        var database = redis.GetDatabase();
        foreach (var server in redis.GetServers().Where(server => !server.IsReplica))
        {
            await foreach (var key in server.KeysAsync(pattern: connectionPrefix + ScanPattern).WithCancellation(cancellationToken))
            {
                await database.KeyDeleteAsync(key);
            }
        }
    }

    private IDatabase Database() => redis.GetDatabase().WithKeyPrefix(connectionPrefix);

    private async Task<bool> WriteAsync(RedisKey key, RedisValue value, DateTimeOffset? deadline, When when)
    {
        var database = Database();
        if (deadline is null || deadline == DateTimeOffset.MaxValue)
        {
            return await database.StringSetAsync(key, value, when: when);
        }

        object[] arguments = when == When.NotExists
            ? [key, value, "PXAT", deadline.Value.ToUnixTimeMilliseconds(), "NX"]
            : [key, value, "PXAT", deadline.Value.ToUnixTimeMilliseconds()];
        return !(await database.ExecuteAsync("SET", arguments)).IsNull;
    }
}

/// <summary>The older client's value envelope, {"t":"alias","v":value}; the router reads and writes the in-place keys with it.</summary>
public sealed class LegacyEnvelope : ISerializerProxy<byte[]>
{
    private const string TypeField = "t";
    private const string ValueField = "v";

    public static byte[] Write(object value)
    {
        using var stream = new MemoryStream();
        using (var writer = new Utf8JsonWriter(stream))
        {
            writer.WriteStartObject();
            writer.WriteString(TypeField, value.GetType().Name);
            writer.WritePropertyName(ValueField);
            JsonSerializer.Serialize(writer, value, value.GetType());
            writer.WriteEndObject();
        }

        return stream.ToArray();
    }

    public static T? Read<T>(byte[]? bytes)
    {
        if (bytes is null || bytes.Length == 0)
        {
            return default;
        }

        using var document = JsonDocument.Parse(bytes);
        var root = document.RootElement;
        return root.GetProperty(TypeField).GetString() == typeof(T).Name ? root.GetProperty(ValueField).Deserialize<T>() : default;
    }

    public byte[]? Serialize(object? value) => value is null ? null : Write(value);

    public T? Deserialize<T>(byte[]? value) => Read<T>(value);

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

/// <summary>The value the moved cache holds.</summary>
public sealed record SampleItem(string Name, [property: JsonRequired] int Version);
