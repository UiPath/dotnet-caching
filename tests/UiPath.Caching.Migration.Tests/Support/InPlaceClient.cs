using System.Buffers;
using System.Text.Json;
using StackExchange.Redis;

namespace UiPath.Caching.Migration.Tests.Support;

/// <summary>A value envelope of an older client, {"t":"alias","v":value}, written and read as that client does.</summary>
internal static class InPlaceEnvelope
{
    public static string Alias(Type type) => type == typeof(List<long>) ? "ListInt64" : type.Name;

    public static byte[] Write(object value)
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            writer.WriteString("t", Alias(value.GetType()));
            writer.WritePropertyName("v");
            JsonSerializer.Serialize(writer, value, value.GetType());
            writer.WriteEndObject();
        }

        return buffer.WrittenSpan.ToArray();
    }

    public static T? Read<T>(byte[]? bytes)
    {
        if (bytes is null || bytes.Length == 0)
        {
            return default;
        }

        using var document = JsonDocument.Parse(bytes);
        var root = document.RootElement;
        return root.GetProperty("t").GetString() == Alias(typeof(T)) ? root.GetProperty("v").Deserialize<T>() : default;
    }
}

internal sealed class InPlaceEnvelopeProxy : ISerializerProxy<byte[]>
{
    public byte[]? Serialize(object? value) => value is null ? null : InPlaceEnvelope.Write(value);

    public T? Deserialize<T>(byte[]? value) => InPlaceEnvelope.Read<T>(value);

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

/// <summary>The older client for one cache: key n:{cache},c:{key}, SET with an absolute expiry, and a clear that scans the cache's pattern.</summary>
internal sealed class InPlaceSource(IConnectionMultiplexer redis, string cacheName, Action? called = null) : ISourceCache<List<long>>
{
    public string RedisKey(string key) => $"n:{cacheName},c:{key}";

    public async ValueTask<SourceRead<List<long>>> GetAsync(string key, CancellationToken cancellationToken)
    {
        called?.Invoke();
        RedisValue raw;
        try
        {
            raw = await redis.GetDatabase().StringGetAsync(RedisKey(key)).ConfigureAwait(false);
        }
        catch (RedisException)
        {
            return SourceRead<List<long>>.Unavailable;
        }

        if (raw.IsNull)
        {
            return SourceRead<List<long>>.Absent;
        }

        try
        {
            return InPlaceEnvelope.Read<List<long>>((byte[]?)raw) is { } value ? SourceRead<List<long>>.Found(value) : SourceRead<List<long>>.Unreadable;
        }
        catch (JsonException)
        {
            return SourceRead<List<long>>.Unreadable;
        }
    }

    public async ValueTask<WriteResult> SetAsync(string key, List<long> value, CacheExpiry expiry, CancellationToken cancellationToken)
    {
        called?.Invoke();
        await WriteAsync(redis.GetDatabase(), RedisKey(key), InPlaceEnvelope.Write(value), expiry.Deadline, When.Always).ConfigureAwait(false);
        return WriteOutcome.Committed;
    }

    public async ValueTask<AddResult> TryAddAsync(string key, List<long> value, CacheExpiry expiry, CancellationToken cancellationToken) =>
        await WriteAsync(redis.GetDatabase(), RedisKey(key), InPlaceEnvelope.Write(value), expiry.Deadline, When.NotExists).ConfigureAwait(false)
            ? AddOutcome.Added
            : AddOutcome.Exists;

    public async ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken)
    {
        called?.Invoke();
        await redis.GetDatabase().KeyDeleteAsync(RedisKey(key)).ConfigureAwait(false);
        return WriteOutcome.Committed;
    }

    public async ValueTask ClearAsync(CancellationToken cancellationToken)
    {
        var database = redis.GetDatabase();
        foreach (var endpoint in redis.GetEndPoints())
        {
            var server = redis.GetServer(endpoint);
            if (server.IsReplica)
            {
                continue;
            }

            await foreach (var key in server.KeysAsync(pattern: $"n:{cacheName},c:*"))
            {
                await database.KeyDeleteAsync(key).ConfigureAwait(false);
            }
        }
    }

    internal static async Task<bool> WriteAsync(IDatabase database, RedisKey key, RedisValue value, DateTimeOffset? deadline, When when)
    {
        if (deadline is null || deadline == DateTimeOffset.MaxValue)
        {
            return await database.StringSetAsync(key, value, when: when).ConfigureAwait(false);
        }

        object[] arguments = [key, value, "PXAT", deadline.Value.ToUnixTimeMilliseconds()];
        if (when == When.NotExists)
        {
            arguments = [.. arguments, "NX"];
        }

        return !(await database.ExecuteAsync("SET", arguments).ConfigureAwait(false)).IsNull;
    }
}

/// <summary>The older client for one hash cache: key h:{cache},c:{key}, one envelope per field, an absolute expiry, and a clear that scans the cache's pattern.</summary>
internal sealed class InPlaceHashSource(IConnectionMultiplexer redis, string cacheName, Action? called = null) : ISourceHashCache<List<long>>
{
    public string RedisKey(string key) => $"h:{cacheName},c:{key}";

    public async ValueTask<SourceRead<IDictionary<string, List<long>?>>> GetAsync(string key, string[]? fields, CancellationToken cancellationToken)
    {
        called?.Invoke();
        HashEntry[] entries;
        try
        {
            var database = redis.GetDatabase();
            entries = fields is null
                ? await database.HashGetAllAsync(RedisKey(key)).ConfigureAwait(false)
                : [.. (await database.HashGetAsync(RedisKey(key), [.. fields.Select(f => (RedisValue)f)]).ConfigureAwait(false)).Select((value, i) => new HashEntry(fields[i], value)).Where(e => !e.Value.IsNull)];
        }
        catch (RedisException)
        {
            return SourceRead<IDictionary<string, List<long>?>>.Unavailable;
        }

        if (entries.Length == 0)
        {
            return SourceRead<IDictionary<string, List<long>?>>.Absent;
        }

        IDictionary<string, List<long>?> read = entries.ToDictionary(e => e.Name.ToString(), e => InPlaceEnvelope.Read<List<long>>((byte[]?)e.Value));
        return SourceRead<IDictionary<string, List<long>?>>.Found(read);
    }

    public async ValueTask<WriteResult> SetAsync(string key, IDictionary<string, List<long>?> fields, HashCacheSetOption mode, CacheExpiry expiry, CancellationToken cancellationToken)
    {
        called?.Invoke();
        var database = redis.GetDatabase();
        if (mode == HashCacheSetOption.KeyReplace)
        {
            await database.KeyDeleteAsync(RedisKey(key)).ConfigureAwait(false);
        }

        await database.HashSetAsync(RedisKey(key), [.. fields.Select(f => new HashEntry(f.Key, f.Value is null ? RedisValue.EmptyString : InPlaceEnvelope.Write(f.Value)))]).ConfigureAwait(false);
        if (expiry.Deadline == DateTimeOffset.MaxValue)
        {
            await database.KeyPersistAsync(RedisKey(key)).ConfigureAwait(false);
        }
        else if (expiry.Deadline is { } deadline)
        {
            await database.KeyExpireAsync(RedisKey(key), deadline.UtcDateTime).ConfigureAwait(false);
        }
        else if (mode == HashCacheSetOption.KeyReplace)
        {
            await database.KeyPersistAsync(RedisKey(key)).ConfigureAwait(false);
        }

        return WriteOutcome.Committed;
    }

    public async ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken)
    {
        called?.Invoke();
        await redis.GetDatabase().KeyDeleteAsync(RedisKey(key)).ConfigureAwait(false);
        return WriteOutcome.Committed;
    }

    // The whole hash and its expiry are written in one script, only when the key is absent.
    public async ValueTask<AddResult> TryAddAsync(string key, IDictionary<string, List<long>?> fields, CacheExpiry expiry, CancellationToken cancellationToken)
    {
        const string script = """
            if redis.call('EXISTS', KEYS[1]) == 1 then return 0 end
            for i = 2, #ARGV, 1024 do redis.call('HSET', KEYS[1], unpack(ARGV, i, math.min(i + 1023, #ARGV))) end
            if ARGV[1] ~= '-1' then redis.call('PEXPIREAT', KEYS[1], ARGV[1]) end
            return 1
            """;
        called?.Invoke();
        var at = expiry.Deadline is { } deadline && deadline != DateTimeOffset.MaxValue ? deadline.ToUnixTimeMilliseconds() : -1;
        var pairs = fields.SelectMany(f => new RedisValue[] { f.Key, f.Value is null ? RedisValue.EmptyString : InPlaceEnvelope.Write(f.Value) });
        var reply = await redis.GetDatabase().ScriptEvaluateAsync(script, [RedisKey(key)], [at, .. pairs]).ConfigureAwait(false);
        return AddResult.FromOutcome((long)reply == 1 ? AddOutcome.Added : AddOutcome.Exists);
    }

    // The guard is the value in the older client's own format, compared byte for byte with the stored field in one script. A merge keeps the lifetime unless a deadline is given, and a deadline of MaxValue takes the expiry off.
    public async ValueTask<WriteResult> SetFieldsIfFieldEqualsAsync(string key, string guardField, List<long>? guardValue, IDictionary<string, List<long>?> fields, CacheExpiry expiry, CancellationToken cancellationToken)
    {
        const string script = """
            if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
            if #ARGV >= 4 then redis.call('HSET', KEYS[1], unpack(ARGV, 4)) end
            if ARGV[3] == '-2' then redis.call('PERSIST', KEYS[1]) elseif ARGV[3] ~= '-1' then redis.call('PEXPIREAT', KEYS[1], ARGV[3]) end
            return 1
            """;
        var at = expiry.Deadline switch
        {
            null => "-1",
            var deadline when deadline == DateTimeOffset.MaxValue => "-2",
            var deadline => deadline.Value.ToUnixTimeMilliseconds().ToString(System.Globalization.CultureInfo.InvariantCulture),
        };
        var pairs = fields.SelectMany(f => new RedisValue[] { f.Key, f.Value is null ? RedisValue.EmptyString : InPlaceEnvelope.Write(f.Value) });
        var reply = await redis.GetDatabase().ScriptEvaluateAsync(script, [RedisKey(key)], [guardField, Guard(guardValue), at, .. pairs]).ConfigureAwait(false);
        return Answer((long)reply);
    }

    public async ValueTask<WriteResult> RemoveIfFieldEqualsAsync(string key, string guardField, List<long>? guardValue, CancellationToken cancellationToken)
    {
        const string script = """
            if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
            redis.call('DEL', KEYS[1])
            return 1
            """;
        var reply = await redis.GetDatabase().ScriptEvaluateAsync(script, [RedisKey(key)], [guardField, Guard(guardValue)]).ConfigureAwait(false);
        return Answer((long)reply);
    }

    public async ValueTask<WriteResult> RemoveFieldsAsync(string key, string[] fields, CancellationToken cancellationToken)
    {
        await redis.GetDatabase().HashDeleteAsync(RedisKey(key), [.. fields.Select(f => (RedisValue)f)]).ConfigureAwait(false);
        return WriteOutcome.Committed;
    }

    public async ValueTask ClearAsync(CancellationToken cancellationToken)
    {
        var database = redis.GetDatabase();
        foreach (var endpoint in redis.GetEndPoints())
        {
            var server = redis.GetServer(endpoint);
            if (server.IsReplica)
            {
                continue;
            }

            await foreach (var key in server.KeysAsync(pattern: $"h:{cacheName},c:*"))
            {
                await database.KeyDeleteAsync(key).ConfigureAwait(false);
            }
        }
    }

    private static RedisValue Guard(List<long>? value) => value is null ? RedisValue.EmptyString : InPlaceEnvelope.Write(value);

    private static WriteResult Answer(long applied) => applied == 1 ? WriteOutcome.Committed : new WriteResult(WriteOutcome.NotSent) { ConditionNotMet = true };
}
