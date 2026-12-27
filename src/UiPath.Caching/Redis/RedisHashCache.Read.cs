using UiPath.Caching.Serialization;

namespace UiPath.Caching.Redis;

internal sealed partial class RedisHashCache
{
    private int NamedFieldsPerCommand => Math.Max(1, _fieldBatchSize - 1);

    public bool TryDecodeFields<T>(IReadOnlyDictionary<string, byte[]?> encoded, CachePolicy? policy, [MaybeNullWhen(false)] out Dictionary<string, T?> values)
    {
        try
        {
            // The held key's own policy decides the gate, as it does for a read. Where serializers are registered and that policy is not known, nothing is decoded.
            var readable = FormatFor(policy, forWrite: false).Readable;
            // With no policy, the default's own Read list would stand in for the key's, so only an unlimited one decodes.
            var ambiguous = _formats.Reader is not null && (readable is null || (policy is null && !ReferenceEquals(readable, ReadableFormats.Any)));
            var unreadable = 0;
            var decoded = new Dictionary<string, T?>(encoded.Count);
            foreach (var (field, bytes) in encoded)
            {
                if (KnownFieldNames.IsReserved(field))
                {
                    values = null;
                    return false;
                }

                if (ambiguous && bytes is { Length: > 0 })
                {
                    values = null;
                    return false;
                }

                decoded[field] = DeserializeField<T>(bytes is null ? RedisValue.Null : (byte[])bytes.Clone(), readable, ref unreadable);
                if (unreadable != 0)
                {
                    values = null;
                    return false;
                }
            }

            values = decoded;
            return true;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            values = null;
            return false;
        }
    }

    private static RedisValue[] FieldsWithTags(string[] fields, int start, int count)
    {
        var request = new RedisValue[count + 1];
        for (var i = 0; i < count; i++)
        {
            request[i] = fields[start + i];
        }

        request[^1] = KnownFieldNames.TagsKey;
        return request;
    }

    private static bool HasUntaggedFields(RedisValue[] reply, int count) =>
        reply.Length == count + 1 && reply[^1].IsNull;

    // A single reply still carries its tag. The batch reader checks each tag before combining the user fields.
    private static bool HasNamedFields(RedisValue[] reply, int count, int fieldsPerCommand) =>
        count <= fieldsPerCommand ? HasUntaggedFields(reply, count) : reply.Length == count;

    // PTTL answers -1 for a key without a TTL and -2 for a missing one.
    private DateTimeOffset? ToExpiration(long timeToLive) =>
        timeToLive < 0 ? null : Clock.ToDateTimeOffset(TimeSpan.FromMilliseconds(timeToLive));

    private (HashEntry[] Entries, DateTimeOffset? Expiration) ReadReply(RedisResult reply)
    {
        var parts = ((RedisResult[]?)reply)!;
        var fields = ((RedisValue[]?)parts[0])!;
        var entries = new HashEntry[fields.Length / 2];
        for (var i = 0; i < entries.Length; i++)
        {
            entries[i] = new HashEntry(fields[2 * i], fields[(2 * i) + 1]);
        }

        return (entries, ToExpiration((long)parts[1]));
    }

    private ValueTask<T?> GetItemCoreAsync<T, TFormat>(CacheKey cacheKey, string field, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        try
        {
            NotCacheableException.ThrowIfNotCacheable<T>();
            HashFields.ValidateFieldForRead(field);
        }
        catch (Exception ex)
        {
            return ValueTask.FromException<T?>(ex);
        }

        return GetInnerAsync<T?, TFormat>(cacheKey, field, format, token);
    }

    private ValueTask<IDictionary<string, T?>> GetCoreAsync<T, TFormat>(CacheKey cacheKey, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        try
        {
            NotCacheableException.ThrowIfNotCacheable<T>();
        }
        catch (Exception ex)
        {
            return ValueTask.FromException<IDictionary<string, T?>>(ex);
        }

        return GetInnerAsync<T?, TFormat>(cacheKey, format, token);
    }

    private ValueTask<IDictionary<string, T?>> GetFieldsCoreAsync<T, TFormat>(CacheKey cacheKey, string[] fields, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        try
        {
            NotCacheableException.ThrowIfNotCacheable<T>();
        }
        catch (Exception ex)
        {
            return ValueTask.FromException<IDictionary<string, T?>>(ex);
        }

        return GetInnerAsync<T?, TFormat>(cacheKey, fields, format, token);
    }

    private ValueTask<ICacheEntry<IDictionary<string, T?>>> GetCacheEntryCoreAsync<T, TFormat>(CacheKey cacheKey, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        try
        {
            NotCacheableException.ThrowIfNotCacheable<T>();
        }
        catch (Exception ex)
        {
            return ValueTask.FromException<ICacheEntry<IDictionary<string, T?>>>(ex);
        }

        return GetInnerCacheEntryAsync<T?, TFormat>(cacheKey, format, token);
    }

    /// <summary>The hash, or its length when it is too large for one command.</summary>
    private ValueTask<(HashEntry[] Entries, DateTimeOffset? Expiration)> ParseReplyAsync(RedisKey redisKey, RedisResult reply)
    {
        var parts = ((RedisResult[]?)reply)!;
        if (parts[0].Resp2Type == ResultType.Integer)
        {
            return ParsePagedReplyAsync(redisKey, parts);
        }

        var read = ReadReply(reply);
        NoteSize(redisKey, read.Entries.Length);
        return new ValueTask<(HashEntry[] Entries, DateTimeOffset? Expiration)>(read);
    }

    /// <summary>Whether the last read of this key, or of one that shares its mark, met a hash above the limit.</summary>
    private ref bool LargeHashMark(RedisKey redisKey) => ref _largeHashes[redisKey.GetHashCode() & (LargeHashMarks - 1)];

    private void NoteSize(RedisKey redisKey, int fields)
    {
        ref var mark = ref LargeHashMark(redisKey);
        var large = fields > _pagedReadLimit;
        if (mark != large)
        {
            mark = large;
        }
    }

    private async ValueTask<(HashEntry[] Entries, DateTimeOffset? Expiration)> ParsePagedReplyAsync(RedisKey redisKey, RedisResult[] parts)
    {
        // The time left is taken on receipt, before the pages.
        var expiration = ToExpiration((long)parts[1]);

        // The pages are not one snapshot: a write between two of them can show in one and not the other.
        var fields = new Dictionary<RedisValue, RedisValue>();
        await foreach (var entry in Database.HashScanAsync(redisKey, pageSize: _fieldBatchSize, flags: ReadFlagsFor(redisKey)).ConfigureAwait(false))
        {
            // The pages are not one snapshot, so a version read among them says nothing of the fields read before it.
            if (!KnownFieldNames.IsVersion(entry.Name))
            {
                fields[entry.Name] = entry.Value;
            }
        }

        return (fields.Select(f => new HashEntry(f.Key, f.Value)).ToArray(), expiration);
    }

    /// <summary>One HGETALL, or for a hash that was large, where scripts run, the script that pages it.</summary>
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<HashEntry[]> ReadAllEntriesAsync(RedisKey redisKey)
    {
        if (LargeHashMark(redisKey) && await TryReadScriptAsync(ReadWithExpirationScript, [redisKey], _logReadScriptUnavailable, _pagedReadLimitArg).ConfigureAwait(false) is { } reply)
        {
            return (await ParseReplyAsync(redisKey, reply).ConfigureAwait(false)).Entries;
        }

        var entries = await Database.HashGetAllAsync(redisKey, ReadFlagsFor(redisKey)).ConfigureAwait(false);
        NoteSize(redisKey, entries.Length);
        return entries;
    }

    private ValueTask<RedisValue[]> HashGetFieldsAsync(RedisKey redisKey, string[] fields)
    {
        var flags = ReadFlagsFor(redisKey);
        var fieldsPerCommand = NamedFieldsPerCommand;
        return fields.Length <= fieldsPerCommand
            ? Database.HashGetAsync(redisKey, FieldsWithTags(fields, 0, fields.Length), flags).AsValueTask()
            : HashGetFieldBatchesAsync(redisKey, fields, fieldsPerCommand, flags);
    }

    private async ValueTask<RedisValue[]> HashGetFieldBatchesAsync(RedisKey redisKey, string[] fields, int fieldsPerCommand, CommandFlags flags)
    {
        var pending = new List<Task<RedisValue[]>>();
        for (var start = 0; start < fields.Length; start += fieldsPerCommand)
        {
            var count = Math.Min(fieldsPerCommand, fields.Length - start);
            pending.Add(Database.HashGetAsync(redisKey, FieldsWithTags(fields, start, count), flags));
        }

        var replies = await Task.WhenAll(pending).ConfigureAwait(false);
        var values = new RedisValue[fields.Length];
        var offset = 0;
        foreach (var reply in replies)
        {
            var count = Math.Min(fieldsPerCommand, fields.Length - offset);
            if (!HasUntaggedFields(reply, count))
            {
                return [];
            }

            reply.AsSpan(0, count).CopyTo(values.AsSpan(offset));
            offset += count;
        }

        return values;
    }

    /// <summary>The hash's user fields, and whether they count as a hit: a value other than the null marker, or the empty marker while nulls are cached.</summary>
    private (IDictionary<string, T?> Values, bool Found, bool Tagged) ReadFields<T>(HashEntry[] hashEntries, ReadableFormats? readable, ref int unreadable, ref FieldRewrites? rewrites)
    {
        if (KnownFieldNames.HasTags(hashEntries))
        {
            return (Empty<T>(), false, true);
        }

        var values = new Dictionary<string, T?>();
        var hasEmptyMarker = false;
        var anyValue = false;
        foreach (var hashEntry in hashEntries)
        {
            if (KnownFieldNames.IsMetadata(hashEntry.Name))
            {
                hasEmptyMarker = hashEntry.Value.Length() == 0;
                continue;
            }
            if (KnownFieldNames.IsSystemField(hashEntry.Name))
            {
                continue;
            }
            var v = hashEntry.Value;
            anyValue |= IsCacheHit(v);
            values.Add(hashEntry.Name.ToString(), DeserializeField<T>(hashEntry.Name, v, readable, ref unreadable, ref rewrites));
        }

        if (unreadable != 0)
        {
            return (new Dictionary<string, T?>(), false, false);
        }

        return (values, anyValue || (hasEmptyMarker && CachesNulls), false);
    }
}
