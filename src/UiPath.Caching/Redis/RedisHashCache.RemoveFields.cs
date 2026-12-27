namespace UiPath.Caching.Redis;

internal sealed partial class RedisHashCache
{
    private ValueTask<bool> RemoveFieldsCoreAsync<T>(CacheKey cacheKey, string[] fields, CancellationToken token)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        HashFields.ValidateFieldsForWrite(fields);
        var redisKey = ToRedisKey(cacheKey, token);
        if (fields.Length == 0)
        {
            return new ValueTask<bool>(true);
        }

        return RunAsync(_remove, StartOperation<T>(), static (s, token) => s.Self.DeleteFieldsAsync(s.Key, s.Fields, token), (Self: this, Key: redisKey, Fields: fields), false, static removed => removed, _logFailure, token);
    }

    private ValueTask<bool> DeleteFieldsAsync(RedisKey redisKey, string[] fields, CancellationToken token)
    {
        NoteWritten(redisKey);
        return NoteWrittenAfterAsync(redisKey, DeleteFieldsCoreAsync(redisKey, fields, token));
    }

    /// <summary>Every batch takes the write count with its fields: the next write starts another epoch, so no copy that missed the removal, or a part of one that failed, is one write behind it, and a hash left without fields is gone.</summary>
    private async ValueTask<bool> DeleteFieldsCoreAsync(RedisKey redisKey, string[] fields, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var fieldsPerCommand = NamedFieldsPerCommand;
        var pending = new List<Task<long>>((fields.Length + fieldsPerCommand - 1) / fieldsPerCommand);
        for (var start = 0; start < fields.Length; start += fieldsPerCommand)
        {
            var count = Math.Min(fieldsPerCommand, fields.Length - start);
            var chunk = new RedisValue[count + 1];
            for (var i = 0; i < count; i++)
            {
                chunk[i] = fields[start + i];
            }

            chunk[count] = KnownFieldNames.VersionKey;
            pending.Add(Database.HashDeleteAsync(redisKey, chunk, CommandFlags.DemandMaster));
        }

        await Task.WhenAll(pending).ConfigureAwait(false);
        return true;
    }
}
