namespace UiPath.Caching.Redis;

internal sealed partial class RedisHashCache
{
    private async ValueTask<bool> SetMetadataCoreAsync<T>(CacheKey cacheKey, IDictionary<string, string?> metadata, ICacheValueSerializer? writer, CancellationToken token)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var redisKey = ToRedisKey(cacheKey, token);
        NoteWritten(redisKey);
        var ret = false;
        var operation = StartOperation<T>(nameof(SetMetadataAsync));
        try
        {
            var keyExists = await _read.ExecuteAsync(static (s, token) =>
            {
                token.ThrowIfCancellationRequested();
                return s.Self.Database.KeyExistsAsync(s.Key, s.Self.ReadFlagsFor(s.Key)).AsValueTask();
            },
            (Self: this, Key: redisKey),
            default,
            token).ConfigureAwait(false);
            if (keyExists)
            {
                // Not repeated once it may have run: that would undo the metadata a peer wrote since or, after a peer's removal, leave a hash of the metadata alone, with no TTL.
                if (metadata.Count > 0)
                {
                    var (metadataValue, payload) = SerializeFieldValue(metadata, writer);
                    if (_auditLargeValues)
                    {
                        AuditKeySize(Logged(cacheKey, redisKey, typeof(T)), KnownFieldNames.MetadataKey, metadataValue);
                    }

                    using (payload)
                    {
                        if (CachesNulls)
                        {
                            ret = await _atMostOnceWrite.ExecuteAsync(static async (s, token) =>
                            {
                                token.ThrowIfCancellationRequested();
                                var transaction = s.Self.Database.CreateTransaction();
                                transaction.AddCondition(Condition.KeyExists(s.Key));
                                transaction.HashSetAsync(s.Key, KnownFieldNames.MetadataKey, s.MetadataValue, When.Always, CommandFlags.DemandMaster).Forget();
                                return await transaction.ExecuteAsync(CommandFlags.DemandMaster).ConfigureAwait(false);
                            },
                            (Self: this, Key: redisKey, MetadataValue: metadataValue),
                            default,
                            token).ConfigureAwait(false);
                        }
                        else
                        {
                            ret = await _atMostOnceWrite.ExecuteAsync(static async (s, token) =>
                            {
                                token.ThrowIfCancellationRequested();
                                await s.Self.Database.HashSetAsync(s.Key, KnownFieldNames.MetadataKey, s.MetadataValue, When.Always, CommandFlags.DemandMaster).ConfigureAwait(false);
                                return true;
                            },
                            (Self: this, Key: redisKey, MetadataValue: metadataValue),
                            default,
                            token).ConfigureAwait(false);
                        }
                    }
                }
                else if (CachesNulls)
                {
                    ret = await _atMostOnceWrite.ExecuteAsync(static async (s, token) =>
                    {
                        token.ThrowIfCancellationRequested();
                        var transaction = s.Self.Database.CreateTransaction();
                        transaction.AddCondition(Condition.KeyExists(s.Key));
                        transaction.HashSetAsync(s.Key, KnownFieldNames.MetadataKey, RedisValue.EmptyString, When.Always, CommandFlags.DemandMaster).Forget();
                        return await transaction.ExecuteAsync(CommandFlags.DemandMaster).ConfigureAwait(false);
                    },
                    (Self: this, Key: redisKey),
                    default,
                    token).ConfigureAwait(false);
                }
                else
                {
                   ret = await _atMostOnceRemove.ExecuteAsync(static (s, token) =>
                   {
                       token.ThrowIfCancellationRequested();
                       return s.Self.Database.HashDeleteAsync(s.Key, KnownFieldNames.MetadataKey, CommandFlags.DemandMaster).AsValueTask();
                   },
                   (Self: this, Key: redisKey),
                   default,
                   token).ConfigureAwait(false);
                }
            }
            operation.Stop();

        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            operation.Cancel();
            throw;
        }
        catch (Exception ex)
        {
            operation.Stop();
            LogRedisHashCacheException(ex);
        }
        finally
        {
            NoteWritten(redisKey);
            operation.Track(ret);
        }

        return ret;
    }

    /// <summary>Deletes the metadata field an earlier write left, after a chunked write: a replacement too large for one command is not atomic anyway.</summary>
    private async ValueTask<bool> DropMetadataAfterAsync(RedisKey redisKey, ValueTask<bool> write, CancellationToken token)
    {
        if (!await write.ConfigureAwait(false))
        {
            return false;
        }

        var dropped = false;
        try
        {
            dropped = await _atMostOnceRemove.ExecuteAsync(static async (s, token) =>
            {
                token.ThrowIfCancellationRequested();
                await s.Self.Database.HashDeleteAsync(s.Key, KnownFieldNames.MetadataKey, CommandFlags.DemandMaster).ConfigureAwait(false);
                return true;
            },
            (Self: this, Key: redisKey),
            default,
            token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogRedisHashCacheException(ex);
        }
        finally
        {
            NoteWritten(redisKey);
        }

        return dropped;
    }

    /// <summary>The metadata a refresh writes, serialized once; the caller disposes it once the call ends, since the client may still be writing an attempt that failed.</summary>
    private MetadataWrite SerializeMetadataWrite(LoggedKey logged, IDictionary<string, string?>? metadata, ICacheValueSerializer? writer)
    {
        metadata = MetadataToWrite(metadata, writer);
        if (metadata is null)
        {
            return default;
        }

        var (value, payload) = SerializeFieldValue(metadata, writer);
        if (_auditLargeValues)
        {
            AuditKeySize(logged, KnownFieldNames.MetadataKey, value);
        }

        return new MetadataWrite(true, value, payload);
    }

    /// <summary>Queues the metadata of <paramref name="write"/>: its value, or, with none, the empty marker when nulls are cached and the removal of the field otherwise.</summary>
    private void QueueMetadataWrite(ITransaction transaction, RedisKey redisKey, in MetadataWrite write, List<Task>? commands)
    {
        if (write.Present)
        {
            if (CachesNulls)
            {
                transaction.AddCondition(Condition.KeyExists(redisKey));
            }

            var set = transaction.HashSetAsync(redisKey, [new HashEntry(KnownFieldNames.MetadataKey, write.Value)], QueuedFlags(commands));
            set.Forget();
            commands?.Add(set);
            return;
        }

        if (CachesNulls)
        {
            transaction.AddCondition(Condition.KeyExists(redisKey));
            var marker = transaction.HashSetAsync(redisKey, EmptyMarkerEntries(), QueuedFlags(commands));
            marker.Forget();
            commands?.Add(marker);
            return;
        }

        var drop = transaction.HashDeleteAsync(redisKey, new RedisValue(KnownFieldNames.MetadataKey), QueuedFlags(commands));
        drop.Forget();
        commands?.Add(drop);
    }

    /// <summary>The metadata a write asks to store: none for an empty hash unless nulls are cached, which keeps the empty hash as its metadata.</summary>
    private IDictionary<string, string?>? MetadataRequested(int valueCount, IDictionary<string, string?>? metadata) =>
        valueCount > 0 || CachesNulls ? metadata : null;

    /// <summary>With a non-JSON serializer the metadata field is left out when it is empty and nulls are not cached, so the hash reads back with none; the JSON default keeps writing it as it always has.</summary>
    private IDictionary<string, string?>? MetadataToWrite(IDictionary<string, string?>? metadata, ICacheValueSerializer? writer) =>
        writer is not null && !CachesNulls && metadata is { Count: 0 } ? null : metadata;

    /// <summary>A serialized metadata value; <see cref="Present"/> is false when there is none to write.</summary>
    private readonly record struct MetadataWrite(bool Present, RedisValue Value, SerializedPayload Payload) : IDisposable
    {
        public void Dispose() => Payload.Dispose();
    }
}
