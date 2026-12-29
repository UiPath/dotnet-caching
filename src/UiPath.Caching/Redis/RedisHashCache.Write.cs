using UiPath.Caching.Policies;

namespace UiPath.Caching.Redis;

internal sealed partial class RedisHashCache
{
    // The arguments of MergeScript before its field and value pairs.
    private const int MergeScriptFixedArguments = 3;

    // KEYS 1 hash. ARGV 1 life in milliseconds, or '' for a hash that does not expire, 2 '1' when the metadata field goes too, 3 '1' when the caller asks whether the hash was there, then field and value pairs.
    // What the transaction of a merge queues, in its order: the fields, the tag and count fields off, the expiry or none. Answers 1 when it asked and found the hash; a user that may not send EXISTS gets 0.
    private const string MergeScript = $"""
        local found = 0
        if ARGV[3] == '1' then found = redis.pcall('EXISTS', KEYS[1]) end
        for i = 4, #ARGV, 1024 do redis.call('HSET', KEYS[1], unpack(ARGV, i, math.min(i + 1023, #ARGV))) end
        if ARGV[2] == '1' then redis.call('HDEL', KEYS[1], '{KnownFieldNames.TagsKey}', '{KnownFieldNames.VersionKey}', '{KnownFieldNames.MetadataKey}')
        else redis.call('HDEL', KEYS[1], '{KnownFieldNames.TagsKey}', '{KnownFieldNames.VersionKey}') end
        if ARGV[1] == '' then redis.call('PERSIST', KEYS[1]) else redis.call('PEXPIRE', KEYS[1], ARGV[1]) end
        return found == 1 and 1 or 0
        """;

    private bool _mergeScriptRefused;

    private static void Release(SerializedPayload[] payloads)
    {
        foreach (var payload in payloads)
        {
            payload.Dispose();
        }
    }

    private static void AddHashWriteConditions(ITransaction transaction, RedisKey redisKey, WriteReport? report, RedisType? held)
    {
        if (held is { } type)
        {
            transaction.AddCondition(type == RedisType.Hash ? Condition.HashLengthGreaterThan(redisKey, 0) : Condition.KeyNotExists(redisKey));
        }

        if (report?.OnlyIfAbsent == true)
        {
            transaction.AddCondition(Condition.KeyNotExists(redisKey));
        }

        if (report?.OnlyIfTagged == true)
        {
            transaction.AddCondition(Condition.HashExists(redisKey, KnownFieldNames.TagsKey));
        }
    }

    /// <summary>For a merge that is asked whether it found a hash, before its fields and beside them.</summary>
    private static void QueueQuestion(IDatabaseAsync queue, HashWrite write)
    {
        if (!write.AsksUncounted)
        {
            return;
        }

        try
        {
            write.Asked = queue.KeyExistsAsync(write.Key, CommandFlags.DemandMaster);
            write.Asked.Forget();
        }
        catch (RedisCommandException)
        {
            // The client's command map has no EXISTS, and nothing was queued: no answer, which proves nothing, and the merge goes on.
        }
    }

    private static void QueueHashWrite(ITransaction transaction, HashWrite write, bool counted, List<Task>? commands)
    {
        var redisKey = write.Key;
        var flags = QueuedFlags(commands);
        if (write.SetOption == HashCacheSetOption.KeyReplace)
        {
            var replaced = transaction.KeyDeleteAsync(redisKey, flags);
            replaced.Forget();
            commands?.Add(replaced);
        }

        QueueQuestion(transaction, write);
        var stored = transaction.HashSetAsync(redisKey, write.Entries, flags);
        stored.Forget();
        commands?.Add(stored);
        if (write.SetOption == HashCacheSetOption.HashReplace)
        {
            // A merge that is not counted ends the epoch, so no copy that missed it is one write behind the next.
            Task cleared = counted
                ? transaction.HashDeleteAsync(redisKey, KnownFieldNames.TagsKey, flags)
                : transaction.HashDeleteAsync(redisKey, [KnownFieldNames.TagsKey, KnownFieldNames.VersionKey], flags);
            cleared.Forget();
            commands?.Add(cleared);
            if (write.DropMetadata)
            {
                var dropped = transaction.HashDeleteAsync(redisKey, KnownFieldNames.MetadataKey, flags);
                dropped.Forget();
                commands?.Add(dropped);
            }
        }
    }

    /// <summary>Whether the replies of a merge tell that it found a hash: the hash had a write count, or the merge asked. A question the server refused, or whose reply was lost, proves nothing.</summary>
    private static async ValueTask<bool> FoundHashAsync(HashWrite write)
    {
        try
        {
            return write.Found
                || (write.Seeded is { } seeded && !await seeded.ConfigureAwait(false))
                || (write.Asked is { } asked && await asked.ConfigureAwait(false));
        }
        catch (Exception)
        {
            return false;
        }
    }

    private ValueTask<bool> SetCountingAsync<T>(CacheKey cacheKey, IDictionary<string, T?> values, HashCacheEntryOptions options, CachePolicy? policy, WriteReport? report, CancellationToken token, SendTrace? trace = null)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        HashFields.ValidateForWrite(values);
        var redisKey = ToRedisKey(cacheKey, token);
        var writer = FormatFor(policy, forWrite: true).Writer;
        var metadataMerge = trace is not null && options.SetOption == HashCacheSetOption.HashReplace && options.Metadata is not null;
        var requested = metadataMerge ? options.Metadata : MetadataRequested(values.Count, options.Metadata);
        var metadata = MetadataToWrite(requested, writer);
        var expiration = GetExpiration(options, policy);
        var setOption = values.Count == 0 && CachesNulls && !metadataMerge ? HashCacheSetOption.KeyReplace : options.SetOption;

        // Everything that can throw runs before the fields and the metadata rent buffers, which SetInnerAsync then owns.
        HashEntry[] entries;
        SerializedPayload[] payloads;
        try
        {
            (entries, payloads) = SerializeFields(values, metadata, writer);
        }
        catch (Exception ex) when (trace is null)
        {
            // A write that is traced reports the failure itself, as one that was not sent.
            return NotSerialized<T>(ex);
        }

        if (requested is not null && metadata is null && setOption == HashCacheSetOption.HashReplace)
        {
            // A replacement too large for one transaction drops the stale metadata field after its chunks, since it is not atomic anyway.
            return entries.Length > _fieldBatchSize
                ? DropMetadataAfterAsync(redisKey, SetInnerAsync<T>(cacheKey, redisKey, entries, payloads, setOption, expiration, token, report, trace: trace), token)
                : SetInnerAsync<T>(cacheKey, redisKey, entries, payloads, setOption, expiration, token, report, dropMetadata: true, trace: trace);
        }

        return SetInnerAsync<T>(cacheKey, redisKey, entries, payloads, setOption, expiration, token, report, trace: trace);
    }

    private ValueTask<bool> SetCoreAsync<T>(CacheKey cacheKey, IDictionary<string, T?> values, DateTimeOffset effective, CachePolicy? policy, CancellationToken token)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        HashFields.ValidateForWrite(values);
        var redisKey = ToRedisKey(cacheKey, token);
        var writer = FormatFor(policy, forWrite: true).Writer;
        HashEntry[] entries;
        SerializedPayload[] payloads;
        try
        {
            (entries, payloads) = SerializeFields(values, metadata: null, writer);
        }
        catch (Exception ex)
        {
            return NotSerialized<T>(ex);
        }

        return SetInnerAsync<T>(cacheKey, redisKey, entries, payloads, HashCacheSetOption.KeyReplace, effective, token);
    }

    /// <summary>As a string write does, a value that cannot be serialized is logged and counted as a failed write, and what is stored stays.</summary>
    private ValueTask<bool> NotSerialized<T>(Exception ex)
    {
        LogRedisHashCacheException(ex);
        StartOperation<T>(nameof(SetAsync)).Track(false);
        return new ValueTask<bool>(false);
    }

    /// <summary>One entry per field, then the metadata entry when there is metadata; the payloads go back once the write has completed.</summary>
    private (HashEntry[] Entries, SerializedPayload[] Payloads) SerializeFields<T>(IDictionary<string, T?> values, IDictionary<string, string?>? metadata, ICacheValueSerializer? writer)
    {
        var count = metadata is null ? values.Count : values.Count + 1;
        var entries = new HashEntry[count];
        var payloads = new SerializedPayload[count];
        var i = 0;
        try
        {
            var format = SerializerMetricsOn && !ValueSerializers.IsEmpty ? ValueSerializers.NameOf(writer) : null;
            foreach (var kv in values)
            {
                (var value, payloads[i]) = SerializeFieldValue(kv.Value, writer);
                entries[i++] = new HashEntry(kv.Key, value);
                if (format is not null)
                {
                    TrackSerializer(Metrics.SerializerWrite, format, MetricCache);
                }
            }
            if (metadata is not null)
            {
                (var value, payloads[i]) = SerializeFieldValue(metadata, writer);
                entries[i] = new HashEntry(KnownFieldNames.MetadataKey, value);
            }
        }
        catch
        {
            Release(payloads);
            throw;
        }
        return (entries, payloads);
    }

    /// <summary>Borrowed memory is safe here because every write awaits its command and the connection copies the value while writing it; pooled memory goes back only then.</summary>
    private (RedisValue Value, SerializedPayload Payload) SerializeFieldValue<T>(T? value, ICacheValueSerializer? writer)
    {
        if (CachesNulls && IsDefault(value))
        {
            return (RedisValue.EmptyString, default);
        }
        if (writer is not null)
        {
            var headered = SerializedPayload.Serialize(writer, ValueSerializers.FormatIdsOf(writer).Span, value!);
            return (headered.Memory, headered);
        }
        if (_memorySerializer is { } memory)
        {
            var payload = SerializedPayload.Serialize(memory, value);
            return (payload.Memory, payload);
        }
        return (_serializer.Serialize(value), default);
    }

    /// <summary>Owns <paramref name="payloads"/>: they go back to the pool on every exit, including one before the command starts.</summary>
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<bool> SetInnerAsync<T>(CacheKey cacheKey, RedisKey redisKey, HashEntry[] hashEntries, SerializedPayload[] payloads, HashCacheSetOption setOption, DateTimeOffset expiration, CancellationToken token, WriteReport? report = null, bool dropMetadata = false, SendTrace? trace = null)
    {
        try
        {
            var now = Clock.GetUtcNow();
            var ret = false;
            if (token.IsCancellationRequested || !IsConnected)
            {
                token.ThrowIfCancellationRequested();
                return ret;
            }

            if (_auditLargeValues && expiration >= now)
            {
                AuditKeySize(Logged(cacheKey, redisKey, typeof(T)), hashEntries);
            }

            if (hashEntries.Length == 0 && expiration >= now && CachesNulls)
            {
                hashEntries = EmptyMarkerEntries();
                setOption = HashCacheSetOption.KeyReplace;
            }

            // A chunked write is counted after its chunks land, not with them, so peers never get its fields.
            if (hashEntries.Length <= _fieldBatchSize)
            {
                report?.Capture(hashEntries, setOption);
            }

            NoteWritten(redisKey);
            var operation = StartOperation<T>(nameof(SetAsync));
            try
            {
                ret = await WriteAsync(redisKey, hashEntries, setOption, expiration, now, report, dropMetadata, token, trace).ConfigureAwait(false);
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
        finally
        {
            Release(payloads);
        }
    }

    /// <summary>A replacement needs a staging key on the key's slot; a merge always can.</summary>
    private bool TryChunkedWriteKeys(RedisKey redisKey, HashCacheSetOption setOption, out RedisKey staging)
    {
        staging = default;
        if (setOption == HashCacheSetOption.HashReplace)
        {
            return true;
        }

        var text = redisKey.ToString();
        var suffix = ":stage:" + Guid.NewGuid().ToString("N");
        if (RedisHashTag.HasValidTag(text))
        {
            staging = text + suffix;
        }
        else if (text.Length > 0 && RedisHashTag.ContainsNoBraces(text))
        {
            staging = "{" + text + "}" + suffix;
        }
        else
        {
            return false;
        }

        return SameSlot(redisKey, staging, _logger);
    }

    private ValueTask<bool> WriteAsync(RedisKey redisKey, HashEntry[] hashEntries, HashCacheSetOption setOption, DateTimeOffset expiration, DateTimeOffset now, WriteReport? report, bool dropMetadata, CancellationToken token, SendTrace? trace = null)
    {
        if (trace is not null && setOption == HashCacheSetOption.HashReplace && expiration <= now)
        {
            return new ValueTask<bool>(false);
        }

        var absent = report?.OnlyIfAbsent == true;
        if (expiration < now || (hashEntries.Length == 0 && !dropMetadata))
        {
            // A fill of an absent key mutates nothing it did not find absent: a hash a peer stored while its generator ran stays.
            return absent || report?.OnlyIfTagged == true ? new ValueTask<bool>(false) : DeleteKeyAsync(redisKey, token, trace);
        }

        // Written to a staging key and renamed under the key, so a hash that appeared meanwhile is never merged into.
        var chunkOption = absent ? HashCacheSetOption.KeyReplace : setOption;
        if (hashEntries.Length > _fieldBatchSize && TryChunkedWriteKeys(redisKey, chunkOption, out var staging))
        {
            return WriteInChunksConnectedAsync(redisKey, staging, hashEntries, chunkOption, expiration, report, trace, token);
        }

        return WriteInTransactionAsync(redisKey, hashEntries, setOption, expiration, report, dropMetadata, token, trace);
    }

    private async ValueTask<bool> WriteInChunksConnectedAsync(RedisKey redisKey, RedisKey staging, HashEntry[] hashEntries, HashCacheSetOption chunkOption, DateTimeOffset expiration, WriteReport? report, SendTrace? trace, CancellationToken token)
    {
        await EnsureConnectedAsync(_atMostOnceWrite, token).ConfigureAwait(false);
        return await WriteFor(report, chunkOption).ExecuteAsync(static (s, token) => s.Self.WriteInChunksAsync(s.Key, s.Staging, s.Entries, s.Option, s.Expiration, s.Report, token, s.Trace), (Self: this, Key: redisKey, Staging: staging, Entries: hashEntries, Option: chunkOption, Expiration: expiration, Report: report, Trace: trace), default, token).ConfigureAwait(false);
    }

    /// <summary>The pipeline of a hash write. Only a whole replacement with no condition leaves the same hash when it runs twice. One that counts itself in the version field would count twice, a conditional one would answer for its own first run, and a merge would bring back, with its fields alone, a hash a peer removed since.</summary>
    private IResiliencePipeline WriteFor(WriteReport? report, HashCacheSetOption setOption) =>
        setOption == HashCacheSetOption.HashReplace || report is { Counts: true } or { OnlyIfAbsent: true } or { OnlyIfTagged: true } ? _atMostOnceWrite : _write;

    private ValueTask<bool> DeleteKeyAsync(RedisKey redisKey, CancellationToken token, SendTrace? trace = null) =>
        _remove.ExecuteAsync(
            static (s, token) =>
            {
                token.ThrowIfCancellationRequested();
                return s.Self.DeleteOnceAsync(s.Key, s.Trace);
            },
            (Self: this, Key: redisKey, Trace: trace),
            default,
            token);

    /// <summary>True once Redis answered: a key that was not there is gone as well.</summary>
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<bool> DeleteOnceAsync(RedisKey redisKey, SendTrace? trace)
    {
        trace?.MarkSent();
        await Database.KeyDeleteAsync(redisKey, CommandFlags.DemandMaster).ConfigureAwait(false);
        trace?.MarkAnswered(true);
        return true;
    }

    /// <summary>A traced merge acts on an absent key or on a hash and on nothing else: a string would take the expiry of the write although its fields are refused. The type is read and held by a condition of the same transaction, so a key that changes type in between aborts it and the type is read again.</summary>
    private ValueTask<bool> WriteInTransactionAsync(RedisKey redisKey, HashEntry[] hashEntries, HashCacheSetOption setOption, DateTimeOffset expiration, WriteReport? report, bool dropMetadata, CancellationToken token, SendTrace? trace = null)
    {
        if (trace is null || setOption != HashCacheSetOption.HashReplace || report?.OnlyIfAbsent == true)
        {
            return WriteInTransactionOnceAsync(redisKey, hashEntries, setOption, expiration, report, dropMetadata, trace, held: null, token: token);
        }

        return WriteInTransactionRetryAsync(redisKey, hashEntries, setOption, expiration, report, dropMetadata, trace, token);
    }

    private async ValueTask<bool> WriteInTransactionRetryAsync(RedisKey redisKey, HashEntry[] hashEntries, HashCacheSetOption setOption, DateTimeOffset expiration, WriteReport? report, bool dropMetadata, SendTrace trace, CancellationToken token)
    {
        var attempt = 0;
        while (true)
        {
            await EnsureConnectedAsync(_atMostOnceWrite, token).ConfigureAwait(false);
            var type = await Database.KeyTypeAsync(redisKey, CommandFlags.DemandMaster).ConfigureAwait(false);
            if (expiration <= Clock.GetUtcNow())
            {
                return false;
            }

            if (type is not (RedisType.None or RedisType.Hash))
            {
                // Nothing was queued: the key is as it was.
                trace.MarkSent();
                trace.MarkAnswered(false);
                return false;
            }

            var committed = await WriteInTransactionOnceAsync(redisKey, hashEntries, setOption, expiration, report, dropMetadata, trace, held: type, token: token).ConfigureAwait(false);
            if (committed || attempt >= 2 || !trace.HasSend)
            {
                // With no send the pipeline gave the call up, as an open breaker does, or the life ran out: the key did not change type under it.
                return committed;
            }

            attempt++;
        }
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<bool> WriteInTransactionOnceAsync(RedisKey redisKey, HashEntry[] hashEntries, HashCacheSetOption setOption, DateTimeOffset expiration, WriteReport? report, bool dropMetadata, SendTrace? trace, RedisType? held, CancellationToken token)
    {
        await EnsureConnectedAsync(_atMostOnceWrite, token).ConfigureAwait(false);
        var write = HashWrite.Pool.Rent();
        try
        {
            write.Start(this, redisKey, hashEntries, setOption, expiration, report, dropMetadata, trace, held);
            var committed = await WriteFor(report, setOption).ExecuteAsync(static (write, token) => write.Cache.WriteOnceAsync(write, token), write, false, token).ConfigureAwait(false);
            if (!committed && write.NoTag is { WasSatisfied: false } && write.Hash is { WasSatisfied: true })
            {
                report!.Tagged = true;
            }

            if (write.Lapsed || !write.Ran)
            {
                // Nothing was sent, by a life that ran out or by a pipeline that gave the call up, as an open breaker does: the key is as it was, and a fill found nothing held.
                return false;
            }

            await RecordCommitAsync(committed, report, write).ConfigureAwait(false);
            return committed;
        }
        finally
        {
            write.Clear();
            HashWrite.Pool.Return(write);
        }
    }

    /// <summary>One attempt of a hash write. StackExchange.Redis runs a transaction once, and executing the same one again sends nothing and answers true, so each attempt builds its own; the entries were serialized once, before the pipeline. An attempt whose life left is under 1 ms sends nothing and answers false.</summary>
    private ValueTask<bool> WriteOnceAsync(HashWrite write, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        write.Ran = true;
        write.NoTag = null;
        write.Hash = null;
        write.ForgetReplies();
        var expires = write.Expiration != DateTimeOffset.MaxValue;
        var left = expires ? write.Expiration - Clock.GetUtcNow() : TimeSpan.Zero;
        write.Lapsed = expires && !RedisUtils.Sendable(left);
        if (write.Lapsed)
        {
            return new ValueTask<bool>(false);
        }

        if (_scriptedMerges && write.IsUnconditionalMerge && !Volatile.Read(ref _mergeScriptRefused))
        {
            return MergeByScriptAsync(write, expires, left, token);
        }

        if (_pipelinedMerges && expires && write.IsPlainMerge)
        {
            return MergeInPipelineAsync(write, left, token);
        }

        return WriteInOneTransactionAsync(write, expires, left, token);
    }

    /// <summary>The fields, the reserved fields a merge ends and the expiry as one script (<c>ScriptedHashMerges</c>): what the transaction of the merge applies, as atomic, in one command in place of five. A server that refuses the script for good sends this attempt, and every later merge, as the transaction; the fields a script wrote before a command of it was refused are the same ones.</summary>
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<bool> MergeByScriptAsync(HashWrite write, bool expires, TimeSpan left, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var entries = write.Entries;
        var arguments = new RedisValue[MergeScriptFixedArguments + (entries.Length * 2)];
        arguments[0] = expires ? RedisUtils.ScriptMilliseconds(left) : RedisValue.EmptyString;
        arguments[1] = write.DropMetadata ? 1 : 0;
        arguments[2] = write.AsksUncounted ? 1 : 0;
        for (var i = 0; i < entries.Length; i++)
        {
            arguments[MergeScriptFixedArguments + (i * 2)] = entries[i].Name;
            arguments[MergeScriptFixedArguments + (i * 2) + 1] = entries[i].Value;
        }

        try
        {
            var found = await Database.ScriptEvaluateAsync(MergeScript, [write.Key], arguments, CommandFlags.DemandMaster).ConfigureAwait(false);
            write.Found = write.AsksUncounted && (long)found == 1;
            return true;
        }
        catch (Exception ex) when (RedisUtils.RefusesScript(ex))
        {
            Volatile.Write(ref _mergeScriptRefused, true);
            LogMergeScriptRefused(ex);
        }

        return await WriteInOneTransactionAsync(write, expires, left, token).ConfigureAwait(false);
    }

    private ValueTask<bool> WriteInOneTransactionAsync(HashWrite write, bool expires, TimeSpan left, CancellationToken token)
    {
        var transaction = Database.CreateTransaction();
        AddHashWriteConditions(transaction, write.Key, write.Report, write.Held);
        (write.NoTag, write.Hash) = write.Report?.WatchWinner(transaction, write.Key) ?? default;

        List<Task>? commands = null;
        if (write.Trace is not null)
        {
            var capacity = write.SetOption == HashCacheSetOption.HashReplace && write.DropMetadata ? 4 : 3;
            commands = [with(capacity)];
        }

        var counted = write.Report is { Counts: true };
        QueueHashWrite(transaction, write, counted, commands);
        if (counted)
        {
            write.Seeded = transaction.HashSetAsync(write.Key, KnownFieldNames.VersionKey, HashVersion.NewEpochSeed(), When.NotExists, CommandFlags.DemandMaster);
            write.Seeded.Forget();
            write.Counted = transaction.HashIncrementAsync(write.Key, KnownFieldNames.VersionKey, 1, CommandFlags.DemandMaster);
            write.Counted.Forget();
        }

        if (expires || write.SetOption == HashCacheSetOption.HashReplace)
        {
            // A HashReplace keeps the key, and so would a TTL an earlier write gave it: it persists. A traced write is answered by its expiry command too.
            QueueExpirationUpdate(transaction, write.Key, expires ? left : null, commands);
        }

        return write.Trace is null ? ExecuteUntracedAsync(transaction, token) : ExecuteTracedAsync(transaction, write.Trace, commands!, token);
    }

    /// <summary>The fields and the expiry as two commands of one pipeline (<c>PipelinedHashMerges</c>), with no transaction around them and the tag field left as it is. The batch keeps the two together on the wire. A refused field write fails the call; its expiry was sent with it, as the transaction sends it.</summary>
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<bool> MergeInPipelineAsync(HashWrite write, TimeSpan left, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var batch = Database.CreateBatch();
        QueueQuestion(batch, write);
        var stored = batch.HashSetAsync(write.Key, write.Entries, CommandFlags.DemandMaster);
        var expiring = batch.KeyExpireAsync(write.Key, left, CommandFlags.DemandMaster);
        batch.Execute();
        Exception? notExpiring = null;
        bool expires;
        try
        {
            expires = await expiring.ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            notExpiring = ex;
            expires = !RedisUtils.NeverRan(ex);
        }

        // The failure of the fields says whether the merge may be sent again, unless the hash has the new expiry or may have it.
        try
        {
            await stored.ConfigureAwait(false);
        }
        catch (Exception ex) when (expires && RedisUtils.NeverRan(ex))
        {
            throw RedisUtils.AppliedInPart(ex);
        }

        if (notExpiring is not null)
        {
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(RedisUtils.AppliedInPart(notExpiring));
        }

        return true;
    }

    private async ValueTask RecordCommitAsync(bool committed, WriteReport? report, HashWrite write)
    {
        if (!committed && report?.OnlyIfAbsent == true)
        {
            // Its condition failed: the key is held.
            report.Existed = true;
        }
        else if (!committed)
        {
            LogRedisTransactionFailed();
        }
        else if (report is not null)
        {
            report.Version = write.Counted is { } counted ? await VersionOrUncountedAsync(counted).ConfigureAwait(false) : 0;
            report.Existed = write.IsReportedMerge && await FoundHashAsync(write).ConfigureAwait(false);
        }
    }

    /// <summary>Zero when the key is gone: counting would make a key of the count alone, with no lifetime. Zero too when the count cannot be made: the chunks it follows have landed.</summary>
    private async Task<long> CountWriteAsync(RedisKey redisKey)
    {
        try
        {
            var transaction = Database.CreateTransaction();
            transaction.AddCondition(Condition.KeyExists(redisKey));
            transaction.HashSetAsync(redisKey, KnownFieldNames.VersionKey, HashVersion.NewEpochSeed(), When.NotExists, CommandFlags.DemandMaster).Forget();
            var counted = transaction.HashIncrementAsync(redisKey, KnownFieldNames.VersionKey, 1, CommandFlags.DemandMaster);
            counted.Forget();
            return await transaction.ExecuteAsync(CommandFlags.DemandMaster).ConfigureAwait(false) ? await VersionOrUncountedAsync(counted).ConfigureAwait(false) : 0;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            LogVersionNotCounted(ex);
            return 0;
        }
    }

    /// <summary>Zero, an uncounted write that peers drop on, when the count refuses to move: it stops at the 64-bit maximum while the write beside it still lands.</summary>
    private async Task<long> VersionOrUncountedAsync(Task<long> counted)
    {
        try
        {
            return await counted.ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            LogVersionNotCounted(ex);
            return 0;
        }
    }

    /// <summary>What each attempt of a hash write needs to build its transaction, and what the attempt that ran last queued. Rented from <see cref="Pool"/> for one call.</summary>
    private sealed class HashWrite
    {
        public static readonly AttemptPool<HashWrite> Pool = new();

        public RedisHashCache Cache { get; private set; } = null!;

        public RedisKey Key { get; private set; }

        public HashEntry[] Entries { get; private set; } = [];

        public HashCacheSetOption SetOption { get; private set; }

        public DateTimeOffset Expiration { get; private set; }

        public WriteReport? Report { get; private set; }

        public bool DropMetadata { get; private set; }

        public SendTrace? Trace { get; private set; }

        public RedisType? Held { get; private set; }

        /// <summary>A merge whose caller asks whether it found a hash.</summary>
        public bool IsReportedMerge => SetOption == HashCacheSetOption.HashReplace && Report is { OnlyIfAbsent: false, OnlyIfTagged: false };

        /// <summary>An <see cref="IsReportedMerge"/> with no write count to tell it.</summary>
        public bool AsksUncounted => IsReportedMerge && Report is { Counts: false };

        /// <summary>A merge that asks the server for nothing but the write, and at most whether it found a hash: no count, no trace and no type held.</summary>
        public bool IsUnconditionalMerge => SetOption == HashCacheSetOption.HashReplace && (Report is null || AsksUncounted) && Trace is null && Held is null;

        /// <summary>An <see cref="IsUnconditionalMerge"/> with no metadata to drop.</summary>
        public bool IsPlainMerge => IsUnconditionalMerge && !DropMetadata;

        public ConditionResult? NoTag { get; set; }

        public ConditionResult? Hash { get; set; }

        public Task<long>? Counted { get; set; }

        /// <summary>The reply that a count was put into the hash; false when it had one.</summary>
        public Task<bool>? Seeded { get; set; }

        /// <summary>The reply to the question of an <see cref="AsksUncounted"/> merge, whether the key was there.</summary>
        public Task<bool>? Asked { get; set; }

        /// <summary>The script of an <see cref="AsksUncounted"/> merge found the hash.</summary>
        public bool Found { get; set; }

        /// <summary>The attempt that ran last sent nothing: the life left was under 1 ms.</summary>
        public bool Lapsed { get; set; }

        /// <summary>An attempt started. False after the call, the pipeline gave it up without one.</summary>
        public bool Ran { get; set; }

        public void Start(RedisHashCache cache, RedisKey key, HashEntry[] entries, HashCacheSetOption setOption, DateTimeOffset expiration, WriteReport? report, bool dropMetadata, SendTrace? trace, RedisType? held)
        {
            Cache = cache;
            Key = key;
            Entries = entries;
            SetOption = setOption;
            Expiration = expiration;
            Report = report;
            DropMetadata = dropMetadata;
            Trace = trace;
            Held = held;
        }

        /// <summary>Drops every reference, so a pooled holder keeps nothing of the call alive.</summary>
        public void Clear()
        {
            Start(null!, default, [], default, default, null, false, null, null);
            NoTag = null;
            Hash = null;
            ForgetReplies();
            Lapsed = false;
            Ran = false;
        }

        public void ForgetReplies()
        {
            Counted = null;
            Seeded = null;
            Asked = null;
            Found = false;
        }
    }
}
