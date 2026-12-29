namespace UiPath.Caching.Redis;

internal sealed partial class RedisHashCache
{
    // A finite staging key already has its final expiration. Return the winner's tag status in the same call as publication.
    private const string PublishRoutedFillScript = """
        local t = redis.call('TYPE', KEYS[2])['ok']
        if t == 'none' then
            redis.call('RENAME', KEYS[1], KEYS[2])
            return 1
        end
        if t == 'hash' and redis.call('HEXISTS', KEYS[2], ARGV[1]) == 1 then return 2 end
        return 0
        """;

    /// <summary>The write count too, counted or not: a merge that fails halfway then leaves no count that a copy without its fields could match.</summary>
    private static readonly RedisValue[] ClearedByChunk = [KnownFieldNames.TagsKey, KnownFieldNames.VersionKey];

    private int _publishRoutedFillScriptRefused;

    /// <summary>Throws a transaction's own failure, not the cancellation of what it queued.</summary>
    private static async Task CommitAsync(ITransaction transaction, string what, RedisKey key, Task first, Task second, Task? third = null)
    {
        bool committed;
        try
        {
            committed = await transaction.ExecuteAsync(CommandFlags.DemandMaster).ConfigureAwait(false);
        }
        catch
        {
            first.Forget();
            second.Forget();
            third?.Forget();
            throw;
        }

        if (!committed)
        {
            first.Forget();
            second.Forget();
            third?.Forget();
            throw new RedisException($"{what} of {key} did not commit.");
        }

        try
        {
            await ObserveAllAsync(third is null ? [first, second] : [first, second, third]).ConfigureAwait(false);
        }
        catch (Exception ex) when (RedisUtils.NeverRan(ex))
        {
            // The transaction ran, so the commands beside the refused one applied.
            throw RedisUtils.AppliedInPart(ex);
        }
    }

    private static async Task SettleAsync(List<Task> pending)
    {
        foreach (var task in pending)
        {
            try
            {
                await task.ConfigureAwait(false);
            }
            catch
            {
                // Observed; the caller rethrows its own.
            }
        }
    }

    /// <summary>Whether a chunk landed or may have. Every chunk has ended.</summary>
    private static bool MayHaveLanded(List<Task> chunks) =>
        chunks.Exists(static chunk => !chunk.IsFaulted || !RedisUtils.NeverRan(chunk.Exception.InnerException!));

    /// <summary>Awaits every task and rethrows the first failure.</summary>
    private static async Task ObserveAllAsync(List<Task> pending)
    {
        Exception? first = null;
        foreach (var task in pending)
        {
            try
            {
                await task.ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                first ??= ex;
            }
        }

        if (first is not null)
        {
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(first);
        }
    }

    /// <summary>A merge is not atomic across chunks; a replacement fills a staging key and renames it over the key.</summary>
    private async ValueTask<bool> WriteInChunksAsync(RedisKey redisKey, RedisKey staging, HashEntry[] entries, HashCacheSetOption setOption, DateTimeOffset expiration, WriteReport? report, CancellationToken token, SendTrace? trace = null)
    {
        token.ThrowIfCancellationRequested();
        trace?.MarkSent();
        var target = setOption == HashCacheSetOption.HashReplace ? redisKey : staging;
        var pending = new List<Task>((entries.Length / _fieldBatchSize) + 1);
        try
        {
            if (!await WriteChunkSetAsync(target, entries, setOption, expiration, report, trace, pending).ConfigureAwait(false))
            {
                return false;
            }

            await ObserveAllAsync(pending).ConfigureAwait(false);
            if (report is { Counts: true })
            {
                // Apart from the chunks, which are not atomic as a whole; the write reads as unversioned if the key is already gone.
                var version = await CountWriteAsync(target).ConfigureAwait(false);

                // Other writes can come between a merge's chunks and its count, so the number does not tell its place among them. A replacement is counted before it takes the key's place.
                report.Version = setOption == HashCacheSetOption.HashReplace ? 0 : version;
            }

            if (setOption == HashCacheSetOption.KeyReplace)
            {
                return await PublishStagedAsync(redisKey, staging, expiration, report, trace).ConfigureAwait(false);
            }

            trace?.MarkAnswered(true);
            return true;
        }
        catch (Exception ex)
        {
            // A chunk still in flight reads the caller's buffers, which are released once this returns.
            await SettleAsync(pending).ConfigureAwait(false);
            DropReplacementStaging(staging, setOption);
            if (setOption == HashCacheSetOption.HashReplace && MayHaveLanded(pending) && RedisUtils.NeverRan(ex))
            {
                throw RedisUtils.AppliedInPart(ex);
            }

            throw;
        }
    }

    /// <summary>Renames the staging key over the key; true when the replacement is the key's value now.</summary>
    private async ValueTask<bool> PublishStagedAsync(RedisKey redisKey, RedisKey staging, DateTimeOffset expiration, WriteReport? report, SendTrace? trace)
    {
        if (OnStaged is { } staged)
        {
            await staged(Database, staging).ConfigureAwait(false);
        }

        try
        {
            if (report is { OnlyIfAbsent: true } or { OnlyIfTagged: true })
            {
                if (!await RenameForFillAsync(staging, redisKey, expiration, report).ConfigureAwait(false))
                {
                    report.Existed = report.OnlyIfAbsent;
                    DropStaging(staging);
                    trace?.MarkAnswered(false);
                    return false;
                }
            }
            else
            {
                await RenameOverAsync(staging, redisKey, expiration).ConfigureAwait(false);
            }
        }
        catch (Exception renameFailed) when (expiration < Clock.GetUtcNow())
        {
            // A fill of an absent key must not delete what is held, so its expired replacement is only dropped.
            if (report is { OnlyIfAbsent: true } or { OnlyIfTagged: true })
            {
                return false;
            }

            var deleted = await DeleteExpiredReplacementAsync(redisKey, renameFailed).ConfigureAwait(false);

            // For a traced write, a cleanup that finds nothing to delete proves nothing: the rename may have applied and its replacement expired since, so the write stays unanswered, and unknown, unless the cleanup itself removed the key.
            if (deleted)
            {
                trace?.MarkAnswered(true);
            }

            // The key is gone either way, which is what an expired write answers.
            return deleted || trace is null;
        }

        trace?.MarkAnswered(true);
        return true;
    }

    private ValueTask<bool> WriteChunkSetAsync(RedisKey target, HashEntry[] entries, HashCacheSetOption setOption, DateTimeOffset expiration, WriteReport? report, SendTrace? trace, List<Task> pending)
    {
        if (trace is null || setOption != HashCacheSetOption.HashReplace || report?.OnlyIfAbsent == true)
        {
            QueueChunks(target, entries, setOption, expiration, pending);
            return new ValueTask<bool>(true);
        }

        return MergeChunksInTurnAsync(target, entries, expiration, trace);
    }

    /// <summary>A traced merge acts on an absent key or a hash only, which each chunk checks in the step that writes it; one after the other, so that a refusal says whether an earlier chunk landed.</summary>
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<bool> MergeChunksInTurnAsync(RedisKey target, HashEntry[] entries, DateTimeOffset expiration, SendTrace trace)
    {
        var index = 0;
        for (var start = 0; start < entries.Length; start += _fieldBatchSize, index++)
        {
            if (OnChunk is { } hook)
            {
                await hook(index).ConfigureAwait(false);
            }

            try
            {
                if (expiration <= Clock.GetUtcNow() || !await WriteGuardedChunkAsync(target, entries.AsSpan(start, Math.Min(_fieldBatchSize, entries.Length - start)).ToArray(), expiration).ConfigureAwait(false))
                {
                    if (index == 0)
                    {
                        trace.MarkAnswered(false);
                    }

                    return false;
                }
            }
            catch (HashTypeRefusedException) when (index == 0)
            {
                // The first chunk was refused, so nothing was applied.
                trace.MarkAnswered(false);
                return false;
            }
            catch (Exception ex) when (index > 0 && RedisUtils.NeverRan(ex))
            {
                throw RedisUtils.AppliedInPart(ex);
            }
        }

        return true;
    }

    private void QueueChunks(in RedisKey target, HashEntry[] entries, HashCacheSetOption setOption, DateTimeOffset expiration, List<Task> pending)
    {
        // Any chunk can create the key after an earlier chunk failed or its deadline passed.
        for (var start = 0; start < entries.Length; start += _fieldBatchSize)
        {
            pending.Add(WriteWithLifetimeAsync(target, entries.AsSpan(start, Math.Min(_fieldBatchSize, entries.Length - start)).ToArray(), setOption, expiration));
        }
    }

    private void DropReplacementStaging(in RedisKey staging, HashCacheSetOption setOption)
    {
        if (setOption == HashCacheSetOption.KeyReplace)
        {
            DropStaging(staging);
        }
    }

    // The replacement expired before it took the key's place, its staging key with it: as an expired write does, it leaves the key gone.
    private async Task<bool> DeleteExpiredReplacementAsync(RedisKey redisKey, Exception renameFailed)
    {
        // A staging key that expired with its deadline is the expected cause; a timeout or a lost connection is not.
        if (renameFailed is RedisServerException && renameFailed.Message.Contains("no such key", StringComparison.OrdinalIgnoreCase))
        {
            LogExpiredReplacement(renameFailed);
        }
        else
        {
            LogExpiredReplacementRenameFailed(renameFailed);
        }

        try
        {
            return await Database.KeyDeleteAsync(redisKey, CommandFlags.DemandMaster).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            LogRedisHashCacheException(ex);
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(renameFailed);
            throw;
        }
    }

    // The cleanup must not replace the failure that caused it.
    private void DropStaging(RedisKey staging)
    {
        try
        {
            Database.KeyDeleteAsync(staging, CommandFlags.DemandMaster | CommandFlags.FireAndForget).Forget();
        }
        catch (Exception ex)
        {
            LogRedisHashCacheException(ex);
        }
    }

    /// <summary>A hash with no expiry drops the staging key's orphan lifetime in the same transaction.</summary>
    private async Task RenameOverAsync(RedisKey staging, RedisKey redisKey, DateTimeOffset expiration)
    {
        if (expiration != DateTimeOffset.MaxValue)
        {
            await Database.KeyRenameAsync(staging, redisKey, When.Always, CommandFlags.DemandMaster).ConfigureAwait(false);
            return;
        }

        // Redis runs the rest of a transaction past a failed command: without the staging key, PERSIST would make the old hash immortal.
        var transaction = Database.CreateTransaction();
        transaction.AddCondition(Condition.KeyExists(staging));
        var renamed = transaction.KeyRenameAsync(staging, redisKey, When.Always, CommandFlags.DemandMaster);
        var persisted = transaction.KeyPersistAsync(redisKey, CommandFlags.DemandMaster);
        await CommitAsync(transaction, "The replacement", redisKey, renamed, persisted).ConfigureAwait(false);
    }

    /// <summary>Publishes a staged fill only if the destination is absent or, for a repair, tagged.</summary>
    private async Task<bool> RenameForFillAsync(RedisKey staging, RedisKey redisKey, DateTimeOffset expiration, WriteReport report)
    {
        if (!report.OnlyIfTagged && expiration != DateTimeOffset.MaxValue)
        {
            if (!report.DetectTaggedWinner)
            {
                return await Database.KeyRenameAsync(staging, redisKey, When.NotExists, CommandFlags.DemandMaster).ConfigureAwait(false);
            }

            if (ChunkScriptsEnabled && Volatile.Read(ref _publishRoutedFillScriptRefused) == 0)
            {
                try
                {
                    var reply = (long)await Database.ScriptEvaluateAsync(PublishRoutedFillScript, [staging, redisKey], [KnownFieldNames.TagsKey], CommandFlags.DemandMaster).ConfigureAwait(false);
                    report.Tagged = reply == 2;
                    return reply == 1;
                }
                catch (Exception ex) when (RedisUtils.ScriptNeverRan(ex))
                {
                    Interlocked.Exchange(ref _publishRoutedFillScriptRefused, 1);
                }
            }
        }

        // As the replacement drops the staging key's orphan lifetime, but only if the rename took the key's place.
        var transaction = Database.CreateTransaction();
        transaction.AddCondition(Condition.KeyExists(staging));
        transaction.AddCondition(report.OnlyIfTagged ? Condition.HashExists(redisKey, KnownFieldNames.TagsKey) : Condition.KeyNotExists(redisKey));
        var (noTag, hash) = report.WatchWinner(transaction, redisKey);
        var renamed = transaction.KeyRenameAsync(staging, redisKey, When.Always, CommandFlags.DemandMaster);
        var persisted = expiration == DateTimeOffset.MaxValue ? transaction.KeyPersistAsync(redisKey, CommandFlags.DemandMaster) : Task.CompletedTask;
        if (!await transaction.ExecuteAsync(CommandFlags.DemandMaster).ConfigureAwait(false))
        {
            renamed.Forget();
            persisted.Forget();
            report.Tagged = noTag is { WasSatisfied: false } && hash is { WasSatisfied: true };
            return false;
        }

        await ObserveAllAsync([renamed, persisted]).ConfigureAwait(false);
        return true;
    }

    private async Task WriteWithLifetimeAsync(RedisKey target, HashEntry[] chunk, HashCacheSetOption setOption, DateTimeOffset expiration)
    {
        var transaction = Database.CreateTransaction();
        var written = transaction.HashSetAsync(target, chunk, CommandFlags.DemandMaster);
        var cleared = setOption == HashCacheSetOption.HashReplace ? transaction.HashDeleteAsync(target, ClearedByChunk, CommandFlags.DemandMaster) : null;
        Task lifetime;
        if (expiration != DateTimeOffset.MaxValue)
        {
            lifetime = transaction.KeyExpireAsync(target, LifeLeft(expiration), CommandFlags.DemandMaster);
        }
        else if (setOption == HashCacheSetOption.HashReplace)
        {
            lifetime = transaction.KeyPersistAsync(target, CommandFlags.DemandMaster);
        }
        else
        {
            lifetime = transaction.KeyExpireAsync(target, ChunkedWriteOrphanLifetime, CommandFlags.DemandMaster);
        }
        await CommitAsync(transaction, "A chunk", target, written, lifetime, cleared).ConfigureAwait(false);
    }
}
