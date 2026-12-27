using UiPath.Caching.Serialization;

namespace UiPath.Caching.Redis;

internal sealed partial class RedisCache
{
    /// <summary>Rewrites one stored value into <paramref name="target"/> if the node list still allows it and the value comes out the same, by compare-and-set; the one path a read's offer and a sweep share.</summary>
    internal async ValueTask<RewriteTally> RewriteStoredAsync<T>(RedisKey key, byte[] original, ICacheValueSerializer target, ValueMigration migration, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        // The queue may have held this a while: what the node list allows is asked again, here and right before the write.
        if (!migration.Allows(target))
        {
            return RewriteTally.Of(RewriteOutcome.Held);
        }

        if (!migration.TryReencode<T>(original, target, out var payload))
        {
            return RewriteTally.Of(RewriteOutcome.Lossy);
        }

        using (payload)
        {
            if (!migration.Allows(target))
            {
                return RewriteTally.Of(RewriteOutcome.Held);
            }

            // By compare-and-set: a second run would report the first one's change as another node's.
            var applied = await _atMostOnceWrite.ExecuteAsync(static async (s, token) =>
            {
                token.ThrowIfCancellationRequested();
                return (bool?)await FormatRewriteScripts.RewriteStringAsync(s.Self.Database, s.Key, s.Original, s.Payload, s.Self.RewriteScriptsOn, s.Self._rewriteScriptRefused).ConfigureAwait(false);
            },
            (Self: this, Key: key, Original: original, Payload: payload.Memory),
            default,
            token).ConfigureAwait(false);
            return applied switch
            {
                true => RewriteTally.Of(RewriteOutcome.Done),
                false => RewriteTally.Of(RewriteOutcome.Changed),
                null => throw new InvalidOperationException("The write pipeline gave up on the rewrite."),
            };
        }
    }

    private ValueFormat FormatFor(CachePolicy? policy, bool forWrite, bool alsoReads = false) => _formats.For(policy, forWrite, alsoReads);

    private void TrackJsonWrite<TFormat>(TFormat format)
        where TFormat : struct, IValueFormat
    {
        if (format.Readable is not null)
        {
            TrackSerializer(Metrics.SerializerWrite, CacheValueFormats.JsonName, Name);
        }
    }

    // The job reads its own value from the bytes it was given, so nothing the caller holds is queued; the queue refuses what it saw lately, what the rate, the queue and the byte budget do not allow, and the copy is made only once the offer is taken.
    private void OfferRewrite<T>(RedisKey key, byte[] stored, ICacheValueSerializer target, ValueMigration migration) =>
        migration.Migrator.TryEnqueue(
            this,
            key,
            Name,
            stored.Length,
            (Self: this, Key: key, Stored: stored, Target: target, Migration: migration),
            static s =>
            {
                // The read's buffer may be one a connector decorator or a pooling client reuses; what the job compares and writes over must not change under it.
                var original = (byte[])s.Stored.Clone();
                var (self, key, target, migration) = (s.Self, s.Key, s.Target, s.Migration);
                return token => self.RewriteStoredAsync<T>(key, original, target, migration, token);
            });

    private void RewriteScriptsRefused(Exception ex)
    {
        RewriteScriptRefused();
        LogRewriteScriptRefused(ex);
    }

    /// <summary>A read found a format no registered serializer owns: counted, and the key dropped when <see cref="RedisCacheOptions.RemoveUnreadable"/> is on and it still holds the bytes that were read, so the caller regenerates it. Best effort, like any remove.</summary>
    private ValueTask<bool> RemoveUnreadableAsync<T>(RedisKey redisKey, RedisValue read, int formatId, CancellationToken token)
    {
        TrackUnreadable(formatId, Name);
        return _removeUnreadable ? RemoveIfUnchangedAsync<T>(redisKey, read, token) : new ValueTask<bool>(false);
    }

    /// <summary>Never throws what <paramref name="format"/> handles, so a late cancellation leaves the batch's misses as they are.</summary>
    private async ValueTask RemoveUnreadableAsync<T, TFormat>(List<(RedisKey Key, RedisValue Read, int FormatId)> unreadable, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        foreach (var (_, _, formatId) in unreadable)
        {
            TrackUnreadable(formatId, Name);
        }

        if (!_removeUnreadable)
        {
            return;
        }

        try
        {
            await Task.WhenAll(unreadable.Select(u => RemoveIfUnchangedAsync<T>(u.Key, u.Read, token).AsTask())).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            // The read this follows has its answer; the cleanup is best effort.
        }
        catch (Exception ex) when (format.Handles(ex))
        {
            LogRedisCacheException(ex);
        }
    }

    // A transaction per key, so a key that changed fails alone and stays on its own slot; the condition runs on the master, so a lagging replica's read cannot delete a newer value.
    // A failure is logged and answered with false, or thrown when the caller asks for it. The pipeline giving the removal up, as an open breaker does, is a failure; a key that changed is not.
    private async ValueTask<bool> RemoveIfUnchangedAsync<T>(RedisKey redisKey, RedisValue read, CancellationToken token, bool throwFailure = false)
    {
        var outcome = RemovalOutcome.Unanswered;
        NoteWritten(redisKey);
        var operation = StartOperation<T>(nameof(RemoveAsync));
        try
        {
            outcome = await _atMostOnceRemove.ExecuteAsync(static async (s, token) =>
            {
                token.ThrowIfCancellationRequested();
                var transaction = s.Self.Database.CreateTransaction(asyncState: null);
                // The server-side compare-and-delete needs Redis 8.4; this library supports 6.
#pragma warning disable SER301
                transaction.AddCondition(Condition.StringEqual(s.Key, s.Read));
                transaction.KeyDeleteAsync(s.Key, CommandFlags.DemandMaster).Forget();
#pragma warning restore SER301
                return await transaction.ExecuteAsync(CommandFlags.DemandMaster).ConfigureAwait(false) ? RemovalOutcome.Deleted : RemovalOutcome.Changed;
            },
            (Self: this, Key: redisKey, Read: read),
            RemovalOutcome.Unanswered,
            token).ConfigureAwait(false);
            operation.Stop();
        }
        // Best effort, like the batch cleanup: the read it follows has its answer. A caller that asked for failures still hears of the cancellation, and the operation stays a cancellation.
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            operation.Cancel();
            if (throwFailure)
            {
                throw;
            }
        }
        catch (Exception ex)
        {
            operation.Stop();
            if (throwFailure)
            {
                throw;
            }

            LogRedisCacheException(ex);
        }
        finally
        {
            NoteWritten(redisKey);
            operation.Track(outcome == RemovalOutcome.Deleted);
        }

        if (outcome == RemovalOutcome.Unanswered && throwFailure)
        {
            throw new StaleCopyUnansweredException("The removal of the key was not answered");
        }

        return outcome == RemovalOutcome.Deleted;
    }
}
