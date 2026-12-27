namespace UiPath.Caching;

/// <summary>The writes of a layered cache whose shared tier takes the anchor: each builds its options with the anchor and hands the instant and the anchor to the tier. The batch, chunk, add and recorded writes share the existing bodies through <see cref="AnchoredInnerWriter"/>, whose wrappers keep the existing methods as they were, so their allocation pins hold.</summary>
internal sealed partial class MultilayerCache
{
    private ValueTask<bool> SetCoreAnchoredAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor handed, CachePolicy policy, CancellationToken token) =>
        _replay is null ? SetCoreAnchoredPlainAsync(cacheKey, value, expiration, handed, policy, token) : SetCoreAnchoredNotedAsync(cacheKey, value, expiration, handed, policy, token);

    private async ValueTask<bool> SetCoreAnchoredPlainAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor handed, CachePolicy policy, CancellationToken token)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var cacheEntryOptions = _entryBuilder.BuildEntryOptions<T>(cacheKey, expiration, token);
        if (value is null && !_multiLayerCacheOptions.CacheNullValues)
        {
            return await RemoveAsync<T>(cacheEntryOptions).ConfigureAwait(false);
        }

        LogReplacingCachedKey(Logged(cacheEntryOptions, typeof(T)));
        var innerCacheDisconnected = GetInnerCacheDisconnected();
        var layered = AnchoredLayered<T>();
        var options = new AnchoredOptions(cacheEntryOptions, handed);
        if (innerCacheDisconnected)
        {
            return await layered.InternalSetAsync(options, value, innerCacheDisconnected, policy).ConfigureAwait(false);
        }

        if (policy.BackgroundDistributedWrite == true && _background.TryReserve(cacheEntryOptions.CacheKey.Name, true) && SetInBackgroundAnchored(cacheEntryOptions, handed, value, policy) is { } detached)
        {
            return detached;
        }

        // Written before the event, so a node it wakes reads the new value.
        var (written, kept, _) = await layered.SetInnerAsync(options, value, innerCacheDisconnected, policy, keepRefused: false).ConfigureAwait(false);
        return written && await layered.PublishSetAsync(options).ConfigureAwait(false) && kept;
    }

    // Entered only when the cache keeps notes, so a cache with the limit at zero holds no ticket across an await.
    private async ValueTask<bool> SetCoreAnchoredNotedAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor handed, CachePolicy policy, CancellationToken token)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var cacheEntryOptions = _entryBuilder.BuildEntryOptions<T>(cacheKey, expiration, token);
        if (value is null && !_multiLayerCacheOptions.CacheNullValues)
        {
            return await RemoveAsync<T>(cacheEntryOptions).ConfigureAwait(false);
        }

        LogReplacingCachedKey(Logged(cacheEntryOptions, typeof(T)));
        _replay?.Forget(cacheEntryOptions.CacheKey.Name);
        var ticket = TakeTicket();
        var innerCacheDisconnected = GetInnerCacheDisconnected();
        var layered = AnchoredLayered<T>();
        var options = new AnchoredOptions(cacheEntryOptions, handed);
        if (innerCacheDisconnected)
        {
            NoteSet(cacheEntryOptions, value, policy, ticket);
            return await layered.InternalSetAsync(options, value, innerCacheDisconnected, policy).ConfigureAwait(false);
        }

        if (policy.BackgroundDistributedWrite == true && _background.TryReserve(cacheEntryOptions.CacheKey.Name, true) && SetInBackgroundAnchored(cacheEntryOptions, handed, value, policy) is { } detached)
        {
            return detached;
        }

        // Written before the event, so a node it wakes reads the new value.
        var (written, kept, _) = await layered.SetInnerAsync(options, value, innerCacheDisconnected, policy, keepRefused: false).ConfigureAwait(false);
        if (!written)
        {
            NoteSet(cacheEntryOptions, value, policy, ticket);
        }

        return written && await layered.PublishSetAsync(options).ConfigureAwait(false) && kept;
    }

    /// <summary>The inner write, the promotion and the event follow detached, as <see cref="SetInBackground{T}"/> does, with the anchor handed to the tier.</summary>
    private bool? SetInBackgroundAnchored<T>(CacheEntryOptions options, WriteAnchor anchor, T? value, CachePolicy policy)
    {
        var entry = NewEntry(options, value);
        return _background.Run(options.CacheKey.Name, (Cache: this, Options: options, Anchor: anchor, Value: value, Policy: policy, Entry: entry, Commit: NewCommit()), static s => s.Cache.MemorySet(s.Options, s.Value, s.Cache.DisconnectedLifetime(s.Policy), s.Entry, s.Policy, commit: s.Commit), static (s, token) =>
            s.Cache.DetachedWriteAsync(s, static (s, token) => s.Cache.WriteDetachedAnchoredAsync(s.Options, s.Anchor, s.Value, s.Policy, token), static s => s.Cache.PromoteDetached(s.Options, s.Value, s.Policy, s.Entry, s.Commit), static s => s.Cache.Layered<T>().PublishSetAsync(s.Options), token));
    }

    private async ValueTask<bool> WriteDetachedAnchoredAsync<T>(CacheEntryOptions options, WriteAnchor anchor, T? value, CachePolicy policy, CancellationToken token)
    {
        try
        {
            return await ReplaceStoredAsync(options.CacheKey.Name, (Tier: (IAnchoredTier)_innerCache, Options: options, Anchor: anchor, Value: value, Policy: policy, Token: token), static s => s.Tier.SetAsync<T?>(s.Options.CacheKey, s.Value, s.Options.Expiration, s.Anchor, s.Policy, s.Token)).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogInnerCacheSetError(ex, Logged(options, typeof(T)));
            return false;
        }
    }

    private ValueTask<bool> TryAddCoreAnchoredAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor handed, CachePolicy policy, CancellationToken token)
    {
        try
        {
            NotCacheableException.ThrowIfNotCacheable<T>();
            var options = _entryBuilder.BuildEntryOptions<T>(cacheKey, expiration, token);
            return TryAddCheckedAsync(options, value, policy, new AnchoredInnerWriter(handed));
        }
        catch (Exception ex)
        {
            return ValueTask.FromException<bool>(ex);
        }
    }

    /// <summary>Keeps the added value locally, inside the key's turn; a failure is logged and the add still stands.</summary>
    private bool KeepAdded<T>(CacheEntryOptions options, T? value, TimeSpan? max, CachePolicy policy, bool added, BackgroundWrites.Keeper keeper)
    {
        if (added)
        {
            try
            {
                keeper.Local(options.CacheKey.Name, (Cache: this, Options: options, Value: value, Max: max, Policy: policy, Keeper: keeper), static x => x.Cache.KeepUnlessOverheard(x.Keeper, x.Options, x.Value, x.Max, x.Policy));
            }
            catch (Exception ex)
            {
                LogTryAddLocalPropagationFailed(ex, Logged(options, typeof(T)));
            }
        }

        return added;
    }

    private ValueTask<IReadOnlyList<CacheKey>> SetManyCoreAnchoredAsync<T>(IEnumerable<KeyValuePair<CacheKey, T?>> keyValues, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy policy, CancellationToken token)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        return RunBatchAsync(
            keyValues,
            (Cache: this, Expiration: expiration, Anchor: anchor, Policy: policy, Removals: RemovalsOfBatch(), Token: token),
            static kv => kv.Key,
            static (s, chunk, count, announce) => s.Cache.SetChunkCoreAsync(chunk, count, s.Expiration, s.Policy, announce ? null : s.Removals, new AnchoredInnerWriter(s.Anchor), s.Token),
            static (s, first) => s.Cache._eventPublisher.TopicInvalidatedAsync(s.Cache._entryBuilder.BuildEntryOptions<T>(first, default, CancellationToken.None).TopicKey, CauseOf(s.Removals)),
            token);
    }

    /// <summary>The write beside the migration seam: the store write of <c>WriteAsync</c> for an inner tier that has no seam and takes the anchor.</summary>
    private async ValueTask<StoreOutcome> WriteAnchoredAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token)
    {
        var sink = new StoreSink();
        try
        {
            NotCacheableException.ThrowIfNotCacheable<T>();
            var (deadline, anchor) = GetExpirationAnchored(expiration);
            var options = _entryBuilder.BuildEntryOptions<T>(cacheKey, deadline, token);
            if (value is null && !_multiLayerCacheOptions.CacheNullValues)
            {
                await RemoveRecordedAsync<T>(options, sink).ConfigureAwait(false);
            }
            else
            {
                LogReplacingCachedKey(Logged(options, typeof(T)));
                var (written, counted) = await SetRecordedAsync(options, value, policy ?? _defaultPolicy, sink, new AnchoredInnerWriter(anchor)).ConfigureAwait(false);
                if (written)
                {
                    await Layered<T>().PublishSetAsync(options, counted).ConfigureAwait(false);
                }
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogInnerCacheSetError(ex, Logged(cacheKey, typeof(T)));
        }

        return sink.Outcome ?? StoreOutcome.NotSent;
    }
}
