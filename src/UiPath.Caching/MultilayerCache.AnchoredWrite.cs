namespace UiPath.Caching;

/// <summary>
/// The writes of a layered cache whose shared tier takes the anchor. Each builds its options with the anchor and hands the instant and the anchor to the tier; the batch, chunk, add and
/// recorded writes share the bodies of today's path through <see cref="AnchoredInnerWriter"/>, whose wrappers keep today's methods as they were, so their allocation pins hold.
/// </summary>
internal sealed partial class MultilayerCache
{
    private async ValueTask<bool> SetCoreAnchoredAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor handed, CachePolicy policy, CancellationToken token)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var (cacheEntryOptions, anchor) = _entryBuilder.BuildEntryOptions<T>(cacheKey, expiration, handed, token);
        if (value is null && !_multiLayerCacheOptions.CacheNullValues)
        {
            return await RemoveAsync<T>(cacheEntryOptions).ConfigureAwait(false);
        }

        LogReplacingCachedKey(Logged(cacheEntryOptions, typeof(T)));
        var innerCacheDisconnected = GetInnerCacheDisconnected();
        var layered = AnchoredLayered<T>();
        var options = new AnchoredOptions(cacheEntryOptions, anchor);
        if (innerCacheDisconnected)
        {
            return await layered.InternalSetAsync(options, value, innerCacheDisconnected, policy).ConfigureAwait(false);
        }

        if (policy.BackgroundDistributedWrite == true && _background.TryReserve(cacheEntryOptions.CacheKey.Name, true) && SetInBackgroundAnchored(cacheEntryOptions, anchor, value, policy) is { } detached)
        {
            return detached;
        }

        // Written before the event, so a node it wakes reads the new value.
        var (written, kept, _) = await layered.SetInnerAsync(options, value, innerCacheDisconnected, policy, keepRefused: false).ConfigureAwait(false);
        return written && await layered.PublishSetAsync(options).ConfigureAwait(false) && kept;
    }

    private async ValueTask<bool> SetCoreAnchoredAsync<T>(KeyValuePair<CacheKey, T?>[] keyValues, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy policy, CancellationToken token)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var removeEntries = new List<CacheEntryOptions>();
        var setEntries = new List<CacheEntryValue<T>>();
        foreach (var keyValue in keyValues)
        {
            if (keyValue.Value is null && !_multiLayerCacheOptions.CacheNullValues)
            {
                removeEntries.Add(_entryBuilder.BuildEntryOptions<T>(keyValue.Key, token: token));
            }
            else
            {
                setEntries.Add(new (_entryBuilder.BuildEntryOptions<T>(keyValue.Key, expiration, anchor, token).Options, keyValue.Value));
            }
        }

        if (removeEntries.Count > 0)
        {
            var result = await RemoveAsync<T>(removeEntries.ToArray(), token).ConfigureAwait(false);
            if (!result)
            {
                return false;
            }
        }

        var innerCacheDisconnected = GetInnerCacheDisconnected();
        var (written, kept) = await SetInnerCoreAsync(setEntries.ToArray(), innerCacheDisconnected, policy, keepRefused: false, new AnchoredInnerWriter(anchor), token).ConfigureAwait(false);
        if (innerCacheDisconnected)
        {
            if (kept && _logger.IsEnabled(LogLevel.Trace))
            {
                LogSettingLocalOnlyForCacheKeys(Logged(setEntries.Select(o => o.CacheEntry).ToArray(), typeof(T)));
            }
            return kept;
        }

        // Announced even when the write reports failure: across Redis Cluster slots it can have written some keys, and a peer
        // that drops an unchanged copy only reads it again.
        var published = await PublishSetsAsync(setEntries).ConfigureAwait(false);
        return written && published && kept;
    }

    /// <summary>The inner write, the promotion and the event follow detached, as <see cref="SetInBackground{T}"/> does, with the anchor handed to the tier.</summary>
    private bool? SetInBackgroundAnchored<T>(CacheEntryOptions options, WriteAnchor anchor, T? value, CachePolicy policy)
    {
        var entry = NewEntry(options, value);
        return _background.Run(options.CacheKey.Name, (Cache: this, Options: options, Anchor: anchor, Value: value, Policy: policy, Entry: entry), static s => s.Cache.MemorySet(s.Options, s.Value, s.Cache.DisconnectedLifetime(s.Policy), s.Entry, s.Policy), static (s, token) =>
            s.Cache.DetachedWriteAsync(s, static (s, token) => s.Cache.WriteDetachedAnchoredAsync(s.Options, s.Anchor, s.Value, s.Policy, token), static s => s.Cache.PromoteDetached(s.Options, s.Value, s.Policy, s.Entry), static s => s.Cache.Layered<T>().PublishSetAsync(s.Options), token));
    }

    private async ValueTask<bool> WriteDetachedAnchoredAsync<T>(CacheEntryOptions options, WriteAnchor anchor, T? value, CachePolicy policy, CancellationToken token)
    {
        try
        {
            return await ((IAnchoredTier)_innerCache).SetAsync<T?>(options.CacheKey, value, options.Expiration, anchor, policy, token).ConfigureAwait(false);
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
            var (options, anchor) = _entryBuilder.BuildEntryOptions<T>(cacheKey, expiration, handed, token);
            return TryAddCheckedAsync(options, value, policy, new AnchoredInnerWriter(anchor));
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
                keeper.Local(options.CacheKey.Name, (Cache: this, Options: options, Value: value, Max: max, Policy: policy), static x => x.Cache.MemorySet(x.Options, x.Value, x.Max, null, x.Policy));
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
            (Cache: this, Expiration: expiration, Anchor: anchor, Policy: policy, Token: token),
            static kv => kv.Key,
            static (s, chunk, count, announce) => s.Cache.SetChunkCoreAsync(chunk, count, s.Expiration, s.Policy, announce, new AnchoredInnerWriter(s.Anchor), s.Token),
            static (s, first) => s.Cache._eventPublisher.TopicInvalidatedAsync(s.Cache._entryBuilder.BuildEntryOptions<T>(first, default, CancellationToken.None).TopicKey),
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
            var (options, _) = _entryBuilder.BuildEntryOptions<T>(cacheKey, deadline, anchor, token);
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
