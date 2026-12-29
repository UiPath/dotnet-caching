namespace UiPath.Caching;

internal sealed partial class MultilayerCache
{
    public ValueTask<bool> SetAsync<T>(CacheKey cacheKey, T? value, CachePolicy? policy, CancellationToken token = default)
    {
        policy ??= _defaultPolicy;
        if (TakesAnchor)
        {
            var (deadline, anchor) = GetExpirationAnchored(policy);
            return SetCoreAnchoredAsync(cacheKey, value, deadline, anchor, policy, token);
        }

        return SetCoreAsync(cacheKey, value, GetExpiration(policy), policy, token);
    }

    public ValueTask<bool> SetAsync<T>(CacheKey cacheKey, T? value, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default)
    {
        if (TakesAnchor)
        {
            var (deadline, anchor) = GetExpirationAnchored(expiration);
            return SetCoreAnchoredAsync(cacheKey, value, deadline, anchor, policy ?? _defaultPolicy, token);
        }

        return SetCoreAsync(cacheKey, value, GetExpiration(expiration), policy ?? _defaultPolicy, token);
    }

    public ValueTask<bool> SetAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default)
    {
        if (TakesAnchor)
        {
            var (deadline, anchor) = GetExpirationAnchored(expiration);
            return SetCoreAnchoredAsync(cacheKey, value, deadline, anchor, policy ?? _defaultPolicy, token);
        }

        return SetCoreAsync(cacheKey, value, GetExpiration(expiration), policy ?? _defaultPolicy, token);
    }

    public ValueTask<bool> SetAsync<T>(Span<char> cacheKey, T? value, CachePolicy? policy, CancellationToken token = default) =>
        SetAsync(new CacheKey(cacheKey), value, policy, token);

    public ValueTask<bool> SetAsync<T>(Span<char> cacheKey, T? value, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) =>
        SetAsync(new CacheKey(cacheKey), value, expiration, policy, token);

    public ValueTask<bool> SetAsync<T>(Span<char> cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) =>
        SetAsync(new CacheKey(cacheKey), value, expiration, policy, token);

    public ValueTask<bool> SetAsync<T>(KeyValuePair<CacheKey, T?>[] keyValues, CachePolicy? policy, CancellationToken token = default)
    {
        policy ??= _defaultPolicy;
        if (TakesAnchor)
        {
            var (deadline, anchor) = GetExpirationAnchored(policy);
            return SetCoreAsync(keyValues, deadline, policy, new AnchoredInnerWriter(anchor), token);
        }

        return SetCoreAsync(keyValues, GetExpiration(policy), policy, default(PlainInnerWriter), token);
    }

    public ValueTask<bool> SetAsync<T>(KeyValuePair<CacheKey, T?>[] keyValues, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default)
    {
        if (TakesAnchor)
        {
            var (deadline, anchor) = GetExpirationAnchored(expiration);
            return SetCoreAsync(keyValues, deadline, policy ?? _defaultPolicy, new AnchoredInnerWriter(anchor), token);
        }

        return SetCoreAsync(keyValues, GetExpiration(expiration), policy ?? _defaultPolicy, default(PlainInnerWriter), token);
    }

    public ValueTask<bool> SetAsync<T>(KeyValuePair<CacheKey, T?>[] keyValues, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default)
    {
        if (TakesAnchor)
        {
            var (deadline, anchor) = GetExpirationAnchored(expiration);
            return SetCoreAsync(keyValues, deadline, policy ?? _defaultPolicy, new AnchoredInnerWriter(anchor), token);
        }

        return SetCoreAsync(keyValues, GetExpiration(expiration), policy ?? _defaultPolicy, default(PlainInnerWriter), token);
    }

    /// <summary>One path for every provider: take the local lock, probe the local tier, let the L2 decide, then populate the local tier, the reverse of <c>SetAsync</c>. The probe narrows an L2 that retains nothing, and so grants every caller a win, back to one winner per process; it can cost a win the L2 would have granted when the local copy outlived the shared one, the fail-closed direction the ambiguous <c>false</c> already covers. A disconnected L2 answers for itself rather than being gated on <c>GetInnerCacheDisconnected</c>, whose state also covers the broadcast transport: a dead topic must not stop a healthy Redis.</summary>
    public ValueTask<bool> TryAddAsync<T>(CacheKey cacheKey, T? value, CachePolicy? policy, CancellationToken token = default)
    {
        policy ??= _defaultPolicy;
        if (TakesAnchor)
        {
            var (deadline, anchor) = GetExpirationAnchored(policy);
            return TryAddCoreAnchoredAsync(cacheKey, value, deadline, anchor, policy, token);
        }

        return TryAddCoreAsync(cacheKey, value, GetExpiration(policy), policy, token);
    }

    /// <inheritdoc cref="TryAddAsync{T}(CacheKey, T, CachePolicy, CancellationToken)"/>
    public ValueTask<bool> TryAddAsync<T>(CacheKey cacheKey, T? value, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default)
    {
        if (TakesAnchor)
        {
            var (deadline, anchor) = GetExpirationAnchored(expiration);
            return TryAddCoreAnchoredAsync(cacheKey, value, deadline, anchor, policy ?? _defaultPolicy, token);
        }

        return TryAddCoreAsync(cacheKey, value, GetExpiration(expiration), policy ?? _defaultPolicy, token);
    }

    /// <inheritdoc cref="TryAddAsync{T}(CacheKey, T, CachePolicy, CancellationToken)"/>
    public ValueTask<bool> TryAddAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default)
    {
        if (TakesAnchor)
        {
            var (deadline, anchor) = GetExpirationAnchored(expiration);
            return TryAddCoreAnchoredAsync(cacheKey, value, deadline, anchor, policy ?? _defaultPolicy, token);
        }

        return TryAddCoreAsync(cacheKey, value, GetExpiration(expiration), policy ?? _defaultPolicy, token);
    }

    public ValueTask<bool> RemoveAsync<T>(CacheKey cacheKey, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        return RemoveAsync<T>(_entryBuilder.BuildEntryOptions<T>(cacheKey, default, token));
    }

    public ValueTask<bool> RemoveAsync<T>(CacheKey[] cacheKey, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var options = Array.ConvertAll(cacheKey, k => _entryBuilder.BuildEntryOptions<T>(k, default, token));
        return RemoveAsync<T>(options, token);
    }

    public ValueTask<bool> RefreshAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        policy ??= _defaultPolicy;
        return RefreshCoreAsync<T>(cacheKey, GetExpiration(policy), policy, token);
    }

    public ValueTask<bool> RefreshAsync<T>(CacheKey cacheKey, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) =>
        RefreshCoreAsync<T>(cacheKey, GetExpiration(expiration), policy ?? _defaultPolicy, token);

    public ValueTask<bool> RefreshAsync<T>(CacheKey cacheKey, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) =>
        RefreshCoreAsync<T>(cacheKey, GetExpiration(expiration), policy ?? _defaultPolicy, token);

    private static async ValueTask<bool> AwaitPublishedAsync(ValueTask<bool> published, bool kept) =>
        await published.ConfigureAwait(false) && kept;

    // Not async, so the add has one state machine; a refusal before it starts still faults the task.
    private ValueTask<bool> TryAddCoreAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy policy, CancellationToken token)
    {
        try
        {
            NotCacheableException.ThrowIfNotCacheable<T>();
            return TryAddCheckedAsync(_entryBuilder.BuildEntryOptions<T>(cacheKey, expiration, token), value, policy, default(PlainInnerWriter));
        }
        catch (Exception ex)
        {
            return ValueTask.FromException<bool>(ex);
        }
    }

    /// <summary>The add after its options are built: the refusals, then the add under the key's run; <typeparamref name="TWriter"/> is today's inner add or the one that hands the anchor.</summary>
    private ValueTask<bool> TryAddCheckedAsync<T, TWriter>(CacheEntryOptions options, T? value, CachePolicy policy, TWriter call)
        where TWriter : struct, IInnerWriter
    {
        if (value is null && !_multiLayerCacheOptions.CacheNullValues)
        {
            LogTryAddSkippedUnrepresentableValue(Logged(options, typeof(T)));
            return new ValueTask<bool>(false);
        }

        if (options.Expiration <= _clock.GetUtcNow())
        {
            LogTryAddSkippedExpiredEntry(Logged(options, typeof(T)), options.Expiration);
            return new ValueTask<bool>(false);
        }

        var localMaxExpiration = ConnectedLifetime(policy);
        if (localMaxExpiration is { } max && max <= TimeSpan.Zero)
        {
            LogTryAddSkippedNonPositiveLocalRetention(Logged(options, typeof(T)), max);
            return new ValueTask<bool>(false);
        }

        return TryAddUnderRunAsync(options, value, policy, localMaxExpiration, call);
    }

    /// <summary>Takes the key's run for the add, so a miss does not generate the key, and a generator does not store over the added value, between the add's check and its write. A run that holds the key is waited for as long as the local lock would have been; one that still holds it then makes the add lose, as a lock not acquired in time did.</summary>
    private async ValueTask<bool> TryAddUnderRunAsync<T, TWriter>(CacheEntryOptions options, T? value, CachePolicy policy, TimeSpan? localMaxExpiration, TWriter call)
        where TWriter : struct, IInnerWriter
    {
        var key = new InFlightKey(options.CacheKey.Name, typeof(T), null, null);
        if (!_generations.TryReserve(key, out var reservation)
            && (!await WaitForRunAsync(key, ResolveLocalLock(policy.Lock).Timeout, options.Token).ConfigureAwait(false) || !_generations.TryReserve(key, out reservation)))
        {
            LogTryAddKeyBusy(Logged(options, typeof(T)));
            return false;
        }

        var added = false;
        try
        {
            added = await TryAddUnderLocalLockAsync(options, value, policy, localMaxExpiration, call).ConfigureAwait(false);
            return added;
        }
        finally
        {
            // Callers that joined the add take its value, or take the key over when it lost.
            if (added)
            {
                reservation.Complete(_cacheEntryFactory.Create<T?>(value, options.Expiration));
            }
            else
            {
                reservation.Fail(new InFlightAbandonedException());
            }
        }
    }

    /// <summary>True when the run that held the key has ended, whether it stored or failed, and false when it still holds it after <paramref name="timeout"/>.</summary>
    private async ValueTask<bool> WaitForRunAsync(InFlightKey key, TimeSpan timeout, CancellationToken token)
    {
        if (!_generations.TryJoin(key, token, out var joined))
        {
            return true;
        }

        // The system clock keeps the single linked source; only an injected clock needs its own timer source.
        using var timeoutSource = ReferenceEquals(_clock, TimeProvider.System) ? null : new CancellationTokenSource(BoundedTimeout(timeout), _clock);
        using var bounded = timeoutSource is null
            ? CancellationTokenSource.CreateLinkedTokenSource(token)
            : CancellationTokenSource.CreateLinkedTokenSource(token, timeoutSource.Token);
        if (timeoutSource is null)
        {
#pragma warning disable RS0030 // The system clock's timer is the linked source's own: no second source per wait.
            bounded.CancelAfter(BoundedTimeout(timeout));
#pragma warning restore RS0030
        }
        try
        {
            await joined.Result.WaitAsync(bounded.Token).ConfigureAwait(false);
            return true;
        }
        catch (OperationCanceledException) when (bounded.IsCancellationRequested && !token.IsCancellationRequested)
        {
            return false;
        }
        catch (Exception) when (!token.IsCancellationRequested)
        {
            // The run failed, so it holds the key no longer.
            return true;
        }
        finally
        {
            joined.Withdraw();
            // Left behind on a timeout or a cancellation, the wait still ends with the run's failure: observed here, not reported unobserved.
            joined.Result.Forget();
        }
    }

    /// <summary>Probe the local tier, then let the L2 decide. The probe narrows a store that retains nothing back to one winner per process, and a local hit reports the loss early and saves a round-trip. It can cost a win the L2 would have granted when the local copy outlived the shared one, the fail-closed direction the ambiguous <c>false</c> already covers.</summary>
    private async ValueTask<bool> TryAddUnderLocalLockAsync<T, TWriter>(CacheEntryOptions options, T? value, CachePolicy policy, TimeSpan? localMaxExpiration, TWriter call)
        where TWriter : struct, IInnerWriter
    {
        if (_memoryCache.TryGetValue(options.CacheKey.Name, out var held) && Live(held))
        {
            return false;
        }

        // Released before the event, so a slow one does not hold the key's background writes.
        WatchPeerWrites(options.TopicKey);
        var added = await _background.WriteAsync(
            options.CacheKey.Name,
            (Cache: this, Options: options, Value: value, Policy: policy, Max: localMaxExpiration, Call: call),
            null,
            [AsyncMethodBuilder(typeof(Pooled<>))] static async ValueTask<bool> (s, _) =>
            {
                try
                {
                    return await s.Cache.ReplaceStoredAsync(s.Options.CacheKey.Name, s, static s => s.Call.TryAddAsync(s.Cache._innerCache, s.Options, s.Value, s.Policy)).ConfigureAwait(false);
                }
                catch (Exception ex) when (!(ex is OperationCanceledException && s.Options.Token.IsCancellationRequested))
                {
                    s.Cache.LogInnerCacheTryAddError(ex, s.Cache.Logged(s.Options, typeof(T)));
                    return false;
                }
            },
            static (s, added, keeper) => s.Cache.KeepAdded(s.Options, s.Value, s.Max, s.Policy, added, keeper),
            options.Token).ConfigureAwait(false);
        if (!added)
        {
            return false;
        }

        // Best-effort after the win: a loss reported here would strand the entry with no owner.
        try
        {
            if (!await _eventPublisher.CacheSetAsync(options, typeof(T)).ConfigureAwait(false))
            {
                LogTryAddBroadcastNotPublished(Logged(options, typeof(T)));
            }
        }
        catch (Exception ex)
        {
            LogTryAddLocalPropagationFailed(ex, Logged(options, typeof(T)));
        }

        return true;
    }

    private bool KeepWrittenLocally<T>(CacheEntryOptions options, T? value, CachePolicy policy)
    {
        try
        {
            return ApplyLocal(options.CacheKey.Name, (Cache: this, Options: options, Value: value, Policy: policy), static s => s.Cache.MemorySet(s.Options, s.Value, s.Cache.ConnectedLifetime(s.Policy), null, s.Policy));
        }
        catch (Exception ex)
        {
            LogInnerCacheSetError(ex, Logged(options, typeof(T)));
            return false;
        }
    }

    private ValueTask<bool> SetThroughTiersAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy policy, CancellationToken token) =>
        _replay is null ? SetThroughTiersPlainAsync(cacheKey, value, expiration, policy, token) : SetThroughTiersNotedAsync(cacheKey, value, expiration, policy, token);

    // Entered only when the cache keeps notes: a ticket held across an await costs a field in the state machine, and a cache with the limit at zero must not pay it.
    private async ValueTask<bool> SetThroughTiersNotedAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy policy, CancellationToken token)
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
        if (innerCacheDisconnected)
        {
            NoteSet(cacheEntryOptions, value, policy, ticket);
            return await Layered<T>().InternalSetAsync(cacheEntryOptions, value, innerCacheDisconnected, policy).ConfigureAwait(false);
        }

        if (policy.BackgroundDistributedWrite == true && _background.TryReserve(cacheEntryOptions.CacheKey.Name, true) && SetInBackground(cacheEntryOptions, value, policy, ticket) is { } detached)
        {
            return detached;
        }

        // Written before the event, so a node it wakes reads the new value.
        var (written, kept, _) = await Layered<T>().SetInnerAsync(cacheEntryOptions, value, innerCacheDisconnected, policy, keepRefused: false).ConfigureAwait(false);
        if (!written)
        {
            NoteSet(cacheEntryOptions, value, policy, ticket);
        }

        return written && await Layered<T>().PublishSetAsync(cacheEntryOptions).ConfigureAwait(false) && kept;
    }

    private async ValueTask<bool> SetThroughTiersPlainAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy policy, CancellationToken token)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var cacheEntryOptions = _entryBuilder.BuildEntryOptions<T>(cacheKey, expiration, token);
        if (value is null && !_multiLayerCacheOptions.CacheNullValues)
        {
            return await RemoveAsync<T>(cacheEntryOptions).ConfigureAwait(false);
        }

        LogReplacingCachedKey(Logged(cacheEntryOptions, typeof(T)));
        var innerCacheDisconnected = GetInnerCacheDisconnected();
        if (innerCacheDisconnected)
        {
            return await Layered<T>().InternalSetAsync(cacheEntryOptions, value, innerCacheDisconnected, policy).ConfigureAwait(false);
        }

        if (policy.BackgroundDistributedWrite == true && _background.TryReserve(cacheEntryOptions.CacheKey.Name, true) && SetInBackground(cacheEntryOptions, value, policy, default) is { } detached)
        {
            return detached;
        }

        // Written before the event, so a node it wakes reads the new value.
        var (written, kept, _) = await Layered<T>().SetInnerAsync(cacheEntryOptions, value, innerCacheDisconnected, policy, keepRefused: false).ConfigureAwait(false);
        return written && await Layered<T>().PublishSetAsync(cacheEntryOptions).ConfigureAwait(false) && kept;
    }

    private ValueTask<bool> SetCoreAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy policy, CancellationToken token)
    {
        // With no inner tier and no write order to keep, the write is a local one: made here, so no inner write, turn or state machine is entered.
        if (_sharedInner || _background.Counting || (value is null && !_multiLayerCacheOptions.CacheNullValues) || policy.BackgroundDistributedWrite == true || GetInnerCacheDisconnected())
        {
            return SetThroughTiersAsync(cacheKey, value, expiration, policy, token);
        }

        CacheEntryOptions options;
        try
        {
            NotCacheableException.ThrowIfNotCacheable<T>();
            options = _entryBuilder.BuildEntryOptions<T>(cacheKey, expiration, token);
            LogReplacingCachedKey(Logged(options, typeof(T)));
            _background.NoteChange(options.CacheKey.Name);
            if (!LateStillCurrent(options))
            {
                return new(false);
            }
        }
        catch (Exception ex)
        {
            return FailedAsync<bool>(ex);
        }

        var kept = KeepWrittenLocally(options, value, policy);
        try
        {
            var published = Layered<T>().PublishSetAsync(options);
            if (published.IsCompletedSuccessfully)
            {
                return new(published.GetAwaiter().GetResult() && kept);
            }

            return AwaitPublishedAsync(published, kept);
        }
        catch (Exception ex)
        {
            return FailedAsync<bool>(ex);
        }
    }

    private async ValueTask<bool> SetCoreAsync<T, TWriter>(KeyValuePair<CacheKey, T?>[] keyValues, DateTimeOffset expiration, CachePolicy policy, TWriter call, CancellationToken token)
        where TWriter : struct, IInnerWriter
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
                setEntries.Add(new (_entryBuilder.BuildEntryOptions<T>(keyValue.Key, expiration, token), keyValue.Value));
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
        var (written, kept) = await SetInnerCoreAsync(setEntries.ToArray(), innerCacheDisconnected, policy, keepRefused: false, call, token).ConfigureAwait(false);
        if (_replay is not null)
        {
            // A batch that reports failure may have written some keys: the replay of one that landed answers the same and announces.
            NoteSets(setEntries, policy, noted: innerCacheDisconnected || !written);
        }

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
        var published = await PublishSetsAsync(setEntries, EventCause.None).ConfigureAwait(false);
        return written && published && kept;
    }

    /// <summary>Every key is announced, even if one event is refused.</summary>
    private async ValueTask<bool> PublishSetsAsync<T>(List<CacheEntryValue<T>> setEntries, EventCause cause)
    {
        var published = true;
        foreach (var cacheEntry in setEntries.Select(s => s.CacheEntry))
        {
            LogReplacingCachedKey(Logged(cacheEntry, typeof(T)));
            published &= await Layered<T>().PublishSetAsync(cacheEntry, cause: cause).ConfigureAwait(false);
        }

        return published;
    }

    private async ValueTask<bool> RefreshCoreAsync<T>(CacheKey cacheKey, DateTimeOffset expiration, CachePolicy policy, CancellationToken token)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var cacheEntryOptions = _entryBuilder.BuildEntryOptions<T>(cacheKey, expiration, token);
        LogClearingCached(Logged(cacheEntryOptions, typeof(T)));
        LogRefreshingInnerCacheKey(Logged(cacheEntryOptions, typeof(T)), cacheEntryOptions.Expiration);
        try
        {
            if (!_sharedInner)
            {
                NoteElapsedRefresh(cacheEntryOptions.CacheKey.Name, cacheEntryOptions.Expiration, policy);

                // No tier below to extend: the peers are told, then the held entry is moved in place.
                var published = await _eventPublisher.CacheRefreshedAsync(cacheEntryOptions, typeof(T)).ConfigureAwait(false);
                if (!(published && _extendsLocalEntries))
                {
                    return false;
                }

                var extended = _localMemorySetter.TryExtendLocal(cacheEntryOptions, WriteLifetime(policy), out var item);
                if (item is not null)
                {
                    MoveStale(cacheEntryOptions.CacheKey.Name, item, extended);
                }

                return extended;
            }

            // In the key's order first, so a background set issued meanwhile lands after this and keeps its local value.
            return await _background.WriteAsync(
                cacheEntryOptions.CacheKey.Name,
                (Cache: this, Options: cacheEntryOptions, Policy: policy, Token: token),
                static s => s.Cache.RemoveLocal(s.Options.CacheKey.Name),
                static async s =>
                {
                    var fired = await s.Cache._eventPublisher.CacheRefreshedAsync(s.Options, typeof(T)).ConfigureAwait(false);
                    return fired && await s.Cache._innerCache.RefreshAsync<T>(s.Options.CacheKey, s.Options.Expiration, s.Policy, s.Token).ConfigureAwait(false);
                },
                token).ConfigureAwait(false);
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && token.IsCancellationRequested))
        {
            LogInnerCacheRefreshError(ex, Logged(cacheKey, typeof(T)));
            return false;
        }
    }

    // The window of the value kept for fail-safe was set from the old deadline.
    private void MoveStale(string name, ICacheEntry item, bool extended)
    {
        if (StaleOrNull is { } stale && stale.Move(name, item, extended) is { } moved)
        {
            stale.Settle(name, moved, item, IsLocalEntry(name, item), custom: false, changed: item is ILocalEntry { TokenChanged: true });
        }
    }

    private async ValueTask<bool> AwaitRemovedEventAsync<T>(ValueTask<bool> fired, CacheEntryOptions options)
    {
        try
        {
            return await fired.ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (options.Token.IsCancellationRequested)
        {
            return false;
        }
        catch (Exception ex)
        {
            LogInnerCacheRemoveError(ex, Logged(options, typeof(T)));
            return false;
        }
    }

    private ValueTask<bool> RemoveThroughTiersAsync<T>(CacheEntryOptions options) =>
        _replay is null ? RemoveThroughTiersPlainAsync<T>(options) : RemoveThroughTiersNotedAsync<T>(options);

    private async ValueTask<bool> RemoveThroughTiersPlainAsync<T>(CacheEntryOptions options)
    {
        LogClearingLocalCached(Logged(options, typeof(T)));
        try
        {
            // Released before the event, so a slow one does not hold the key's background writes.
            var removed = await _background.WriteAsync(
                options.CacheKey.Name,
                (Cache: this, Options: options),
                static s => s.Cache.RemoveLocal(s.Options.CacheKey.Name),
                static s => s.Cache.ReplaceStoredAsync(s.Options.CacheKey.Name, s, static s => RemoveInnerAsync(s.Cache._innerCache.RemoveAsync<T>(s.Options.CacheKey, s.Options.Token), s.Options.Token)),
                options.Token).ConfigureAwait(false);
            var eventFired = await _eventPublisher.CacheRemovedAsync(options, typeof(T)).ConfigureAwait(false);
            return removed && eventFired;
        }
        catch (OperationCanceledException) when (options.Token.IsCancellationRequested)
        {
            return false;
        }
        catch (Exception ex)
        {
            LogInnerCacheRemoveError(ex, Logged(options, typeof(T)));
            return false;
        }
    }

    private async ValueTask<bool> RemoveThroughTiersNotedAsync<T>(CacheEntryOptions options)
    {
        var ticket = TakeTicket();
        LogClearingLocalCached(Logged(options, typeof(T)));
        try
        {
            // Released before the event, so a slow one does not hold the key's background writes.
            var removed = await _background.WriteAsync(
                options.CacheKey.Name,
                (Cache: this, Options: options),
                static s => s.Cache.RemoveLocal(s.Options.CacheKey.Name),
                static s => s.Cache.ReplaceStoredAsync(s.Options.CacheKey.Name, s, static s => RemoveInnerAsync(s.Cache._innerCache.RemoveAsync<T>(s.Options.CacheKey, s.Options.Token), s.Options.Token)),
                options.Token).ConfigureAwait(false);
            if (!removed)
            {
                NoteRemoval<T>(options, ticket);
            }

            var eventFired = await _eventPublisher.CacheRemovedAsync(options, typeof(T)).ConfigureAwait(false);
            return removed && eventFired;
        }
        catch (OperationCanceledException) when (options.Token.IsCancellationRequested)
        {
            return false;
        }
        catch (Exception ex)
        {
            LogInnerCacheRemoveError(ex, Logged(options, typeof(T)));
            return false;
        }
    }

    private ValueTask<bool> RemoveAsync<T>(CacheEntryOptions options)
    {
        _replay?.Forget(options.CacheKey.Name);
        if (_sharedInner || _background.Counting)
        {
            return RemoveThroughTiersAsync<T>(options);
        }

        // No inner tier to delete from and no write order to keep: the local removal is made here, in no turn.
        LogClearingLocalCached(Logged(options, typeof(T)));
        try
        {
            _background.NoteChange(options.CacheKey.Name);
            RemoveLocal(options.CacheKey.Name);
            var fired = _eventPublisher.CacheRemovedAsync(options, typeof(T));
            return fired.IsCompletedSuccessfully ? fired : AwaitRemovedEventAsync<T>(fired, options);
        }
        catch (Exception ex)
        {
            LogInnerCacheRemoveError(ex, Logged(options, typeof(T)));
            return new(false);
        }
    }

    private async ValueTask<bool> RemoveAsync<T>(CacheEntryOptions[] options, CancellationToken token = default)
    {
        try
        {
            // As the single-key remove does: the local entries go before the inner delete, so a failed one cannot leave them here.
            var removed = await _background.WriteAsync(
                options.Select(o => o.CacheKey.Name),
                (Cache: this, Options: options, Token: token),
                static s =>
                {
                    foreach (var option in s.Options)
                    {
                        s.Cache.RemoveLocal(option.CacheKey.Name);
                    }
                },
                static s => s.Cache.ReplaceStoredAsync(s.Options, static o => o.CacheKey.Name, s, static s => RemoveInnerAsync(s.Cache._innerCache.RemoveAsync<T>(Array.ConvertAll(s.Options, static o => o.CacheKey), s.Token), s.Token)),
                token).ConfigureAwait(false);
            foreach (var option in options)
            {
                _replay?.Forget(option.CacheKey.Name);
                if (!removed)
                {
                    NoteRemoval<T>(option, TakeTicket());
                }
            }

            // Each key's invalidation is sent on its own, so one that fails does not keep the others from the other nodes. Started
            // together, as RemoveManyAsync does: one round trip for the batch, and their doorbells fold into one.
            var published = await AllAsync(options, options.Length, this, static (c, o) => c._eventPublisher.CacheRemovedAsync(o, typeof(T)), static (c, o, ex) => c.LogInnerCacheRemoveError(ex, c.Logged(o, typeof(T)))).ConfigureAwait(false);
            return removed && Array.TrueForAll(published, static p => p);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            return false;
        }
        catch (Exception ex)
        {
            if (_logger.IsEnabled(LogLevel.Warning))
            {
                LogInnerCacheRemoveKeysError(ex, Logged(options, typeof(T)));
            }
            return false;
        }
    }

    private async ValueTask<bool> InternalSetAsync<T>(CacheEntryValue<T>[] cacheEntries, bool innerCacheDisconnected, CachePolicy policy, bool keepRefused, CancellationToken token) =>
        (await SetInnerAsync(cacheEntries, innerCacheDisconnected, policy, keepRefused, token).ConfigureAwait(false)).Kept;

    private ValueTask<(bool Written, bool Kept)> SetInnerAsync<T>(CacheEntryValue<T>[] cacheEntries, bool innerCacheDisconnected, CachePolicy policy, bool keepRefused, CancellationToken token) =>
        SetInnerCoreAsync(cacheEntries, innerCacheDisconnected, policy, keepRefused, default(PlainInnerWriter), token);

    /// <summary>The batch write of the inner tier and its local keep; <typeparamref name="TWriter"/> is today's inner write or the one that hands the anchor.</summary>
    private async ValueTask<(bool Written, bool Kept)> SetInnerCoreAsync<T, TWriter>(CacheEntryValue<T>[] cacheEntries, bool innerCacheDisconnected, CachePolicy policy, bool keepRefused, TWriter call, CancellationToken token)
        where TWriter : struct, IInnerWriter
    {
        try
        {
            var cacheKeyValuePairs = cacheEntries.Select(c => new KeyValuePair<CacheKey, T?>(c.CacheEntry.CacheKey, c.Value)).ToArray();

            if (innerCacheDisconnected)
            {
                if (_logger.IsEnabled(LogLevel.Trace))
                {
                    LogSettingLocalOnlyForCacheKeys(Logged(cacheEntries.Select(o => o.CacheEntry).ToArray(), typeof(T)));
                }
                return (false, Array.TrueForAll(cacheEntries, e => ApplyLocal(e.CacheEntry.CacheKey.Name, (Cache: this, Entry: e, Max: policy.LocalExpirationDisconnected ?? _multiLayerCacheOptions.LocalMaxExpirationDisconnected, Policy: policy), static s => s.Cache.MemorySet(s.Entry.CacheEntry, s.Entry.Value, s.Max, failSafe: s.Policy))));
            }

            foreach (var entry in cacheEntries)
            {
                WatchPeerWrites(entry.CacheEntry.TopicKey);
            }

            return await _background.WriteAsync(
                cacheEntries.Select(c => c.CacheEntry.CacheKey.Name),
                (Cache: this, Entries: cacheEntries, Pairs: cacheKeyValuePairs, Policy: policy, KeepRefused: keepRefused, Call: call, Token: token),
                null,
                static (s, _) => s.Cache.ReplaceStoredAsync(s.Entries, static e => e.CacheEntry.CacheKey.Name, s, static s => s.Cache.SetBatchAsync(s.Entries, s.Pairs, s.Policy, s.KeepRefused, s.Call, s.Token)),
                static (s, set, keeper) =>
                {
                    // Across Redis Cluster slots a write that reports failure can have written some keys, and this node does not hear
                    // its own events; dropped inside the turn, so no other write of these keys lands in between.
                    if (!set && !s.KeepRefused)
                    {
                        s.Cache.RemoveLocal(s.Entries);
                    }

                    return (set, s.Cache.KeepEachAfterInnerWrite(set, s.KeepRefused, s.Policy, (s.Cache, s.Entries, Keeper: keeper, s.Policy), s.Entries.Length, static (x, i, max) => x.Keeper.Local(x.Entries[i].CacheEntry.CacheKey.Name, (x.Cache, e: x.Entries[i], max, x.Policy, x.Keeper), static y => y.Cache.KeepUnlessOverheard(y.Keeper, y.e.CacheEntry, y.e.Value, y.max, y.Policy)), s.Token));
                },
                token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            return (false, false);
        }
        catch (Exception ex)
        {
            LogBatchSetError(ex, cacheEntries);
            return (false, false);
        }
    }

    private async ValueTask<bool> SetBatchAsync<T, TWriter>(CacheEntryValue<T>[] entries, KeyValuePair<CacheKey, T?>[] pairs, CachePolicy policy, bool keepRefused, TWriter call, CancellationToken token)
        where TWriter : struct, IInnerWriter
    {
        try
        {
            // One deadline for the batch, taken from the first entry — every entry in a batch is
            // built from the same resolved expiration. With no entries there is nothing to date,
            // so the write inherits the policy.
            return entries.Length > 0
                ? await call.SetAsync(_innerCache, pairs, entries[0].CacheEntry.Expiration, policy, token).ConfigureAwait(false)
                : await _innerCache.SetAsync<T?>(pairs, policy, token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!keepRefused && token.IsCancellationRequested)
        {
            return false;
        }
        catch (Exception ex) when (keepRefused && !(ex is OperationCanceledException && token.IsCancellationRequested))
        {
            LogBatchSetError(ex, entries);
            return false;
        }
    }

    private void RemoveLocal<T>(CacheEntryValue<T>[] entries)
    {
        foreach (var entry in entries)
        {
            RemoveLocal(entry.CacheEntry.CacheKey.Name);
        }
    }

    private void LogBatchSetError<T>(Exception ex, CacheEntryValue<T>[] cacheEntries)
    {
        if (_logger.IsEnabled(LogLevel.Warning))
        {
            LogInnerCacheSetKeysError(ex, Logged(cacheEntries.Select(o => o.CacheEntry).ToArray(), typeof(T)));
        }
    }

    /// <summary>The local keep of a written value, in the key's local turn: a value that a peer, or a write of this node that overlapped it, may have replaced is dropped instead.</summary>
    private bool KeepUnlessOverheard<T>(BackgroundWrites.Keeper keeper, CacheEntryOptions options, T? value, TimeSpan? maxExpiration, CachePolicy policy, ICacheEntry<T?>? item = null) =>
        keeper.Overheard(options.CacheKey.Name) || keeper.Overlapped(options.CacheKey.Name) ? DropOverheard(options.CacheKey.Name) : MemorySet(options, value, maxExpiration, item, policy);

    /// <summary>Stores the entry locally; with a <paramref name="commit"/> that holds the entry's first store, as a background write's promotion has, it moves that store's deadline instead of storing again.</summary>
    private bool MemorySet<T>(CacheEntryOptions options, T value, TimeSpan? maxExpiration, ICacheEntry<T>? item = null, CachePolicy? policy = null, bool read = true, CachePolicy? failSafe = null, bool inTurn = false, LocalCommit? commit = null)
    {
        var keeps = (failSafe ?? policy)?.FailSafeEnabled == true;
        if (!inTurn && (keeps || StaleOrNull is not null))
        {
            // Fail-safe is in use: the commit and the keep or drop of the key's kept value go together, from the first such write on.
            return InLocalTurn(
                options.CacheKey.Name,
                (Cache: this, Options: options, Value: value, Max: maxExpiration, Item: item, Policy: policy, Read: read, FailSafe: failSafe, Commit: commit),
                static s => s.Cache.MemorySet(s.Options, s.Value, s.Max, s.Item, s.Policy, s.Read, s.FailSafe, inTurn: true, s.Commit));
        }

        // Before the write: kept values dropped all at once from here on are newer than this value.
        var epoch = keeps ? KeepEpoch(options.TopicKey) : 0;
        var change = keeps ? KeepChange(options.CacheKey.Name) : 0;
        if (!LateStillCurrent(options))
        {
            return false;
        }

        item ??= EntryValidators.CreateEntry(_cacheEntryFactory, value, options.Expiration, options.Metadata as EntryValidators);
        var target = RefreshTarget(RefreshReader<T>.Instance, policy, item);
        Track(item, target is not null);
        if (target is not null && read)
        {
            MarkRead(item);
        }

        // Under fail-safe the entry's leaving is always told: its expiry gives its kept value a size in a limited tier, and settles a late keep in any tier.
        // The second store it saves would build the entry's token, callbacks and eviction anew, and evict the first as replaced.
        var kept = (commit?.Entry is not null && _localMemorySetter.TryExtend(options, item, commit, maxExpiration, out var localDeadline, out var size))
            || _localMemorySetter.Set(options, item, typeof(T), maxExpiration, target, out localDeadline, out size, keeps ? StaleOrNull : null, commit);
        KeepStale(options.CacheKey.Name, options.TopicKey, item, localDeadline, size, epoch, change, kept ? failSafe ?? policy : null);
        return kept;
    }
}
