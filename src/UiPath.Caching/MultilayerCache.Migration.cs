namespace UiPath.Caching;

internal sealed partial class MultilayerCache
{
    /// <summary>Awaits the store write, never the background path; the outcome is the inner tier's, and a failed announcement or local keep after a committed write stays committed. An inner tier without <see cref="IMigrationCache"/> reports <see cref="StoreOutcome.Committed"/> for a true <c>SetAsync</c> and <see cref="StoreOutcome.Unknown"/> otherwise.</summary>
    public ValueTask<StoreOutcome> WriteAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default)
    {
        if (token.IsCancellationRequested)
        {
            return new ValueTask<StoreOutcome>(StoreOutcome.NotSent);
        }

        return _replay is null ? WritePlainAsync(cacheKey, value, expiration, policy, token) : WriteNotedAsync(cacheKey, value, expiration, policy, token);
    }

    /// <summary>The inner tier's own create outcome; an added or unknown create drops this node's copy and announces a removal. Without <see cref="IMigrationCache"/> the inner tier answers only true or false, and false is <see cref="AddOutcome.Unknown"/>, since it may hide a lost reply; a local-only cache has no reply to lose, so its false is <see cref="AddOutcome.Exists"/>.</summary>
    public async ValueTask<AddOutcome> TryCreateAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default)
    {
        if (token.IsCancellationRequested || (_sharedInner && GetInnerCacheDisconnected()))
        {
            return AddOutcome.NotSent;
        }

        try
        {
            NotCacheableException.ThrowIfNotCacheable<T>();
            if (!_sharedInner)
            {
                return await TryAddAsync(cacheKey, value, expiration, policy, token).ConfigureAwait(false) ? AddOutcome.Added : AddOutcome.Exists;
            }

            if (_innerCache is not IMigrationCache migration)
            {
                return await TryAddAsync(cacheKey, value, expiration, policy, token).ConfigureAwait(false) ? AddOutcome.Added : AddOutcome.Unknown;
            }

            var options = _entryBuilder.BuildEntryOptions<T>(cacheKey, GetExpiration(expiration), token);
            var stored = StoredFill(options.CacheKey.Name);
            var outcome = await migration.TryCreateAsync(options.CacheKey, value, expiration, policy ?? _defaultPolicy, token).ConfigureAwait(false);
            FillReplaced(options.CacheKey.Name, stored, outcome == AddOutcome.Added);
            if (outcome is AddOutcome.Added or AddOutcome.Unknown)
            {
                _replay?.Forget(options.CacheKey.Name);
                RemoveLocal(options.CacheKey.Name);
                await _eventPublisher.CacheRemovedAsync(options, typeof(T), EventCause.Write).ConfigureAwait(false);
            }

            return outcome;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && !(ex is OperationCanceledException && token.IsCancellationRequested))
        {
            LogInnerCacheSetError(ex, Logged(cacheKey, typeof(T)));
            return AddOutcome.Unknown;
        }
    }

    /// <summary>Awaits the store delete; the outcome is the inner tier's, and a failed announcement after a committed delete stays committed. An inner tier without <see cref="IMigrationCache"/> reports <see cref="StoreOutcome.Committed"/> for a true <c>RemoveAsync</c> and <see cref="StoreOutcome.Unknown"/> otherwise.</summary>
    public ValueTask<StoreOutcome> DeleteAsync<T>(CacheKey cacheKey, CancellationToken token = default)
    {
        if (token.IsCancellationRequested)
        {
            return new ValueTask<StoreOutcome>(StoreOutcome.NotSent);
        }

        return _replay is null ? DeletePlainAsync<T>(cacheKey, token) : DeleteNotedAsync<T>(cacheKey, token);
    }

    private async ValueTask<StoreOutcome> DeletePlainAsync<T>(CacheKey cacheKey, CancellationToken token)
    {
        if (_sharedInner && GetInnerCacheDisconnected())
        {
            return StoreOutcome.NotSent;
        }

        if (!_sharedInner)
        {
            return await RemoveAsync<T>(cacheKey, token).ConfigureAwait(false) ? StoreOutcome.Committed : StoreOutcome.Failed;
        }

        var sink = new StoreSink();
        try
        {
            NotCacheableException.ThrowIfNotCacheable<T>();
            await RemoveRecordedAsync<T>(_entryBuilder.BuildEntryOptions<T>(cacheKey, default, token), sink).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogInnerCacheRemoveError(ex, Logged(cacheKey, typeof(T)));
        }

        return sink.Outcome ?? StoreOutcome.NotSent;
    }

    private async ValueTask<StoreOutcome> DeleteNotedAsync<T>(CacheKey cacheKey, CancellationToken token)
    {
        if (_sharedInner && GetInnerCacheDisconnected())
        {
            return NoteDownRemoval<T>(cacheKey, token) ? StoreOutcome.Unknown : StoreOutcome.NotSent;
        }

        if (!_sharedInner)
        {
            return await RemoveAsync<T>(cacheKey, token).ConfigureAwait(false) ? StoreOutcome.Committed : StoreOutcome.Failed;
        }

        var sink = new StoreSink();
        var ticket = TakeTicket();
        try
        {
            NotCacheableException.ThrowIfNotCacheable<T>();
            var options = _entryBuilder.BuildEntryOptions<T>(cacheKey, default, token);
            _replay?.Forget(options.CacheKey.Name);
            await RemoveRecordedAsync<T>(options, sink).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogInnerCacheRemoveError(ex, Logged(cacheKey, typeof(T)));
        }

        var outcome = sink.Outcome ?? StoreOutcome.NotSent;
        return outcome == StoreOutcome.NotSent && NoteSeamRemoval<T>(cacheKey, ticket, token) ? StoreOutcome.Unknown : outcome;
    }

    private async ValueTask<StoreOutcome> WritePlainAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token)
    {
        if (_sharedInner && GetInnerCacheDisconnected())
        {
            return StoreOutcome.NotSent;
        }

        if (!_sharedInner)
        {
            return await WriteLocallyAsync(cacheKey, value, expiration, policy, token).ConfigureAwait(false);
        }

        // The seam of an inner tier that has one is plain; the inner set beside it hands its anchor on.
        if (_innerCache is not IMigrationCache && TakesAnchor)
        {
            return await WriteAnchoredAsync(cacheKey, value, expiration, policy, token).ConfigureAwait(false);
        }

        var sink = new StoreSink();
        try
        {
            NotCacheableException.ThrowIfNotCacheable<T>();
            var options = _entryBuilder.BuildEntryOptions<T>(cacheKey, GetExpiration(expiration), token);
            if (value is null && !_multiLayerCacheOptions.CacheNullValues)
            {
                await RemoveRecordedAsync<T>(options, sink).ConfigureAwait(false);
            }
            else
            {
                LogReplacingCachedKey(Logged(options, typeof(T)));
                var (written, counted) = await SetRecordedAsync(options, value, policy ?? _defaultPolicy, sink).ConfigureAwait(false);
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

    // A write the down tier did not take is noted when it can be, and then reported unknown, since it may still land: a caller that falls back on not sent would otherwise write twice.
    private async ValueTask<StoreOutcome> WriteNotedAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token)
    {
        if (_sharedInner && GetInnerCacheDisconnected())
        {
            return NoteDownWrite(cacheKey, value, expiration, policy, token) ? StoreOutcome.Unknown : StoreOutcome.NotSent;
        }

        if (!_sharedInner)
        {
            return await WriteLocallyAsync(cacheKey, value, expiration, policy, token).ConfigureAwait(false);
        }

        // The seam of an inner tier that has one is plain; the inner set beside it hands its anchor on.
        if (_innerCache is not IMigrationCache && TakesAnchor)
        {
            return await WriteAnchoredAsync(cacheKey, value, expiration, policy, token).ConfigureAwait(false);
        }

        var sink = new StoreSink();
        var ticket = TakeTicket();
        try
        {
            NotCacheableException.ThrowIfNotCacheable<T>();
            var options = _entryBuilder.BuildEntryOptions<T>(cacheKey, GetExpiration(expiration), token);
            _replay?.Forget(options.CacheKey.Name);
            if (value is null && !_multiLayerCacheOptions.CacheNullValues)
            {
                await RemoveRecordedAsync<T>(options, sink).ConfigureAwait(false);
            }
            else
            {
                LogReplacingCachedKey(Logged(options, typeof(T)));
                var (written, counted) = await SetRecordedAsync(options, value, policy ?? _defaultPolicy, sink).ConfigureAwait(false);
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

        var outcome = sink.Outcome ?? StoreOutcome.NotSent;
        return outcome == StoreOutcome.NotSent && NoteSeamWrite(cacheKey, value, expiration, policy, ticket, token) ? StoreOutcome.Unknown : outcome;
    }

    private async ValueTask<StoreOutcome> WriteLocallyAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token)
    {
        try
        {
            var kept = await SetCoreAsync(cacheKey, value, GetExpiration(expiration), policy ?? _defaultPolicy, token).ConfigureAwait(false);
            return kept ? StoreOutcome.Committed : StoreOutcome.Failed;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogInnerCacheSetError(ex, Logged(cacheKey, typeof(T)));
            return StoreOutcome.Failed;
        }
    }

    /// <summary>The ordered inner write of <c>SetAsync</c> with the sink handed to the inner store call only.</summary>
    private ValueTask<(bool Written, VersionedWrite Counted)> SetRecordedAsync<T>(CacheEntryOptions options, T? value, CachePolicy policy, StoreSink sink) =>
        SetRecordedAsync(options, value, policy, sink, default(PlainInnerWriter));

    /// <summary>The recorded store write and its local keep; <typeparamref name="TWriter"/> is today's write through the seam or the one that hands the anchor.</summary>
    private async ValueTask<(bool Written, VersionedWrite Counted)> SetRecordedAsync<T, TWriter>(CacheEntryOptions options, T? value, CachePolicy policy, StoreSink sink, TWriter call)
        where TWriter : struct, IInnerWriter
    {
        try
        {
            WatchPeerWrites(options.TopicKey);
            var (written, _, counted) = await _background.WriteAsync(
                options.CacheKey.Name,
                (Cache: this, Shape: new CacheShape<T>(this), Options: options, Value: value, Policy: policy, Sink: sink, Call: call),
                null,
                static (s, _) => s.Cache.ReplaceStoredAsync(s.Options.CacheKey.Name, s, static s => s.Cache.WriteRecordedAsync(s.Options, s.Value, s.Policy, s.Sink, s.Call)),
                static (s, written, keeper) => (written, s.Cache.KeepAfterInnerWrite(written, false, s.Policy, (s.Shape, s.Options, s.Value, Keeper: keeper, Written: written, s.Policy), static (x, max) => x.Shape.KeepWritten(x.Keeper, x.Options, x.Value, max, null, x.Shape.Version(x.Written), x.Policy), s.Options.Token), s.Shape.Counted(written)),
                options.Token).ConfigureAwait(false);
            return (written, counted);
        }
        catch (OperationCanceledException) when (options.Token.IsCancellationRequested)
        {
            return (false, default);
        }
        catch (Exception ex)
        {
            LogInnerCacheSetError(ex, Logged(options, typeof(T)));
            return (false, default);
        }
    }

    private async ValueTask<bool> WriteRecordedAsync<T, TWriter>(CacheEntryOptions options, T? value, CachePolicy policy, StoreSink sink, TWriter call)
        where TWriter : struct, IInnerWriter
    {
        try
        {
            if (!LateStillCurrent(options))
            {
                return false;
            }

            StoreOutcome outcome;
            if (_innerCache is IMigrationCache migration)
            {
                outcome = await migration.WriteAsync<T?>(options.CacheKey, value, options.Expiration, policy, options.Token).ConfigureAwait(false);
            }
            else
            {
                outcome = await call.SetAsync(_innerCache, options.CacheKey, value, options.Expiration, policy, options.Token).ConfigureAwait(false) ? StoreOutcome.Committed : StoreOutcome.Unknown;
            }

            sink.Record(outcome);
            return outcome == StoreOutcome.Committed;
        }
        catch (Exception)
        {
            sink.Record(StoreOutcome.Unknown);
            throw;
        }
    }

    /// <summary>The ordered removal of <c>RemoveAsync</c> with the sink handed to the inner store call only.</summary>
    private async ValueTask RemoveRecordedAsync<T>(CacheEntryOptions options, StoreSink sink)
    {
        LogClearingLocalCached(Logged(options, typeof(T)));
        try
        {
            await _background.WriteAsync(
                options.CacheKey.Name,
                (Cache: this, Options: options, Sink: sink),
                static s => s.Cache.RemoveLocal(s.Options.CacheKey.Name),
                static s => s.Cache.ReplaceStoredAsync(s.Options.CacheKey.Name, s, static s => s.Cache.DeleteRecordedAsync<T>(s.Options, s.Sink)),
                options.Token).ConfigureAwait(false);
            await _eventPublisher.CacheRemovedAsync(options, typeof(T)).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (options.Token.IsCancellationRequested)
        {
            // A cancelled delete may have landed; the sink already says so.
        }
        catch (Exception ex)
        {
            LogInnerCacheRemoveError(ex, Logged(options, typeof(T)));
        }
    }

    private async ValueTask<bool> DeleteRecordedAsync<T>(CacheEntryOptions options, StoreSink sink)
    {
        try
        {
            StoreOutcome outcome;
            if (_innerCache is IMigrationCache migration)
            {
                outcome = await migration.DeleteAsync<T>(options.CacheKey, options.Token).ConfigureAwait(false);
            }
            else
            {
                outcome = await _innerCache.RemoveAsync<T>(options.CacheKey, options.Token).ConfigureAwait(false) ? StoreOutcome.Committed : StoreOutcome.Unknown;
            }

            sink.Record(outcome);
            return outcome == StoreOutcome.Committed;
        }
        catch (Exception)
        {
            sink.Record(StoreOutcome.Unknown);
            throw;
        }
    }
}
