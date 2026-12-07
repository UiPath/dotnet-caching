using UiPath.Caching.Serialization;

namespace UiPath.Caching.Redis;

internal sealed partial class RedisCache
{
    public ValueTask<T?> GetOrAddAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<T?>> generator, CachePolicy? policy, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(generator);
        return GetOrAddCoreAsync<T, Func<CancellationToken, Task<T?>>>(cacheKey, generator, static (g, ct) => g(ct), PolicyDuration(policy), policy, token);
    }

    public ValueTask<T?> GetOrAddAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<T?>> generator, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(generator);
        return EntryMetadataEnabled
            ? GetOrAddCoreAsync<T, Func<CancellationToken, Task<T?>>>(cacheKey, generator, static (g, ct) => g(ct), CallerDurationAnchored(expiration, out var anchor), policy, token, expiration, anchor)
            : GetOrAddCoreAsync<T, Func<CancellationToken, Task<T?>>>(cacheKey, generator, static (g, ct) => g(ct), CallerDuration(expiration), policy, token);
    }

    public ValueTask<T?> GetOrAddAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<T?>> generator, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(generator);
        return GetOrAddCoreAsync<T, Func<CancellationToken, Task<T?>>>(cacheKey, generator, static (g, ct) => g(ct), CallerDuration(expiration), policy, token);
    }

    public ValueTask<T?> GetOrAddAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, CachePolicy? policy, CancellationToken token = default) =>
        GetOrAddCoreAsync(cacheKey, state, generator, PolicyDuration(policy), policy, token);

    public ValueTask<T?> GetOrAddAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) =>
        GetOrAddCoreAsync(cacheKey, state, generator, CallerDuration(expiration), policy, token);

    public ValueTask<T?> GetOrAddAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) =>
        EntryMetadataEnabled
            ? GetOrAddCoreAsync(cacheKey, state, generator, CallerDurationAnchored(expiration, out var anchor), policy, token, expiration, anchor)
            : GetOrAddCoreAsync(cacheKey, state, generator, CallerDuration(expiration), policy, token);

    /// <inheritdoc cref="ICache.GetOrAddAsync{T, TState}(KeyValuePair{CacheKey, TState}[], Func{TState[], CancellationToken, Task{KeyValuePair{TState, T}[]}}, CachePolicy?, CancellationToken)"/>
    public ValueTask<KeyValuePair<TState, T?>[]> GetOrAddAsync<T, TState>(KeyValuePair<CacheKey, TState>[] entries, Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, CachePolicy? policy, CancellationToken token = default)
        where TState : notnull =>
        GetOrAddBatchAsync(entries, generator, (pairs, t) => SetAsync(pairs, policy, t), default, policy, token);

    /// <inheritdoc cref="ICache.GetOrAddAsync{T, TState}(KeyValuePair{CacheKey, TState}[], Func{TState[], CancellationToken, Task{KeyValuePair{TState, T}[]}}, CachePolicy?, CancellationToken)"/>
    public ValueTask<KeyValuePair<TState, T?>[]> GetOrAddAsync<T, TState>(KeyValuePair<CacheKey, TState>[] entries, Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default)
        where TState : notnull =>
        GetOrAddBatchAsync(entries, generator, (pairs, t) => SetAsync(pairs, expiration, policy, t), new StoreLifetime(CallerDuration(expiration)), policy, token);

    /// <inheritdoc cref="ICache.GetOrAddAsync{T, TState}(KeyValuePair{CacheKey, TState}[], Func{TState[], CancellationToken, Task{KeyValuePair{TState, T}[]}}, CachePolicy?, CancellationToken)"/>
    public ValueTask<KeyValuePair<TState, T?>[]> GetOrAddAsync<T, TState>(KeyValuePair<CacheKey, TState>[] entries, Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default)
        where TState : notnull =>
        EntryMetadataEnabled
            ? GetOrAddBatchAnchored(entries, generator, expiration, policy, token)
            : GetOrAddBatchAsync(entries, generator, (pairs, t) => SetAsync(pairs, expiration, policy, t), new StoreLifetime(expiration), policy, token);

    public ValueTask<KeyValuePair<TState, T?>[]> GetOrAddAsync<T, TState, TArg>(KeyValuePair<CacheKey, TState>[] entries, TArg argument, Func<TArg, TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, CachePolicy? policy, CancellationToken token = default)
        where TState : notnull =>
        GetOrAddBatchAsync(entries, argument, generator, (pairs, t) => SetAsync(pairs, policy, t), default, policy, token);

    public ValueTask<KeyValuePair<TState, T?>[]> GetOrAddAsync<T, TState, TArg>(KeyValuePair<CacheKey, TState>[] entries, TArg argument, Func<TArg, TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default)
        where TState : notnull =>
        GetOrAddBatchAsync(entries, argument, generator, (pairs, t) => SetAsync(pairs, expiration, policy, t), new StoreLifetime(CallerDuration(expiration)), policy, token);

    public ValueTask<KeyValuePair<TState, T?>[]> GetOrAddAsync<T, TState, TArg>(KeyValuePair<CacheKey, TState>[] entries, TArg argument, Func<TArg, TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default)
        where TState : notnull =>
        EntryMetadataEnabled
            ? GetOrAddBatchAnchored(entries, argument, generator, expiration, policy, token)
            : GetOrAddBatchAsync(entries, argument, generator, (pairs, t) => SetAsync(pairs, expiration, policy, t), new StoreLifetime(expiration), policy, token);

    public ValueTask<T?> GetOrAddWithExpirationAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<GeneratedValue<T>>> generator, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        ArgumentNullException.ThrowIfNull(generator);
        var format = FormatFor(policy, forWrite: true, alsoReads: true);
        var frame = FrameFor(policy);
        if (!frame.IsNone)
        {
            return format.IsDefault
                ? GetOrAddGeneratedAsync(cacheKey, ToRedisKey(cacheKey, token), generator, static (g, ct) => g(ct), policy, new FramedFormat<PlainFormat>(default, frame), token)
                : GetOrAddGeneratedAsync(cacheKey, ToRedisKey(cacheKey, token), generator, static (g, ct) => g(ct), policy, new FramedFormat<ValueFormat>(format, frame), token);
        }

        return format.IsDefault
            ? GetOrAddGeneratedAsync(cacheKey, ToRedisKey(cacheKey, token), generator, static (g, ct) => g(ct), policy, default(PlainFormat), token)
            : GetOrAddGeneratedAsync(cacheKey, ToRedisKey(cacheKey, token), generator, static (g, ct) => g(ct), policy, format, token);
    }

    public ValueTask<T?> GetOrAddWithExpirationAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<GeneratedValue<T>>> generator, CachePolicy? policy, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        ArgumentNullException.ThrowIfNull(generator);
        var format = FormatFor(policy, forWrite: true, alsoReads: true);
        var frame = FrameFor(policy);
        if (!frame.IsNone)
        {
            return format.IsDefault
                ? GetOrAddGeneratedAsync(cacheKey, ToRedisKey(cacheKey, token), state, generator, policy, new FramedFormat<PlainFormat>(default, frame), token)
                : GetOrAddGeneratedAsync(cacheKey, ToRedisKey(cacheKey, token), state, generator, policy, new FramedFormat<ValueFormat>(format, frame), token);
        }

        return format.IsDefault
            ? GetOrAddGeneratedAsync(cacheKey, ToRedisKey(cacheKey, token), state, generator, policy, default(PlainFormat), token)
            : GetOrAddGeneratedAsync(cacheKey, ToRedisKey(cacheKey, token), state, generator, policy, format, token);
    }

    /// <summary>The batch get-or-add of an instant with the option on: the anchor is taken where the store lifetime is built, and the store hands it on. A twin closure, so today's keeps its size.</summary>
    private ValueTask<KeyValuePair<TState, T?>[]> GetOrAddBatchAnchored<T, TState>(KeyValuePair<CacheKey, TState>[] entries, Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token)
        where TState : notnull
    {
        var lifetime = StoreLifetime.AnchoredAt(this, expiration);
        return GetOrAddBatchAsync(entries, generator, (pairs, t) => SetCoreAsync(pairs, CallerDuration(expiration), policy, t, expiration, lifetime.Anchor), lifetime, policy, token);
    }

    private ValueTask<KeyValuePair<TState, T?>[]> GetOrAddBatchAnchored<T, TState, TArg>(KeyValuePair<CacheKey, TState>[] entries, TArg argument, Func<TArg, TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token)
        where TState : notnull
    {
        var lifetime = StoreLifetime.AnchoredAt(this, expiration);
        return GetOrAddBatchAsync(entries, argument, generator, (pairs, t) => SetCoreAsync(pairs, CallerDuration(expiration), policy, t, expiration, lifetime.Anchor), lifetime, policy, token);
    }

    private ValueTask<KeyValuePair<TState, T?>[]> GetOrAddBatchAsync<T, TState>(
        KeyValuePair<CacheKey, TState>[] entries,
        Func<TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator,
        Func<KeyValuePair<CacheKey, T?>[], CancellationToken, ValueTask<bool>> setAsync,
        StoreLifetime lifetime,
        CachePolicy? policy,
        CancellationToken token)
        where TState : notnull
    {
        ArgumentNullException.ThrowIfNull(generator);
        return GetOrAddBatchAsync(entries, generator, DirectBatch<T, TState>.Invoke, setAsync, lifetime, policy, token);
    }

    private ValueTask<KeyValuePair<TState, T?>[]> GetOrAddBatchAsync<T, TState, TArg>(
        KeyValuePair<CacheKey, TState>[] entries,
        TArg argument,
        Func<TArg, TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator,
        Func<KeyValuePair<CacheKey, T?>[], CancellationToken, ValueTask<bool>> setAsync,
        StoreLifetime lifetime,
        CachePolicy? policy,
        CancellationToken token)
        where TState : notnull
    {
        ArgumentNullException.ThrowIfNull(generator);
        var wrappedGenerator = WrapBatchWithFactoryTimeout(entries, generator, (policy ?? DefaultPolicy)?.FactoryTimeout);
        return _tombstoneGrace is null
            ? BatchGetOrAdd.RunAsync(this, entries, argument, wrappedGenerator, setAsync, _cacheNullValues, policy, token)
            : GetOrAddFencedBatchAsync(entries, argument, wrappedGenerator, lifetime, policy, token);
    }

    private Func<TArg, TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> WrapBatchWithFactoryTimeout<T, TState, TArg>(
        KeyValuePair<CacheKey, TState>[] entries,
        Func<TArg, TState[], CancellationToken, Task<KeyValuePair<TState, T?>[]>> generator,
        TimeSpan? factoryTimeout)
        where TState : notnull
    {
        if (factoryTimeout is null || factoryTimeout.Value <= TimeSpan.Zero || entries is not { Length: > 0 })
        {
            return generator;
        }
        return (argument, states, token) => FactoryTimeout.RunAsync(
            t => generator(argument, states, t),
            factoryTimeout,
            CompositeCacheKey.For(Array.ConvertAll(entries, e => e.Key)),
            Name,
            Telemetry,
            token,
            clock: Clock);
    }

    private ValueTask<T?> GetOrAddCoreAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, TimeSpan duration, CachePolicy? policy, CancellationToken token, DateTimeOffset? until = null, WriteAnchor anchor = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        ArgumentNullException.ThrowIfNull(generator);
        var redisKey = ToRedisKey(cacheKey, token);
        var format = FormatFor(policy, forWrite: true, alsoReads: true);
        var frame = FrameFor(policy);
        if (!frame.IsNone)
        {
            frame = frame with { Until = until, Anchor = anchor };
            return format.IsDefault
                ? GetOrAddInternalAsync(cacheKey, redisKey, state, generator, policy ?? DefaultPolicy, duration, new FramedFormat<PlainFormat>(default, frame), token)
                : GetOrAddInternalAsync(cacheKey, redisKey, state, generator, policy ?? DefaultPolicy, duration, new FramedFormat<ValueFormat>(format, frame), token);
        }

        return format.IsDefault
            ? GetOrAddInternalAsync(cacheKey, redisKey, state, generator, policy ?? DefaultPolicy, duration, default(PlainFormat), token)
            : GetOrAddInternalAsync(cacheKey, redisKey, state, generator, policy ?? DefaultPolicy, duration, format, token);
    }

    private ValueTask<T?> GetOrAddInternalAsync<T, TState, TFormat>(CacheKey cacheKey, RedisKey redisKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, CachePolicy policy, TimeSpan expiration, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var shared = ShareGenerationAsync<T, (RedisCache Cache, CacheKey Key, RedisKey RedisKey, TState State, Func<TState, CancellationToken, Task<T?>> Generator, TimeSpan? FactoryTimeout, TimeSpan Expiration, TFormat Format)>(
            redisKey,
            (this, cacheKey, redisKey, state, generator, policy.FactoryTimeout, expiration, format),
            static (args, run) => args.Cache.GenerateAndStoreAsync(args.Key, args.RedisKey, args.State, args.Generator, args.FactoryTimeout, args.Expiration, args.Format, run),
            token);
        return WantsFailureFallback(policy) ? OrStaleAsync(shared, redisKey, format, policy, token) : shared;
    }

    /// <summary>The work of a shared run, which ends the run itself (see <see cref="IInFlightEnd{TResult}"/>): out of the table with its result or failure before its task completes.</summary>
    private async ValueTask<T?> GenerateAndStoreAsync<T, TState, TFormat>(CacheKey cacheKey, RedisKey redisKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, TimeSpan? factoryTimeout, TimeSpan expiration, TFormat format, IInFlightEnd<T?> run)
        where TFormat : struct, IValueFormat
    {
        T? ret;
        try
        {
            var token = run.Token;
            // The one read of the run: every caller of the key shares it, a hit or a miss. Inlined rather than awaited
            // through ReadGetOrAddProbeAsync, so a hit runs one async frame fewer; a change to one goes in both.
            token.ThrowIfCancellationRequested();
            var found = false;
            T? cached = default;
            if (IsConnected)
            {
                var operation = StartOperation<T>(nameof(GetOrAddAsync));
                try
                {
                    // Under a format with a window the first read is the anchored one, so a hit costs one round trip. Under the client's clock it is one GET to the primary, whatever the window.
                    var value = await ReadValueForWindowAsync(redisKey, format.Frame.Window, token).ConfigureAwait(false);
                    (found, cached, var unreadable) = InterpretReadResult<T, TFormat>(redisKey, value, FirstReadLife(format.Frame.Window), format, out _, out var frame);
                    if (frame.ReadAgain)
                    {
                        value = await ReadJudgedAsync(redisKey, token).ConfigureAwait(false);
                        (found, cached, unreadable) = InterpretReadResult<T, TFormat>(redisKey, value, KeyLife.Judged, format, out _, out frame);
                    }

                    // A value out of a frame with a window has no deadline a later read could prove, so a joined result call reads none.
                    run.ExpirationUnread = found && !frame.Windowed;
                    if (unreadable != 0)
                    {
                        await RemoveUnreadableAsync<T>(redisKey, value, unreadable, token).ConfigureAwait(false);
                    }

                    operation.Stop();
                }
                catch (OperationCanceledException) when (token.IsCancellationRequested)
                {
                    operation.Cancel();
                    throw;
                }
                catch (Exception ex) when (format.Handles(ex))
                {
                    operation.Stop();
                    LogRedisCacheException(ex);
                }
                finally
                {
                    TrackRead(operation, found, redisKey);
                }
            }

            // The probe reads no TTL; a result call that joined this run reads it itself, unless the value came out of a frame with a window.
            ret = cached;
            if (!found)
            {
                LogCacheMissed(Logged(cacheKey, redisKey, typeof(T)));
                ret = await GenerateOrFillAsync(cacheKey, redisKey, state, generator, factoryTimeout, expiration, format, run, token).ConfigureAwait(false);

                // The framed branch reports the instant of its frame, set by the store itself.
                if (ShouldStoreGenerated(ret)
                    && await StoreGeneratedForFormatAsync(cacheKey, redisKey, ret, expiration, format, run, token).ConfigureAwait(false)
                    && NeverFramed<TFormat>())
                {
                    run.Expiration = StoredDeadline(expiration);
                }
            }
        }
        catch (Exception ex)
        {
            run.Fail(ex);
            throw;
        }

        run.Complete(ret);
        return ret;
    }

    private Task<T?> GenerateOrFillAsync<T, TState, TFormat>(CacheKey cacheKey, RedisKey redisKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, TimeSpan? factoryTimeout, TimeSpan expiration, TFormat format, IInFlightEnd<T?> run, CancellationToken token)
        where TFormat : struct, IValueFormat =>
        _tombstoneGrace is null
            ? RunGeneratorAsync(cacheKey, state, generator, factoryTimeout, token)
            : GenerateAndFillAsync(cacheKey, redisKey, state, generator, factoryTimeout, expiration, format, run);

    private ValueTask<bool> StoreGeneratedForFormatAsync<T, TFormat>(CacheKey cacheKey, RedisKey redisKey, T? value, TimeSpan expiration, TFormat format, IInFlightEnd<T?> run, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        if (NeverFramed<TFormat>())
        {
            return SetInternalAsync(cacheKey, redisKey, value, expiration, format, token);
        }

        return StoreGeneratedAsync(cacheKey, redisKey, value, expiration, format, run, token);
    }

    private bool ShouldStoreGenerated<T>(T? value) => _tombstoneGrace is null && (!IsDefault(value) || _cacheNullValues);

    /// <summary>One run per Redis key and type: concurrent callers join the run in progress, which reads Redis once and generates only on a miss, and share its result or failure; it runs on its own token, cancelled once every caller has cancelled. Keyed by the Redis key, not the cache key, which a strategy may map to different Redis keys, and by value, so a prefixed key is never rendered to a string. The work ends the run itself, so the caller that started it awaits the work's own task. A get-or-add and a result call join the same run under either <see cref="RedisCacheOptions.FrameClock"/>, and a joiner takes the verdict of the run's read.</summary>
    private ValueTask<T?> ShareGenerationAsync<T, TArgs>(RedisKey redisKey, TArgs args, Func<TArgs, IInFlightEnd<T?>, ValueTask<T?>> work, CancellationToken token) =>
        ShareGenerationAsync(redisKey, args, work, token, out _);

    /// <summary>As <see cref="ShareGenerationAsync{T, TArgs}(RedisKey, TArgs, Func{TArgs, IInFlightEnd{T}, ValueTask{T}}, CancellationToken)"/>, also handing back the run, whose <see cref="IInFlightRun.Expiration"/> is what the starter stored.</summary>
    private ValueTask<T?> ShareGenerationAsync<T, TArgs>(RedisKey redisKey, TArgs args, Func<TArgs, IInFlightEnd<T?>, ValueTask<T?>> work, CancellationToken token, out IInFlightRun flight) =>
        GenerationsOf<T>().StartOrJoinAsync(new HashedRedisKey(redisKey), (Args: args, Work: work), static (state, run) => state.Work(state.Args, run), token, out _, out flight);

    /// <summary>The runs of one value type, so a result needs no box and no cast.</summary>
    private InFlight<HashedRedisKey, T?> GenerationsOf<T>() =>
        (InFlight<HashedRedisKey, T?>)_generations.GetOrAdd(typeof(T), static _ => new InFlight<HashedRedisKey, T?>());

    private ValueTask<T?> GetOrAddGeneratedAsync<T, TState, TFormat>(CacheKey cacheKey, RedisKey redisKey, TState state, Func<TState, CancellationToken, Task<GeneratedValue<T>>> generator, CachePolicy? policy, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        var shared = ShareGenerationAsync<T, (RedisCache Cache, CacheKey Key, RedisKey RedisKey, TState State, Func<TState, CancellationToken, Task<GeneratedValue<T>>> Generator, CachePolicy? Policy, TFormat Format)>(
            redisKey,
            (this, cacheKey, redisKey, state, generator, policy, format),
            static (args, run) => args.Cache.GenerateExpiringAndStoreAsync(args.Key, args.RedisKey, args.State, args.Generator, args.Policy, args.Format, run),
            token);
        var resolved = policy ?? DefaultPolicy;
        return WantsFailureFallback(resolved) ? OrStaleAsync(shared, redisKey, format, resolved, token) : shared;
    }

    /// <summary>As <see cref="GenerateAndStoreAsync{T, TState, TFormat}"/>, for a generator that returns the value's deadline; ends the run itself.</summary>
    private async ValueTask<T?> GenerateExpiringAndStoreAsync<T, TState, TFormat>(CacheKey cacheKey, RedisKey redisKey, TState state, Func<TState, CancellationToken, Task<GeneratedValue<T>>> generator, CachePolicy? policy, TFormat format, IInFlightEnd<T?> run)
        where TFormat : struct, IValueFormat
    {
        T? ret;
        try
        {
            var token = run.Token;
            var (found, cached, windowed) = await ReadGetOrAddProbeAsync<T, TFormat>(redisKey, format, token).ConfigureAwait(false);
            if (found)
            {
                // The probe reads no TTL; a result call that joined this run reads it itself, unless the value came out of a frame with a window.
                run.ExpirationUnread = !windowed;
                ret = cached;
            }
            else
            {
                LogCacheMissed(Logged(cacheKey, redisKey, typeof(T)));
                var generated = await GenerateOrFillExpiringAsync(cacheKey, redisKey, state, generator, policy, format, run, token).ConfigureAwait(false);
                if (generated.Storage != GeneratedStorage.Both)
                {
                    // No local tier here: a value that asks for less than both tiers is kept nowhere.
                    await DropStaleCopyIfSkippedAsync(redisKey, generated, policy, token).ConfigureAwait(false);
                }
                else if (_tombstoneGrace is null && !NeverFramed<TFormat>())
                {
                    await StoreExpiringForWindowAsync(cacheKey, redisKey, generated, policy, format, run, token).ConfigureAwait(false);
                }
                else if (_tombstoneGrace is null && PlainLifetime(generated, policy) is { } lifetime
                    && await SetInternalAsync(cacheKey, redisKey, generated.Value, lifetime, format, token).ConfigureAwait(false))
                {
                    run.Expiration = StoredDeadline(lifetime);
                }

                ret = generated.Value;
            }
        }
        catch (Exception ex)
        {
            run.Fail(ex);
            throw;
        }

        run.Complete(ret);
        return ret;
    }

    /// <summary>The lifetime of an unframed store of a generated value: none for a null the cache does not keep, or an instant that passed.</summary>
    private TimeSpan? PlainLifetime<T>(GeneratedValue<T> generated, CachePolicy? policy)
    {
        if (IsDefault(generated.Value) && !_cacheNullValues)
        {
            return null;
        }

        return generated.Expiration is { } expiration ? Remaining(expiration) : PolicyDuration(policy);
    }

    /// <summary>
    /// A value kept nowhere that skips fail-safe removes the expired copy the key may still hold, which a fallback would otherwise serve again; with
    /// no window, no skip, or a policy that keeps no expired copy in Redis, nothing. An undefined storage throws.
    /// </summary>
    private ValueTask DropStaleCopyIfSkippedAsync<T>(RedisKey redisKey, GeneratedValue<T> generated, CachePolicy? policy, CancellationToken token) =>
        GeneratedStorageCheck.Defined(generated.Storage) != GeneratedStorage.Both && generated.SkipFailSafe && EntryMetadataEnabled && StaleCopy.Wanted(policy ?? DefaultPolicy)
            ? DropStaleCopyAsync<T>(redisKey, token)
            : default;

    private Task<GeneratedValue<T>> GenerateOrFillExpiringAsync<T, TState, TFormat>(CacheKey cacheKey, RedisKey redisKey, TState state, Func<TState, CancellationToken, Task<GeneratedValue<T>>> generator, CachePolicy? policy, TFormat format, IInFlightEnd<T?> run, CancellationToken token)
        where TFormat : struct, IValueFormat =>
        _tombstoneGrace is null
            ? RunGeneratorAsync(cacheKey, state, generator, (policy ?? DefaultPolicy)?.FactoryTimeout, token)
            : GenerateAndFillExpiringAsync(cacheKey, redisKey, state, generator, policy, format, run);

    /// <summary>A generated value that skips fail-safe keeps its instant and drops its window.</summary>
    private ValueTask<bool> StoreExpiringForWindowAsync<T, TFormat>(CacheKey cacheKey, RedisKey redisKey, GeneratedValue<T> generated, CachePolicy? policy, TFormat format, IInFlightEnd<T?> run, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        if (generated.SkipFailSafe)
        {
            return StoreExpiringAsync(cacheKey, redisKey, generated, policy, new WindowlessFormat<TFormat>(format), run, token);
        }

        return StoreExpiringAsync(cacheKey, redisKey, generated, policy, format, run, token);
    }

    /// <summary>The framed store of a generator that names its expiration: its instant validated from one UTC reading with its anchor, or the policy duration made an instant once; nothing for an instant that passed.</summary>
    private ValueTask<bool> StoreExpiringAsync<T, TFormat>(CacheKey cacheKey, RedisKey redisKey, GeneratedValue<T> generated, CachePolicy? policy, TFormat format, IInFlightEnd<T?> run, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        if (!GeneratedUntil(generated, policy, out var until, out var anchor) || (IsDefault(generated.Value) && !_cacheNullValues))
        {
            return new ValueTask<bool>(false);
        }

        return StoreGeneratedUntilAsync(cacheKey, redisKey, generated.Value, until, anchor, format, run, token);
    }

    /// <summary>The instant of a generated value and its anchor: <see cref="WriteAnchor.Validate"/> in place of <see cref="Remaining"/>, or a capture of the policy duration. False for an instant that passed.</summary>
    private bool GeneratedUntil<T>(GeneratedValue<T> generated, CachePolicy? policy, out DateTimeOffset until, out WriteAnchor anchor)
    {
        if (generated.Expiration is { } at)
        {
            until = at;
            return WriteAnchor.Validate(Clock, at, out anchor) is not null;
        }

        anchor = WriteAnchor.Capture(Clock, PolicyDuration(policy), out until);
        return true;
    }

    private TimeSpan? Remaining(DateTimeOffset expiration)
    {
        if (expiration == DateTimeOffset.MaxValue)
        {
            return TimeSpan.MaxValue;
        }

        var remaining = expiration - Clock.GetUtcNow();
        return remaining > TimeSpan.Zero ? remaining : null;
    }

    private Task<TResult> RunGeneratorAsync<TResult, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<TResult>> generator, TimeSpan? factoryTimeout, CancellationToken token) =>
        factoryTimeout is null || factoryTimeout.Value <= TimeSpan.Zero
            ? generator(state, token)
            : FactoryTimeout.RunAsync(ct => generator(state, ct), factoryTimeout, cacheKey, Name, Telemetry, token, clock: Clock);
}
