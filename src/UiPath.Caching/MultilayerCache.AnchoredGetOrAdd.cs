namespace UiPath.Caching;

/// <summary>
/// The get-or-add and result calls of a layered cache whose shared tier takes the anchor: twins of the miss path that carry the anchor of the call's deadline beside its options, in the type of
/// the generator where the run's frames take it, and hand it to the tier at the store. A hit takes the path of today, and a rehydrate takes its own anchor where it makes its fresh deadline.
/// </summary>
internal sealed partial class MultilayerCache
{
    private ValueTask<T?> GetOrAddInternalAnchoredAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<T?>> generator, DateTimeOffset expiration, WriteAnchor anchor, TimeSpan effectiveDuration, CachePolicy policy, long seen, bool localMissed, CancellationToken token)
    {
        // Not async, as the path of today: the miss path's delegates capture these parameters, and an async method would build that closure on a hit too.
        NotCacheableException.ThrowIfNotCacheable<T>();
        if (!localMissed && !token.IsCancellationRequested)
        {
            var probe = ProbeLocal<T?>(cacheKey, token, out var local);
            if (probe == LocalProbe.Hit && local!.Found)
            {
                Layered<T>().TryRehydrate(cacheKey, local.Expiration, local.Value, generator, policy, effectiveDuration, null);
                return new ValueTask<T?>(local.Value);
            }

            localMissed = probe == LocalProbe.Miss;
        }

        return GetOrAddCoreAnchoredAsync(cacheKey, generator, expiration, anchor, effectiveDuration, null, policy, seen, localMissed, token);
    }

    private ValueTask<T?> GetOrAddInternalAnchoredAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, DateTimeOffset expiration, WriteAnchor anchor, TimeSpan effectiveDuration, CachePolicy policy, long seen, bool localMissed, CancellationToken token)
    {
        // Binds the state to a delegate only where one is needed, so a hit builds no closure.
        NotCacheableException.ThrowIfNotCacheable<T>();
        if (!localMissed && !token.IsCancellationRequested)
        {
            var probe = ProbeLocal<T?>(cacheKey, token, out var local);
            if (probe == LocalProbe.Hit && local!.Found)
            {
                var layered = Layered<T>();
                if (layered.ShouldRehydrate(local.Value, policy, effectiveDuration))
                {
                    layered.TriggerRehydrate(cacheKey, local.Expiration, Bind(state, generator), policy, effectiveDuration, null);
                }

                return new ValueTask<T?>(local.Value);
            }

            localMissed = probe == LocalProbe.Miss;
        }

        return GetOrAddCoreAnchoredAsync(cacheKey, Bind(state, generator), expiration, anchor, effectiveDuration, null, policy, seen, localMissed, token);
    }

    /// <summary>The miss of a get-or-add whose deadline has an anchor; a miss of a policy call (no <paramref name="expiration"/>) makes its jittered deadline and its anchor here.</summary>
    private ValueTask<T?> GetOrAddCoreAnchoredAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<T?>> generator, DateTimeOffset? expiration, WriteAnchor handed, TimeSpan effectiveDuration, TimeSpan? rehydrateJitter, CachePolicy policy, long seen, bool localMissed, CancellationToken token)
    {
        try
        {
            var deadline = expiration ?? JitteredFor(effectiveDuration, rehydrateJitter, ref handed);
            var (options, anchor) = _entryBuilder.BuildEntryOptions<T>(cacheKey, deadline, handed, token);
            if (TryGetCooling<T>(options.CacheKey.Name, policy, out var cooling))
            {
                return new ValueTask<T?>(cooling.Value);
            }

            var fetch = localMissed ? Layered<T>().FetchInnerAsync(options, policy) : GetCacheEntryInnerAsync<T>(options, policy);
            var miss = new Miss<T>(cacheKey, options, generator, effectiveDuration, rehydrateJitter, policy, seen, localMissed);
            if (fetch.IsCompletedSuccessfully)
            {
                return GenerateOnMissAnchoredAsync(miss, anchor, fetch.Result, token);
            }

            return AwaitFetchAnchoredAsync(miss, anchor, fetch, token);
        }
        catch (Exception ex)
        {
            return FailedAsync<T>(ex);
        }
    }

    private DateTimeOffset JitteredFor(TimeSpan duration, TimeSpan? jitter, ref WriteAnchor anchor)
    {
        var (deadline, taken) = JitteredAnchored(duration, jitter);
        anchor = taken;
        return deadline;
    }

    private ValueTask<T?> GenerateOnMissAnchoredAsync<T>(Miss<T> miss, WriteAnchor anchor, ICacheEntry<T?> entry, CancellationToken token)
    {
        if (entry.Found)
        {
            Layered<T>().TryRehydrate(miss.Key, entry.Expiration, entry.Value, miss.Generator, miss.Policy, miss.Duration, miss.RehydrateJitter);
            return new ValueTask<T?>(entry.Value);
        }

        var generated = GetOrGenerateEntryAsync<T, (Func<CancellationToken, Task<T?>> Generator, WriteAnchor Anchor)>(miss.Options, (miss.Generator, anchor), miss.Policy, static (cache, options, g, p, scope) => cache.RunGeneratorAndStoreEntryAnchoredAsync(options, g.Anchor, g.Generator, p, scope), miss.Seen, miss.InnerMissed, token);
        if (generated.IsCompletedSuccessfully)
        {
            return new ValueTask<T?>(((ICacheEntry<T?>)generated.Result!).Value);
        }

        return ValueOfAsync<T>(generated);
    }

    private async ValueTask<T?> AwaitFetchAnchoredAsync<T>(Miss<T> miss, WriteAnchor anchor, ValueTask<ICacheEntry<T?>> fetch, CancellationToken token)
    {
        var entry = await fetch.ConfigureAwait(false);
        return await GenerateOnMissAnchoredAsync(miss, anchor, entry, token).ConfigureAwait(false);
    }

    private ValueTask<CacheResult<T>> GetOrAddResultInternalAnchoredAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<T?>> generator, DateTimeOffset expiration, WriteAnchor anchor, TimeSpan effectiveDuration, CachePolicy policy, long seen, bool localMissed, CancellationToken token)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        if (!localMissed && !token.IsCancellationRequested)
        {
            var probe = ProbeLocal<T?>(cacheKey, token, out var local);
            if (probe == LocalProbe.Hit && local!.Found)
            {
                Layered<T>().TryRehydrate(cacheKey, local.Expiration, local.Value, generator, policy, effectiveDuration, null);
                return new ValueTask<CacheResult<T>>(ResultOf(local, generated: false));
            }

            localMissed = probe == LocalProbe.Miss;
        }

        return GetOrAddResultCoreAnchoredAsync(cacheKey, generator, expiration, anchor, effectiveDuration, null, policy, seen, localMissed, token);
    }

    private ValueTask<CacheResult<T>> GetOrAddResultInternalAnchoredAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, DateTimeOffset expiration, WriteAnchor anchor, TimeSpan effectiveDuration, CachePolicy policy, long seen, bool localMissed, CancellationToken token)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        if (!localMissed && !token.IsCancellationRequested)
        {
            var probe = ProbeLocal<T?>(cacheKey, token, out var local);
            if (probe == LocalProbe.Hit && local!.Found)
            {
                var layered = Layered<T>();
                if (layered.ShouldRehydrate(local.Value, policy, effectiveDuration))
                {
                    layered.TriggerRehydrate(cacheKey, local.Expiration, Bind(state, generator), policy, effectiveDuration, null);
                }

                return new ValueTask<CacheResult<T>>(ResultOf(local, generated: false));
            }

            localMissed = probe == LocalProbe.Miss;
        }

        return GetOrAddResultCoreAnchoredAsync(cacheKey, Bind(state, generator), expiration, anchor, effectiveDuration, null, policy, seen, localMissed, token);
    }

    /// <summary>The miss of a result call whose deadline has an anchor, as <see cref="GetOrAddCoreAnchoredAsync{T}"/> for a call that reports what it ran.</summary>
    private async ValueTask<CacheResult<T>> GetOrAddResultCoreAnchoredAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<T?>> generator, DateTimeOffset? expiration, WriteAnchor handed, TimeSpan effectiveDuration, TimeSpan? rehydrateJitter, CachePolicy policy, long seen, bool localMissed, CancellationToken token)
    {
        var deadline = expiration ?? JitteredFor(effectiveDuration, rehydrateJitter, ref handed);
        var (options, anchor) = _entryBuilder.BuildEntryOptions<T>(cacheKey, deadline, handed, token);
        if (TryGetCooling<T>(options.CacheKey.Name, policy, out var cooling))
        {
            return ResultOf(cooling, generated: false);
        }

        var entry = localMissed ? await Layered<T>().FetchInnerAsync(options, policy).ConfigureAwait(false) : await GetCacheEntryInnerAsync<T>(options, policy).ConfigureAwait(false);
        if (entry.Found)
        {
            Layered<T>().TryRehydrate(cacheKey, entry.Expiration, entry.Value, generator, policy, effectiveDuration, rehydrateJitter);
            return ResultOf(entry, generated: false);
        }

        var recorder = GeneratorRecorder<T>.For(generator);
        var generated = (ICacheEntry<T?>)(await GetOrGenerateEntryAsync<T, (Func<CancellationToken, Task<T?>> Generator, WriteAnchor Anchor)>(
            options,
            (recorder.Generator, anchor),
            policy,
            static (cache, o, g, p, scope) => cache.RunGeneratorAndStoreEntryAnchoredAsync(o, g.Anchor, g.Generator, p, scope),
            seen,
            localMissed,
            token).ConfigureAwait(false))!;
        return ResultOf(generated, recorder.Ran);
    }

    private ValueTask<T?> GetOrAddGeneratedAnchoredAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<GeneratedValue<T>>> generator, CachePolicy policy, long seen, bool localMissed, CancellationToken token) =>
        GetOrAddGeneratedAnchoredAsync(cacheKey, generator, static g => g, policy, seen, localMissed, token);

    private ValueTask<T?> GetOrAddGeneratedAnchoredAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<GeneratedValue<T>>> generator, CachePolicy policy, long seen, bool localMissed, CancellationToken token) =>
        GetOrAddGeneratedAnchoredAsync(cacheKey, (State: state, Generator: generator), static s => StatefulCacheExtensions.BindGenerated(s.State, s.Generator), policy, seen, localMissed, token);

    /// <summary>The miss of a generated-expiration call; <paramref name="bind"/> makes the generator only when the run needs it, so a found entry builds no closure.</summary>
    private async ValueTask<T?> GetOrAddGeneratedAnchoredAsync<T, TSource>(CacheKey cacheKey, TSource source, Func<TSource, Func<CancellationToken, Task<GeneratedValue<T>>>> bind, CachePolicy policy, long seen, bool localMissed, CancellationToken token)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var (deadline, anchor) = GetExpirationAnchored(policy);
        var (cacheEntryOptions, _) = _entryBuilder.BuildEntryOptions<T>(cacheKey, deadline, anchor, token);
        if (TryGetCooling<T>(cacheEntryOptions.CacheKey.Name, policy, out var cooling))
        {
            return cooling.Value;
        }

        var entry = localMissed
            ? await Layered<T>().FetchInnerAsync(cacheEntryOptions, policy).ConfigureAwait(false)
            : await GetCacheEntryInnerAsync<T>(cacheEntryOptions, policy).ConfigureAwait(false);
        if (entry.Found)
        {
            return entry.Value;
        }

        var result = (ICacheEntry<T?>)(await GetOrGenerateEntryAsync<T, (Func<CancellationToken, Task<GeneratedValue<T>>> Generator, WriteAnchor Anchor)>(cacheEntryOptions, (bind(source), anchor), policy, static (cache, options, g, p, scope) => cache.RunGeneratedAndStoreEntryAnchoredAsync(options, g.Anchor, g.Generator, p, scope), seen, localMissed, token).ConfigureAwait(false))!;
        return result.Value;
    }

    private ValueTask<object?> RunGeneratorAndStoreEntryAnchoredAsync<T>(CacheEntryOptions cacheEntryOptions, WriteAnchor anchor, Func<CancellationToken, Task<T?>> generator, CachePolicy policy, GenerationScope scope) =>
        policy.FailSafeEnabled == true
            ? RunOrStaleAsync<T, Func<CancellationToken, Task<T?>>, T?>(cacheEntryOptions, generator, static (f, ct) => f(ct), policy, scope, localOnly: false, static (c, v, expiration) => c._cacheEntryFactory.Create<T?>(v, expiration), (c, o, v, p, s, l) => c.StoreGeneratedEntryAnchoredAsync(o, anchor, v, p, s, l))
            : RunOrdinaryGeneratorAnchoredAsync(cacheEntryOptions, anchor, generator, policy, scope);

    private ValueTask<object?> RunGeneratedAndStoreEntryAnchoredAsync<T>(CacheEntryOptions cacheEntryOptions, WriteAnchor anchor, Func<CancellationToken, Task<GeneratedValue<T>>> generator, CachePolicy policy, GenerationScope scope) =>
        policy.FailSafeEnabled == true
            ? RunOrStaleAsync<T, Func<CancellationToken, Task<GeneratedValue<T>>>, GeneratedValue<T>>(cacheEntryOptions, generator, static (f, ct) => f(ct), policy, scope, localOnly: false, static (c, g, expiration) => c._cacheEntryFactory.Create<T?>(g.Value, g.Expiration ?? expiration), (c, o, v, p, s, l) => c.StoreGeneratedValueAnchoredAsync(o, anchor, v, p, s, l))
            : RunOrdinaryGeneratedAnchoredAsync(cacheEntryOptions, anchor, generator, policy, scope);

    private async ValueTask<object?> RunOrdinaryGeneratorAnchoredAsync<T>(CacheEntryOptions cacheEntryOptions, WriteAnchor anchor, Func<CancellationToken, Task<T?>> generator, CachePolicy policy, GenerationScope scope)
    {
        ICacheEntry<T?> entry;
        scope = BeginFill(cacheEntryOptions, scope, localOnly: false);
        try
        {
            LogCacheMissed(Logged(cacheEntryOptions, typeof(T)));
            var ret = await FactoryTimeout.RunAsync(generator, static (f, ct) => f(ct), policy.FactoryTimeout, cacheEntryOptions.CacheKey, Name, Telemetry, scope.Token, clock: _clock).ConfigureAwait(false);
            entry = await StoreGeneratedEntryAnchoredAsync(cacheEntryOptions, anchor, ret, policy, scope).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            scope.Fail(ex);
            throw;
        }
        finally
        {
            EndFill(cacheEntryOptions.CacheKey.Name, scope);
        }

        scope.Complete(entry);
        return entry;
    }

    private async ValueTask<object?> RunOrdinaryGeneratedAnchoredAsync<T>(CacheEntryOptions cacheEntryOptions, WriteAnchor anchor, Func<CancellationToken, Task<GeneratedValue<T>>> generator, CachePolicy policy, GenerationScope scope)
    {
        ICacheEntry<T?> entry;
        scope = BeginFill(cacheEntryOptions, scope, localOnly: false);
        try
        {
            LogCacheMissed(Logged(cacheEntryOptions, typeof(T)));
            var generated = await FactoryTimeout.RunAsync(generator, static (f, ct) => f(ct), policy.FactoryTimeout, cacheEntryOptions.CacheKey, Name, Telemetry, scope.Token, clock: _clock).ConfigureAwait(false);
            entry = await StoreGeneratedValueAnchoredAsync(cacheEntryOptions, anchor, generated, policy, scope, localOnly: false).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            scope.Fail(ex);
            throw;
        }
        finally
        {
            EndFill(cacheEntryOptions.CacheKey.Name, scope);
        }

        scope.Complete(entry);
        return entry;
    }

    private async ValueTask<ICacheEntry<T?>> StoreGeneratedEntryAnchoredAsync<T>(CacheEntryOptions cacheEntryOptions, WriteAnchor anchor, T? ret, CachePolicy policy, GenerationScope scope, bool localOnly = false)
    {
        // One entry for the local tier and the caller: both see the same value and deadline.
        var entry = EntryValidators.CreateEntry<T?>(_cacheEntryFactory, ret, cacheEntryOptions.Expiration, cacheEntryOptions.Metadata as EntryValidators);

        if (TryPrepareGeneratedStore(cacheEntryOptions, ret, policy, scope, localOnly, entry, out var store, out var innerCacheDisconnected, anchor))
        {
            if (innerCacheDisconnected)
            {
                var written = await StoreGeneratedForegroundAsync(store, ret, true, policy, entry).ConfigureAwait(false);
                RecordLateWrite(written);
            }
            else
            {
                var (adopted, won) = await FillInnerAnchoredAsync(store, anchor, ret, policy, entry, scope.Fill).ConfigureAwait(false);
                if (adopted is not null)
                {
                    entry = adopted;
                }

                // Peers in a cooldown serve the value this one replaces, and need the event.
                if (won && AnnouncesFill(policy, store.CacheKey.Name))
                {
                    await Layered<T>().PublishSetAsync(store).ConfigureAwait(false);
                    RecordLateWrite(true);
                }
            }
        }

        return entry;
    }

    /// <summary>As <see cref="StoreGeneratedValueAsync{T}"/>: a generator's own instant takes its anchor at its first validation, from the one UTC reading that also says whether it has passed.</summary>
    private ValueTask<ICacheEntry<T?>> StoreGeneratedValueAnchoredAsync<T>(CacheEntryOptions cacheEntryOptions, WriteAnchor anchor, GeneratedValue<T> generated, CachePolicy policy, GenerationScope scope, bool localOnly)
    {
        if (generated.Expiration is { } expiration)
        {
            cacheEntryOptions.Expiration = expiration;
            if (WriteAnchor.Validate(_clock, expiration, out anchor) is null)
            {
                // As a value that is stored: a generator every caller left answers for nobody, and a newer run may have kept its own value.
                if (!scope.IsAbandoned)
                {
                    DropKeptForUnstored(cacheEntryOptions.CacheKey.Name);
                }

                return new(_cacheEntryFactory.Create<T?>(generated.Value, expiration));
            }
        }

        // Its task as it is: a frame here would cost a state machine whenever the inner write is not complete.
        return StoreGeneratedEntryAnchoredAsync(cacheEntryOptions, anchor, generated.Value, generated.SkipFailSafe ? WithoutFailSafe(policy) : policy, scope, localOnly);
    }
}
