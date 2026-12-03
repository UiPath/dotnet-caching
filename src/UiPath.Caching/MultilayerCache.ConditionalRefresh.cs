namespace UiPath.Caching;

internal sealed partial class MultilayerCache
{
    private const string NotModifiedEvent = "cache.conditional_refresh.not_modified";
    private const string ConditionalRefreshTagKind = "kind";
    private const string KindMiss = "miss";
    private const string KindRehydrate = "rehydrate";

    /// <summary>Runs as a conditional refresh run starts, before it reads the kept value; tests land a write there.</summary>
    internal Action? ConditionalRefreshStarting { get; set; }

    /// <summary>Runs just before the store of a confirmed value; tests land a removal there.</summary>
    internal Action? ConfirmedStoreStarting { get; set; }

    public ValueTask<T?> GetOrAddAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, GeneratorContext<T>, CancellationToken, Task<GeneratorResult<T>>> generator, CachePolicy? policy, CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(generator);
        return GetOrAddConditionalRefreshCoreAsync(cacheKey, state, generator, policy ?? _defaultPolicy, _localMemorySetter.Writes, token);
    }

    private static CachePolicy StoredPolicy(bool skipFailSafe, CachePolicy policy) => skipFailSafe ? WithoutFailSafe(policy) : policy;

    private async ValueTask<T?> GetOrAddConditionalRefreshCoreAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, GeneratorContext<T>, CancellationToken, Task<GeneratorResult<T>>> generator, CachePolicy policy, long seen, CancellationToken token)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var localMissed = false;
        if (!_sharedInner && !token.IsCancellationRequested)
        {
            var probe = ProbeLocal<T?>(cacheKey, token, out var local);
            if (probe == LocalProbe.Hit && local!.Found)
            {
                TryRefreshConditionallyOnRehydrate(cacheKey, local, state, generator, policy);
                return local.Value;
            }

            localMissed = probe == LocalProbe.Miss;
        }

        if (_sharedInner && TakesAnchor)
        {
            return (await GetOrAddAnchoredConditionalRefreshMissAsync(cacheKey, state, generator, policy, seen, token).ConfigureAwait(false)).Value;
        }

        var cacheEntryOptions = _entryBuilder.BuildEntryOptions<T>(cacheKey, GetExpiration(policy), token);
        if (TryGetCooling<T>(cacheEntryOptions.CacheKey.Name, policy, out var cooling))
        {
            return cooling.Value;
        }

        if (localMissed && !_sharedInner)
        {
            var run = new ConditionalRefreshRun<T, TState>(this, cacheEntryOptions.CacheKey, policy, state, generator);
            var kept = (ICacheEntry<T?>)(await GetOrGenerateEntryAsync<T, ConditionalRefreshRun<T, TState>>(cacheEntryOptions, run, policy, static (cache, options, r, p, scope) => cache.RunConditionalRefreshAndStoreEntryAsync(options, r, p, scope, localOnly: true), seen, localMissed, token).ConfigureAwait(false))!;
            return kept.Value;
        }

        var entry = localMissed
            ? await Layered<T>().FetchInnerAsync(cacheEntryOptions, policy).ConfigureAwait(false)
            : await GetCacheEntryInnerAsync<T>(cacheEntryOptions, policy).ConfigureAwait(false);
        if (entry.Found)
        {
            TryRefreshConditionallyOnRehydrate(cacheKey, entry, state, generator, policy);
            return entry.Value;
        }

        var miss = new ConditionalRefreshRun<T, TState>(this, cacheEntryOptions.CacheKey, policy, state, generator);
        var result = (ICacheEntry<T?>)(await GetOrGenerateEntryAsync<T, ConditionalRefreshRun<T, TState>>(cacheEntryOptions, miss, policy, entry is IUnconfirmedMiss ? static (cache, options, r, p, scope) => cache.RunConditionalRefreshAndStoreEntryAsync(options, r, p, scope.AfterUnconfirmedRead(), localOnly: false) : static (cache, options, r, p, scope) => cache.RunConditionalRefreshAndStoreEntryAsync(options, r, p, scope, localOnly: false), seen, localMissed, token).ConfigureAwait(false))!;
        return result.Value;
    }

    private async ValueTask<ICacheEntry<T?>> GetOrAddAnchoredConditionalRefreshMissAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, GeneratorContext<T>, CancellationToken, Task<GeneratorResult<T>>> generator, CachePolicy policy, long seen, CancellationToken token)
    {
        var (deadline, anchor) = GetExpirationAnchored(policy);
        var options = _entryBuilder.BuildEntryOptions<T>(cacheKey, deadline, token);
        if (TryGetCooling<T>(options.CacheKey.Name, policy, out var cooling))
        {
            return cooling;
        }

        var entry = await GetCacheEntryInnerAsync<T>(options, policy).ConfigureAwait(false);
        if (entry.Found)
        {
            TryRefreshConditionallyOnRehydrate(cacheKey, entry, state, generator, policy);
            return entry;
        }

        var miss = new AnchoredConditionalRefreshRun<T, TState>(this, options.CacheKey, policy, state, generator, anchor);
        return (ICacheEntry<T?>)(await GetOrGenerateEntryAsync<T, AnchoredConditionalRefreshRun<T, TState>>(
            options,
            miss,
            policy,
            entry is IUnconfirmedMiss
                ? static (cache, o, r, p, scope) => cache.RunConditionalRefreshAndStoreEntryAnchoredAsync(o, r, p, scope.AfterUnconfirmedRead())
                : static (cache, o, r, p, scope) => cache.RunConditionalRefreshAndStoreEntryAnchoredAsync(o, r, p, scope),
            seen,
            innerMissed: false,
            token).ConfigureAwait(false))!;
    }

    private void TryRefreshConditionallyOnRehydrate<T, TState>(CacheKey key, ICacheEntry<T?> local, TState state, Func<TState, GeneratorContext<T>, CancellationToken, Task<GeneratorResult<T>>> generator, CachePolicy policy)
    {
        if (policy.RehydrateEnabled != true)
        {
            return;
        }

        var lifetime = EntryValidators.LifetimeOfEntry(local);
        if (lifetime is null && EntryValidators.Of(local.Metadata) is { Count: > 0 })
        {
            // An inner read starts its threshold at adoption. The raw entry has no stored lifetime yet.
            return;
        }

        var layered = Layered<T>();
        var duration = lifetime ?? ResolveDuration(policy);
        if (layered.ShouldRehydrate(local.Value, policy, duration) && _rehydrator.PastThreshold(local.Expiration, policy, duration))
        {
            var run = new ConditionalRefreshRehydrate<T, TState>(this, local, state, generator);
            layered.TriggerRehydrate(key, local.Expiration, run.RunAsync, policy, duration, policy.JitterMaxDuration, run);
        }
    }

    private ValueTask<object?> RunConditionalRefreshAndStoreEntryAsync<T, TState>(CacheEntryOptions cacheEntryOptions, ConditionalRefreshRun<T, TState> run, CachePolicy policy, GenerationScope scope, bool localOnly) =>
        policy.FailSafeEnabled == true
            ? RunOrStaleAsync<T, ConditionalRefreshRun<T, TState>, GeneratorResult<T>>(cacheEntryOptions, run, static (r, ct) => r.InvokeAsync(ct), policy, scope, localOnly, static (c, r, expiration) => c._cacheEntryFactory.Create<T?>(r.Value, r.Expiration ?? expiration), static (c, o, r, p, s, l) => c.StoreConditionallyRefreshedAsync(o, r, p, s, l))
            : RunOrdinaryConditionalRefreshAsync(cacheEntryOptions, run, policy, scope, localOnly);

    private ValueTask<object?> RunConditionalRefreshAndStoreEntryAnchoredAsync<T, TState>(CacheEntryOptions options, AnchoredConditionalRefreshRun<T, TState> run, CachePolicy policy, GenerationScope scope) =>
        policy.FailSafeEnabled == true
            ? RunOrStaleAsync<T, AnchoredConditionalRefreshRun<T, TState>, GeneratorResult<T>>(options, run, static (r, ct) => r.InvokeAsync(ct), policy, scope, localOnly: false, static (c, r, expiration) => c._cacheEntryFactory.Create<T?>(r.Value, r.Expiration ?? expiration), run.StoreAsync)
            : RunOrdinaryConditionalRefreshAsync(options, run, policy, scope, localOnly: false);

    /// <summary>As <see cref="RunOrdinaryGeneratedAsync{T, TState}"/>, for a conditional refresh run.</summary>
    private async ValueTask<object?> RunOrdinaryConditionalRefreshAsync<T, TState>(CacheEntryOptions cacheEntryOptions, ConditionalRefreshRun<T, TState> run, CachePolicy policy, GenerationScope scope, bool localOnly)
    {
        ICacheEntry<T?> entry;
        scope = BeginFill(cacheEntryOptions, scope, localOnly);
        try
        {
            LogCacheMissed(Logged(cacheEntryOptions, typeof(T)));
            var result = await FactoryTimeout.RunAsync(run, static (r, ct) => r.InvokeAsync(ct), policy.FactoryTimeout, cacheEntryOptions.CacheKey, Name, Telemetry, scope.Token, clock: _clock).ConfigureAwait(false);
            entry = await StoreConditionallyRefreshedAsync(cacheEntryOptions, result, policy, scope, localOnly, run.Anchor).ConfigureAwait(false);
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

    /// <summary>Stores a conditionally refreshed value with its validators: a confirmed one only while it is still the kept value, any other as a generated value.</summary>
    private ValueTask<ICacheEntry<T?>> StoreConditionallyRefreshedAsync<T>(CacheEntryOptions options, GeneratorResult<T> result, CachePolicy policy, GenerationScope scope, bool localOnly, WriteAnchor? origin = null)
    {
        var original = options;
        options.Expiration = result.Expiration ?? options.Expiration;
        var remaining = RemainingLife(result.Expiration, options.Expiration, origin, out var anchor);
        options.Metadata = EntryValidators.From(result.ETag, result.LastModified, options.Expiration == DateTimeOffset.MaxValue ? null : remaining);
        var elapsed = remaining is null || remaining <= TimeSpan.Zero;
        if (result.Confirmed is IRefreshConfirmation<T> run)
        {
            return elapsed
                ? ServeElapsedConfirmationAsync(original, options, result.Value, run, policy, scope, localOnly)
                : StoreConfirmedAsync(original, options, result.Value, run, StoredPolicy(result.SkipFailSafe, policy), policy, scope, localOnly, anchor);
        }

        if (anchor is not { } writeAnchor)
        {
            return StoreGeneratedValueAsync(options, result.ToGenerated(), policy, scope, localOnly);
        }

        return result.Expiration.HasValue && elapsed
            ? ServeElapsedGenerated(options, result.Value, scope)
            : StoreGeneratedEntryAnchoredAsync(options, writeAnchor, result.Value, StoredPolicy(result.SkipFailSafe, policy), scope, localOnly);
    }

    /// <summary>The life left to a refreshed value: from a fresh anchor when its run had one and the generator set an expiration, else from the clock.</summary>
    private TimeSpan? RemainingLife(DateTimeOffset? generated, DateTimeOffset expiration, WriteAnchor? origin, out WriteAnchor? anchor)
    {
        if (origin.HasValue && generated is { } deadline)
        {
            var remaining = WriteAnchor.Validate(_clock, deadline, out var captured);
            anchor = captured;
            return remaining;
        }

        anchor = origin;
        return expiration - _clock.GetUtcNow();
    }

    private ValueTask<ICacheEntry<T?>> ServeElapsedConfirmationAsync<T>(CacheEntryOptions original, CacheEntryOptions options, T? value, IRefreshConfirmation<T> run, CachePolicy policy, GenerationScope scope, bool localOnly)
    {
        var late = InLateStore ? LateOf.Value : null;
        var name = options.CacheKey.Name;
        var current = late is null ? StillConfirms(name, run.Kept) : LateStillCurrent(options) && WithinBound(run.Kept);
        if (!current && late is null)
        {
            return RegenerateAndStoreAsync(original, run, policy, scope, localOnly);
        }

        if (current && !scope.IsAbandoned)
        {
            StaleOrNull?.Drop(name, run.Kept);
            if (late is not null)
            {
                // The late confirmation can answer a joiner even though its deadline prevents a write.
                late.AcceptedConfirmation = true;
            }
        }

        return new(_cacheEntryFactory.Create<T?>(value, options.Expiration));
    }

    /// <summary>
    /// Stores a confirmed value under the guard of a late store, so every write site checks in the key's write turn that it is still the kept value.
    /// When nothing was written and it is no longer kept, the generator runs again with an empty context and its answer is stored and returned.
    /// </summary>
    private async ValueTask<ICacheEntry<T?>> StoreConfirmedAsync<T>(CacheEntryOptions original, CacheEntryOptions options, T? value, IRefreshConfirmation<T> run, CachePolicy stored, CachePolicy policy, GenerationScope scope, bool localOnly, WriteAnchor? anchor)
    {
        ConfirmedStoreStarting?.Invoke();
        var name = options.CacheKey.Name;
        if (InLateStore && LateOf.Value is { } late)
        {
            late.Confirms = true;
            var (entry, accepted, written, removed) = await WriteConfirmedAsync(options, value, stored, scope, localOnly, anchor).ConfigureAwait(false);
            if (removed)
            {
                StaleOrNull?.Drop(name, run.Kept);
            }

            late.Written = written;
            late.AcceptedConfirmation = accepted;
            return entry;
        }

        (ICacheEntry<T?> Entry, bool Accepted, bool Written, bool Removed) answer;
        Interlocked.Increment(ref _lateStores);
        LateOf.Value = new LateStore(run.Kept, null) { Confirms = true };
        try
        {
            answer = await WriteConfirmedAsync(options, value, stored, scope, localOnly, anchor).ConfigureAwait(false);
        }
        finally
        {
            LateOf.Value = null;
            Interlocked.Decrement(ref _lateStores);
        }

        if (answer.Removed)
        {
            StaleOrNull?.Drop(name, run.Kept);
        }
        else if (answer.Accepted || StillConfirms(name, run.Kept))
        {
            return answer.Entry;
        }

        return await RegenerateAndStoreAsync(original, run, policy, scope, localOnly).ConfigureAwait(false);
    }

    private async ValueTask<ICacheEntry<T?>> RegenerateAndStoreAsync<T>(CacheEntryOptions options, IRefreshConfirmation<T> run, CachePolicy policy, GenerationScope scope, bool localOnly)
    {
        var fresh = BeginFill(options, scope with { Fill = BackgroundWrites.Untracked }, localOnly, independentTiming: true);
        try
        {
            var again = await run.RegenerateAsync(fresh.Token).ConfigureAwait(false);
            return await StoreConditionallyRefreshedAsync(options, again, policy, fresh, localOnly, run.Anchor).ConfigureAwait(false);
        }
        finally
        {
            EndFill(options.CacheKey.Name, fresh);
        }
    }

    /// <summary>Returns what the guarded write accepted, including an existing entry the fill could use.</summary>
    private async ValueTask<(ICacheEntry<T?> Entry, bool Accepted, bool Written, bool Removed)> WriteConfirmedAsync<T>(CacheEntryOptions options, T? value, CachePolicy policy, GenerationScope scope, bool localOnly, WriteAnchor? anchor)
    {
        var entry = EntryValidators.CreateEntry<T?>(_cacheEntryFactory, value, options.Expiration, options.Metadata as EntryValidators);
        if (localOnly && (value is not null || _multiLayerCacheOptions.CacheNullValues) && !scope.IsAbandoned && !GetInnerCacheDisconnected())
        {
            var written = KeepGeneratedLocally(options, value, policy, entry);
            return (entry, written, written, false);
        }

        if (!TryPrepareGeneratedStore(options, value, policy, scope, localOnly, entry, out var store, out var disconnected, anchor))
        {
            return (entry, false, false, false);
        }

        if (disconnected)
        {
            var written = await StoreGeneratedForegroundAsync(store, value, true, policy, entry).ConfigureAwait(false);
            return (entry, written, written, false);
        }

        var filled = anchor is { } captured
            ? await FillInnerAnchoredAsync(store, captured, value, policy, entry, scope.Fill).ConfigureAwait(false)
            : await FillInnerAsync(store, value, policy, entry, scope.Fill).ConfigureAwait(false);
        if (filled.Won)
        {
            // Peers in a cooldown serve the value this one replaces, and need the event.
            await Layered<T>().PublishSetAsync(store).ConfigureAwait(false);
        }

        return (filled.Adopted ?? entry, filled.Won || filled.Adopted is not null, filled.Won, filled.Removed);
    }

    /// <summary>Whether the confirmed value is still kept and within its observed lifetime.</summary>
    private bool StillConfirms(string name, StaleValue kept) => StillKept(name, kept) && WithinBound(kept);

    /// <summary>False once a copy read with its bounds has passed its key's end on the monotonic clock, which a UTC step back hides from the kept table.</summary>
    private bool WithinBound(StaleValue kept) => kept.Entry is not ObservedEntry { Observed: var observed } || observed.Kept(_clock.GetTimestamp());

    private void TrackNotModified(string kind = KindMiss) =>
        Telemetry.TryTrackEvent(NotModifiedEvent, [new(FailSafeTagCacheName, Name), new(ConditionalRefreshTagKind, kind)]);

    private sealed class ConditionalRefreshRehydrate<T, TState>(MultilayerCache cache, ICacheEntry<T?> local, TState state, Func<TState, GeneratorContext<T>, CancellationToken, Task<GeneratorResult<T>>> generator) : RehydrateOverride
    {
        private GeneratorContext<T> _context;

        public override void SawLocal()
        {
            LocalEntry = local;
            var validators = EntryValidators.OfEntry(local);
            _context = new GeneratorContext<T>(local.Value, validators?.ETag, validators?.LastModified, this);
        }

        public override void SawStamped(ICacheEntry seen, object stamp, IStampedTier tier, CachePolicy policy)
        {
            if (seen is not ICacheEntry<T?> entry)
            {
                return;
            }

            var validators = EntryValidators.OfEntry(entry);
            if (validators is null or { ETag: null, LastModified: null }
                && EntryValidators.OfEntry(local) is { } localValidators
                && (localValidators.ETag is not null || localValidators.LastModified is not null)
                && tier.Holds(stamp, local.Value, policy))
            {
                validators = localValidators;
            }

            _context = new GeneratorContext<T>(entry.Value, validators?.ETag, validators?.LastModified, this);
        }

        public override void BeforeConfirmedStore() => cache.ConfirmedStoreStarting?.Invoke();

        public async Task<T?> RunAsync(CancellationToken token)
        {
            cache.ConditionalRefreshStarting?.Invoke();
            var result = (await generator(state, _context, token).ConfigureAwait(false)).ValidateContext(_context);
            Expiration = result.Expiration;
            SkipFailSafe = result.SkipFailSafe;
            NotModified = result.IsNotModified;
            if (NotModified)
            {
                cache.TrackNotModified(KindRehydrate);
                Metadata = EntryValidators.From(_context.ETag, _context.LastModified);
                return _context.PreviousValue;
            }

            Metadata = EntryValidators.From(result.ETag, result.LastModified);
            return result.Value;
        }
    }

    /// <summary>One miss of a conditional refresh call: builds the generator's context from the kept value when the generator runs.</summary>
    private class ConditionalRefreshRun<T, TState>(MultilayerCache cache, CacheKey cacheKey, CachePolicy policy, TState state, Func<TState, GeneratorContext<T>, CancellationToken, Task<GeneratorResult<T>>> generator)
    {
        public virtual WriteAnchor? Anchor => null;

        /// <summary>
        /// A NotModified carries the attempt that supplied the kept value. If that value is gone, ask again with an empty context.
        /// </summary>
        public async Task<GeneratorResult<T>> InvokeAsync(CancellationToken token)
        {
            cache.ConditionalRefreshStarting?.Invoke();
            Confirmation? attempt = null;
            var context = default(GeneratorContext<T>);
            if (cache.TryGetStale<T>(cacheKey.Name, policy, out var kept, out var entry))
            {
                attempt = new Confirmation(kept, this);
                var validators = EntryValidators.OfEntry(entry);
                context = new GeneratorContext<T>(entry.Value, validators?.ETag, validators?.LastModified, attempt);
            }

            var result = (await generator(state, context, token).ConfigureAwait(false)).ValidateContext(context);
            if (!result.IsNotModified)
            {
                return result;
            }

            cache.TrackNotModified();
            if (attempt is not null && cache.StillConfirms(cacheKey.Name, attempt.Kept))
            {
                return result;
            }

            return await GenerateEmptyAsync(token).ConfigureAwait(false);
        }

        private Task<GeneratorResult<T>> RegenerateAsync(CancellationToken token) =>
            FactoryTimeout.RunAsync(this, static (r, ct) => r.GenerateEmptyAsync(ct), policy.FactoryTimeout, cacheKey, cache.Name, cache.Telemetry, token, clock: cache._clock);

        private async Task<GeneratorResult<T>> GenerateEmptyAsync(CancellationToken token) =>
            (await generator(state, default, token).ConfigureAwait(false)).ValidateContext(default);

        // A joiner can reuse its run after a fallback is overtaken. The confirmation and its store guard belong to this attempt.
        private sealed class Confirmation(StaleValue kept, ConditionalRefreshRun<T, TState> run) : IRefreshConfirmation<T>
        {
            public StaleValue Kept { get; } = kept;

            public WriteAnchor? Anchor => run.Anchor;

            public Task<GeneratorResult<T>> RegenerateAsync(CancellationToken token) => run.RegenerateAsync(token);
        }
    }

    private sealed class AnchoredConditionalRefreshRun<T, TState>(
        MultilayerCache cache,
        CacheKey cacheKey,
        CachePolicy policy,
        TState state,
        Func<TState, GeneratorContext<T>, CancellationToken, Task<GeneratorResult<T>>> generator,
        WriteAnchor anchor) : ConditionalRefreshRun<T, TState>(cache, cacheKey, policy, state, generator)
    {
        public override WriteAnchor? Anchor => anchor;

        public ValueTask<ICacheEntry<T?>> StoreAsync(MultilayerCache owner, CacheEntryOptions options, GeneratorResult<T> result, CachePolicy policy, GenerationScope scope, bool localOnly) =>
            owner.StoreConditionallyRefreshedAsync(options, result, policy, scope, localOnly, anchor);
    }
}
