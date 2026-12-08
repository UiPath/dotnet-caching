using System.Runtime.CompilerServices;

namespace UiPath.Caching;

public abstract partial class MultilayerCacheBase
{
    /// <summary>The flow of one entry through the local and the inner tier, shared by the caches; a struct over the shape so none of it is a virtual call.</summary>
    [System.Diagnostics.CodeAnalysis.SuppressMessage("Major Code Smell", "S2436:Types and methods should not have too many generic parameters", Justification = "A struct shape keeps the shared flow free of virtual calls; C# has no associated types, so the value, options and write result are type parameters.")]
    private protected readonly struct LayeredEntry<TShape, TValue, TOptions, TWrite>(MultilayerCacheBase cache, TShape shape)
        where TShape : struct, ILayeredShape<TValue, TOptions, TWrite>
        where TOptions : struct, ILayeredOptions<TOptions>
    {
        public void TryRehydrate(CacheKey originalCacheKey, DateTimeOffset entryExpiration, TValue? currentValue, Func<CancellationToken, Task<TValue>> generator, CachePolicy policy, TimeSpan duration, TimeSpan? rehydrateJitter)
        {
            if (ShouldRehydrate(currentValue, policy, duration))
            {
                TriggerRehydrate(originalCacheKey, entryExpiration, generator, policy, duration, rehydrateJitter);
            }
        }

        public bool ShouldRehydrate(TValue? currentValue, CachePolicy policy, TimeSpan duration)
        {
            if (policy.RehydrateEnabled != true || policy.Rehydrate is null)
            {
                return false;
            }
            if (shape.IsEmpty(currentValue) && cache._multiLayerCacheOptions.CacheNullValues)
            {
                return false;
            }
            return duration > TimeSpan.Zero && duration != TimeSpan.MaxValue;
        }

        /// <summary>Hands the rehydration to the coordinator; apart from <see cref="TryRehydrate"/> so its early returns do not allocate the closure.</summary>
        public void TriggerRehydrate(CacheKey originalCacheKey, DateTimeOffset entryExpiration, Func<CancellationToken, Task<TValue>> generator, CachePolicy policy, TimeSpan duration, TimeSpan? rehydrateJitter)
        {
            var flow = this;
            cache._rehydrator.TryTrigger(
                originalCacheKey,
                entryExpiration,
                policy,
                duration,
                kind: shape.Kind,
                rehydrateAsync: (run, ct) => flow.RunRehydrateAsync(originalCacheKey, entryExpiration, generator, policy, duration, rehydrateJitter, run, shaped: null, ct),
                entryType: shape.EntryType);
        }

        public void TriggerRehydrate(CacheKey originalCacheKey, DateTimeOffset entryExpiration, Func<CancellationToken, Task<TValue>> generator, CachePolicy policy, TimeSpan duration, TimeSpan? rehydrateJitter, RehydrateOverride shaped)
        {
            // A struct's lambda cannot capture its own members.
            var flow = this;
            cache._rehydrator.TryTrigger(
                originalCacheKey,
                entryExpiration,
                policy,
                duration,
                kind: shape.Kind,
                rehydrateAsync: (run, ct) => flow.RunRehydrateAsync(originalCacheKey, entryExpiration, generator, policy, duration, rehydrateJitter, run, shaped, ct),
                entryType: shape.EntryType);
        }

        /// <summary>Runs rehydration using the write anchor when the inner tier takes one.</summary>
        public ValueTask RunRehydrateAsync(CacheKey originalCacheKey, DateTimeOffset entryExpiration, Func<CancellationToken, Task<TValue>> generator, CachePolicy policy, TimeSpan duration, TimeSpan? rehydrateJitter, RehydrateRun run, RehydrateOverride? shaped, CancellationToken ct) =>
            shape.RehydrateAnchored(originalCacheKey, entryExpiration, generator, policy, duration, rehydrateJitter, run, shaped, ct) is { } anchored
                ? anchored
                : RehydrateAsync(originalCacheKey, entryExpiration, generator, policy, duration, rehydrateJitter, run, shaped, ct);

        /// <summary>Reads the inner tier and keeps a hit locally; concurrent reads of one key share one inner read. The null inner tier has nothing to share or keep.</summary>
        /// <remarks>Reads that can adopt a Redis copy ask for it and use a separate single-flight table.</remarks>
        public ValueTask<ICacheEntry<TValue>> FetchInnerAsync(TOptions options, CachePolicy policy)
        {
            if (shape.InnerIsNull)
            {
                return shape.ReadInnerAsync(options, policy);
            }

            if (StaleCopy.Wanted(policy))
            {
                if (cache.StaleEligible)
                {
                    return FetchSharedStaleAwareAsync(options, policy);
                }

                cache.WarnStaleCopyIgnored();
            }

            return FetchSharedInnerAsync(options, policy);
        }

        /// <param name="written">Whether the value is this node's own write that the inner tier took, which keeps the write cap; otherwise a read copy, which keeps the read cap.</param>
        /// <returns>Whether the value was kept locally; a fill an inner read lost the race for is not.</returns>
        public bool FillFromInnerRead(TOptions options, long mark, TValue value, CachePolicy policy, bool advance = false, bool written = false)
        {
            var state = (Cache: cache, Shape: shape, Options: options, Value: value, Max: written ? cache.WriteLifetime(policy) : cache.ReadLifetime(policy), Policy: policy);
            var kept = advance
                ? cache._background.FillAdvancing(options.CacheKey.Name, mark, state, static s => s.Shape.KeepLocal(s.Options, s.Value, s.Max, s.Policy))
                : cache._background.Fill(options.CacheKey.Name, mark, state, static s => s.Shape.KeepLocal(s.Options, s.Value, s.Max, s.Policy));
            if (kept is null)
            {
                cache.LogInnerCopyNotKept(LoggedKey.For(cache._masker, options.CallerKey, options.CacheKey.Name, shape.EntryType));
            }

            return kept == true;
        }

        /// <summary>The twin of <see cref="FillFromInnerRead"/> that only an observed entry enters: the local item is built with its bounds.</summary>
        /// <returns>Whether the value was kept locally.</returns>
        public bool FillObserved(TOptions options, long mark, ICacheEntry<TValue> fetched, CachePolicy policy, bool advance = false)
        {
            var observed = ((ObservedEntry)fetched).Observed;
            var state = (Cache: cache, Shape: shape, Options: options, Value: shape.Present(fetched.Value), Observed: observed, Max: cache.ReadLifetime(policy), Policy: policy);
            var kept = advance
                ? cache._background.FillAdvancing(options.CacheKey.Name, mark, state, static s => s.Shape.KeepObserved(s.Options, s.Value, s.Observed, s.Max, s.Policy))
                : cache._background.Fill(options.CacheKey.Name, mark, state, static s => s.Shape.KeepObserved(s.Options, s.Value, s.Observed, s.Max, s.Policy));
            if (kept is null)
            {
                cache.LogInnerCopyNotKept(LoggedKey.For(cache._masker, options.CallerKey, options.CacheKey.Name, shape.EntryType));
            }

            return kept == true;
        }

        /// <summary>The one adoption decision for an entry read from the inner tier: an observed entry is kept with its bounds, any other through <see cref="FillFromInnerRead"/>, and none when the cache does not keep it.</summary>
        /// <returns>False when no local copy is made.</returns>
        public bool KeepFetched(TOptions options, long mark, ICacheEntry<TValue> fetched, CachePolicy policy, bool advance = false)
        {
            if (!cache.Keeps(fetched))
            {
                return false;
            }

            return fetched is ObservedEntry
                ? FillObserved(options, mark, fetched, policy, advance)
                : FillFromInnerRead(options, mark, shape.Present(fetched.Value), policy, advance);
        }

        /// <summary>Stores and announces the value, or only keeps it locally while the inner tier is disconnected.</summary>
        public async ValueTask<bool> StoreAsync(TOptions options, TValue value, bool disconnected, CachePolicy policy)
        {
            if (disconnected)
            {
                return await InternalSetAsync(options, value, disconnected, policy).ConfigureAwait(false);
            }

            // Written before the event, so a node it wakes reads the new value.
            var (written, kept, counted) = await SetInnerAsync(options, value, disconnected, policy, keepRefused: false).ConfigureAwait(false);
            return written && await PublishSetAsync(options, counted).ConfigureAwait(false) && kept;
        }

        /// <param name="entry">The entry to keep locally, when the caller already built one for <paramref name="value"/>.</param>
        public async ValueTask<bool> InternalSetAsync(TOptions options, TValue value, bool disconnected, CachePolicy policy, bool keepRefused = false, ICacheEntry<TValue>? entry = null) =>
            (await SetInnerAsync(options, value, disconnected, policy, keepRefused, entry).ConfigureAwait(false)).Kept;

        /// <summary>Written and kept apart: a write the inner tier holds is announced either way.</summary>
        public async ValueTask<(bool Written, bool Kept, VersionedWrite Counted)> SetInnerAsync(TOptions options, TValue value, bool disconnected, CachePolicy policy, bool keepRefused, ICacheEntry<TValue>? entry = null)
        {
            try
            {
                if (disconnected)
                {
                    cache.LogSettingLocalOnly(Logged(options));
                    return (false, cache.ApplyLocal(options.CacheKey.Name, (Shape: shape, Options: options, Value: value, Max: policy.LocalExpirationDisconnected ?? cache._multiLayerCacheOptions.LocalMaxExpirationDisconnected, Entry: entry, Policy: policy), static s => s.Shape.KeepWhileDisconnected(s.Options, s.Value, s.Max, s.Entry, s.Policy)), default);
                }

                return await cache._background.WriteAsync(
                    options.CacheKey.Name,
                    (Cache: cache, Shape: shape, Options: options, Value: value, Entry: entry, Policy: policy, KeepRefused: keepRefused),
                    null,
                    static (s, keeper) => s.Shape.WriteInnerAsync(s.Options, s.Value, s.Policy, s.KeepRefused, keeper),
                    static (s, written, keeper) => (s.Shape.Written(written), s.Cache.KeepAfterInnerWrite(s.Shape.Written(written), s.KeepRefused, s.Policy, (s.Shape, s.Options, s.Value, s.Entry, Keeper: keeper, Written: written, s.Policy), static (x, max) => x.Shape.KeepWritten(x.Keeper, x.Options, x.Value, max, x.Entry, x.Shape.Version(x.Written), x.Policy), s.Options.Token), s.Shape.Counted(written)),
                    options.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (options.Token.IsCancellationRequested)
            {
                return (false, false, default);
            }
            catch (Exception ex)
            {
                cache.LogInnerCacheSetError(ex, Logged(options));
                return (false, false, default);
            }
        }

        public ValueTask<bool> PublishSetAsync(TOptions options, VersionedWrite counted = default)
        {
            ValueTask<bool> publishing;
            try
            {
                publishing = shape.AnnounceSetAsync(options, counted);
            }
            catch (Exception ex)
            {
                cache.LogSetEventError(ex, Logged(options));
                return new(false);
            }

            // Most events complete at once (broadcast off, or a buffered write): no state machine for those.
            return publishing.IsCompletedSuccessfully ? publishing : AwaitPublishAsync(publishing, options);
        }

        /// <summary>The key readers share an inner read under: reads that keep a hit for different local lifetimes are not shared.</summary>
        private static InFlightKey SharedReadKey(TOptions options, Type entryType, CachePolicy policy) =>
            new(options.CacheKey.Name, entryType, policy.LocalExpirationOnRead ?? policy.LocalExpiration, policy.LocalExpirationDisconnected);

        /// <summary>A source that ends with <paramref name="ct"/> or after <paramref name="budget"/>; <paramref name="timeout"/> is the budget's own source, set only when the clock is not the system one.</summary>
        private static CancellationTokenSource LinkReadBudget(TimeProvider clock, TimeSpan budget, CancellationToken ct, out CancellationTokenSource? timeout)
        {
            if (ReferenceEquals(clock, TimeProvider.System))
            {
                timeout = null;
                var system = CancellationTokenSource.CreateLinkedTokenSource(ct);
#pragma warning disable RS0030 // The system clock's timer is the linked source's own: no second source per read.
                system.CancelAfter(budget);
#pragma warning restore RS0030
                return system;
            }

            timeout = new CancellationTokenSource(budget, clock);
            return CancellationTokenSource.CreateLinkedTokenSource(ct, timeout.Token);
        }

        private async ValueTask<bool> AwaitPublishAsync(ValueTask<bool> publishing, TOptions options)
        {
            try
            {
                return await publishing.ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                cache.LogSetEventError(ex, Logged(options));
                return false;
            }
        }

        private LoggedKey Logged(TOptions options) => LoggedKey.For(cache._masker, options.CallerKey, options.CacheKey.Name, shape.EntryType);

        /// <summary>The inner read concurrent readers of one key share. A reader whose token cannot cancel, and that finds no read in progress, runs the read itself.</summary>
        private ValueTask<ICacheEntry<TValue>> FetchSharedInnerAsync(TOptions options, CachePolicy policy) =>
            !options.Token.CanBeCanceled
            && cache._innerReads.TryStart(SharedReadKey(options, shape.EntryType, policy), out var run)
                ? FetchAndEndAsync(options, policy, run)
                : FetchThroughRunAsync(options, policy);

        /// <summary>As <see cref="FetchAndKeepAsync"/>, run by the reader that started the read, which ends the run itself before its own task completes: out of the table and settled for the readers that joined.</summary>
        /// <remarks>Only for a token that cannot cancel: the reader never leaves, so the run needs no token of its own and its commit always runs. That reader awaits this one task, with no task of the run between and no cast of its result.</remarks>
        private async ValueTask<ICacheEntry<TValue>> FetchAndEndAsync(TOptions options, CachePolicy policy, IInFlightEnd<object?> run)
        {
            ICacheEntry<TValue> fetched;
            try
            {
                // The read and its commit are those of FetchAndKeepAsync, written again here. A call to it would cost this reader a second task, 224 B per read that yields.
                var mark = cache.MarkInnerRead(options.CacheKey.Name, options.TopicKey);
                fetched = await shape.ReadInnerAsync(options, policy).ConfigureAwait(false);
                if (fetched.Found)
                {
                    run.TryCommit((Entry: this, Options: options, Policy: policy, Fetched: fetched, Mark: mark), static s => s.Entry.Keep(s.Options, s.Policy, s.Fetched, s.Mark));
                }
            }
            catch (Exception ex)
            {
                // A failure before the read first yields ends the run here too, so no run is left behind.
                run.Fail(ex);
                throw;
            }

            run.Complete(fetched);
            return fetched;
        }

        /// <summary>The shared read through its run: a reader that can cancel starts it, and any reader that finds one in progress joins it.</summary>
        private async ValueTask<ICacheEntry<TValue>> FetchThroughRunAsync(TOptions options, CachePolicy policy) =>
            (ICacheEntry<TValue>)(await cache._innerReads.RunAsync(
                SharedReadKey(options, shape.EntryType, policy),
                (Entry: this, Options: options, Policy: policy),
                static (state, run) => state.Entry.FetchAndKeepAsync(state.Options.Token == run.Token ? state.Options : state.Options.WithToken(run.Token), state.Policy, run),
                options.Token).ConfigureAwait(false))!;

        /// <summary>The read and its commit, as the work of a run that <see cref="InFlight{TKey, TResult}"/> ends. <see cref="FetchAndEndAsync"/> holds the same steps for the reader that ends its run itself, so a change to either goes to both.</summary>
        private async ValueTask<object?> FetchAndKeepAsync(TOptions options, CachePolicy policy, IInFlightRun run)
        {
            var mark = cache.MarkInnerRead(options.CacheKey.Name, options.TopicKey);
            var fetched = await shape.ReadInnerAsync(options, policy).ConfigureAwait(false);
            if (fetched.Found)
            {
                // Committed only while a caller still waits, so a read every caller left cannot overwrite a fresh one.
                run.TryCommit((Entry: this, Options: options, Policy: policy, Fetched: fetched, Mark: mark), static s => s.Entry.Keep(s.Options, s.Policy, s.Fetched, s.Mark));
            }

            return fetched;
        }

        private async ValueTask<ICacheEntry<TValue>> FetchSharedStaleAwareAsync(TOptions options, CachePolicy policy) =>
            (ICacheEntry<TValue>)(await cache._staleInnerReads.RunAsync(
                SharedReadKey(options, shape.EntryType, policy),
                (Entry: this, Options: options, Policy: policy),
                static (state, run) => state.Entry.FetchAndKeepStaleAwareAsync(state.Options.Token == run.Token ? state.Options : state.Options.WithToken(run.Token), state.Policy, run),
                options.Token).ConfigureAwait(false))!;

        /// <summary>As <see cref="FetchAndKeepAsync"/>, with adoption on a stale miss. Captures the epoch and change generation before the read so a removal during the read prevents adoption.</summary>
        private async ValueTask<object?> FetchAndKeepStaleAwareAsync(TOptions options, CachePolicy policy, IInFlightRun run)
        {
            var name = options.CacheKey.Name;
            var began = cache.StaleDropNow();
            var epoch = cache.KeepEpoch(options.TopicKey);
            var change = cache.KeepChange(name);
            var mark = cache.MarkInnerRead(name, options.TopicKey);
            var fetched = await shape.ReadInnerOrStaleAsync(options, policy).ConfigureAwait(false);
            if (fetched.Found)
            {
                // A value Redis holds now has replaced the expired copy a failed removal left, so its note has no copy to refuse.
                cache.ClearStaleDrop(name, began);
                run.TryCommit((Entry: this, Options: options, Policy: policy, Fetched: fetched, Mark: mark), static s => s.Entry.Keep(s.Options, s.Policy, s.Fetched, s.Mark));
            }
            else if (fetched is IStaleMiss miss)
            {
                // Peers may adopt the copy this read saw, refused here or not, so a later fill on this node announces itself either way.
                cache.NoteStaleMiss(name, miss);

                // A copy older than a generated value that could not remove it answers nobody.
                if (cache.RefusesStale(name, miss))
                {
                    return miss.Miss;
                }

                run.TryCommit(
                    (Cache: cache, Name: name, Topic: options.TopicKey, Miss: miss, Epoch: epoch, Change: change, Policy: policy),
                    static s => s.Cache.AdoptStale(s.Name, s.Topic, s.Miss, s.Epoch, s.Change, s.Policy));

                // A change of the key heard while the read ran wins over the copy for every caller that shares the read, a caller that joined after it
                // included. Lost events only end what the node keeps: the copy was confirmed on the master.
                if (cache.KeepChange(name) != change)
                {
                    return miss.Miss;
                }
            }

            return fetched;
        }

        private bool Keep(TOptions options, CachePolicy policy, ICacheEntry<TValue> fetched, long mark)
        {
            shape.LogFoundInner(options);
            shape.Adopt(ref options, fetched);
            return KeepFetched(options, mark, fetched, policy);
        }

        private async ValueTask RehydrateAsync(CacheKey originalCacheKey, DateTimeOffset entryExpiration, Func<CancellationToken, Task<TValue>> generator, CachePolicy policy, TimeSpan duration, TimeSpan? rehydrateJitter, RehydrateRun run, RehydrateOverride? shaped, CancellationToken ct)
        {
            // What the adoption read saw, so the store below can refuse to overwrite a write that landed while the generator ran.
            var stamp = new StampBox();
            var adoption = shaped is null ? null : new StrongBox<(bool Local, ICacheEntry<TValue>? Entry)>();
            if (await TryAdoptInnerAsync(originalCacheKey, entryExpiration, policy, duration, run, stamp, ct, adoption).ConfigureAwait(false))
            {
                return;
            }

            var stamped = shaped is not null && SetRehydrateSource(shaped, adoption!.Value, stamp, policy);

            var newValue = await generator(ct).ConfigureAwait(false);
            var empty = shape.IsEmpty(newValue);
            if (empty && !cache._multiLayerCacheOptions.CacheNullValues)
            {
                return;
            }
            var rehydrateOptions = BuildRehydrateOptions(originalCacheKey, entryExpiration, policy, duration, rehydrateJitter, empty, shaped, ct);
            var rehydrateExpiration = rehydrateOptions.Expiration;
            if (shaped is not null)
            {
                var validators = EntryValidators.Of(shaped.Metadata);
                var lifetime = rehydrateExpiration == DateTimeOffset.MaxValue ? (TimeSpan?)null : rehydrateExpiration - cache._clock.GetUtcNow();
                rehydrateOptions.Metadata = EntryValidators.From(validators?.ETag, validators?.LastModified, lifetime);
                policy = shaped.SkipFailSafe ? WithoutFailSafe(policy) : policy;
            }

            var value = shape.Present(newValue);
            var confirmStamp = stamped ? stamp : null;
            var stored = shaped?.NotModified == true
                ? await StoreConfirmedAsync(originalCacheKey, entryExpiration, rehydrateOptions, value, policy, duration, run, confirmStamp, shaped, ct).ConfigureAwait(false)
                : await StoreRehydratedAsync(originalCacheKey, entryExpiration, rehydrateOptions, value, policy, duration, run, stamp, ct).ConfigureAwait(false);
            if (!stored)
            {
                // A run timeout that ended the store is the coordinator's to report, not a write failure.
                ct.ThrowIfCancellationRequested();
                throw new RehydrateWriteFailedException(originalCacheKey.Name);
            }
        }

        private TOptions BuildRehydrateOptions(CacheKey originalCacheKey, DateTimeOffset entryExpiration, CachePolicy policy, TimeSpan duration, TimeSpan? jitter, bool empty, RehydrateOverride? shaped, CancellationToken ct)
        {
            // A transition to empty preserves the original deadline. A confirmation renews the observed entry.
            if (empty && shaped?.NotModified != true)
            {
                return shaped is null
                    ? shape.BuildOptions(originalCacheKey, entryExpiration, ct)
                    : shape.BuildOwn(originalCacheKey, entryExpiration, ct);
            }

            if (shaped?.Expiration is { } own)
            {
                return shape.BuildOwn(originalCacheKey, own, ct);
            }

            var lifetime = shaped is null ? duration : cache.ResolveDuration(policy);
            return shape.BuildJittered(originalCacheKey, lifetime, jitter, ct);
        }

        private ValueTask<bool> StoreRehydratedAsync(CacheKey originalCacheKey, DateTimeOffset entryExpiration, TOptions options, TValue value, CachePolicy policy, TimeSpan duration, RehydrateRun run, StampBox stamp, CancellationToken ct)
        {
            var disconnected = cache.GetInnerCacheDisconnected();
            // An adoption read that failed or timed out saw nothing to compare against: the value then fills only an absent key.
            if (!disconnected && shape.CanStamp && shape.CanAdopt && !shape.InnerIsNull && !stamp.TryGet(out _))
            {
                stamp.Record(null);
            }

            return !disconnected && shape.CanStamp && stamp.TryGet(out _)
                ? StoreIfUnchangedAsync(originalCacheKey, entryExpiration, options, value, policy, duration, run, stamp, ct)
                : StoreAsync(options, value, disconnected, policy);
        }

        private bool SetRehydrateSource(RehydrateOverride shaped, (bool Local, ICacheEntry<TValue>? Entry) adoption, StampBox stamp, CachePolicy policy)
        {
            if (adoption.Local)
            {
                // Start taking local turns before the generator can overlap a write or removal.
                cache._background.Track();
                shaped.SawLocal();
                return false;
            }

            if (adoption.Entry is { Found: true } seen && shape.StampedTier is { } tier && stamp.TryGet(out var held) && held is not null)
            {
                shaped.SawStamped(seen, held, tier, policy);
                return true;
            }

            return false;
        }

        private ValueTask<bool> StoreConfirmedAsync(CacheKey originalCacheKey, DateTimeOffset entryExpiration, TOptions options, TValue value, CachePolicy policy, TimeSpan duration, RehydrateRun run, StampBox? stamp, RehydrateOverride shaped, CancellationToken ct)
        {
            shaped.BeforeConfirmedStore();
            ct.ThrowIfCancellationRequested();
            if (shaped.LocalEntry is { } local)
            {
                var disconnected = !shape.InnerIsNull || cache.GetInnerCacheDisconnected();
                var max = disconnected ? cache.DisconnectedLifetime(policy) : cache.ConnectedLifetime(policy);
                var current = false;
                var stored = cache.ApplyLocal(options.CacheKey.Name,
                    (Cache: cache, Shape: shape, Options: options, Value: value, Policy: policy, Max: max, Local: local, Disconnected: disconnected),
                    s =>
                    {
                        current = s.Cache.IsLocalEntry(s.Options.CacheKey.Name, s.Local);
                        return !current || (s.Disconnected
                            ? s.Shape.KeepWhileDisconnected(s.Options, s.Value, s.Max, null, s.Policy)
                            : s.Shape.KeepLocal(s.Options, s.Value, s.Max, s.Policy));
                    });
                return current && stored && !disconnected
                    ? PublishSetAsync(options)
                    : new ValueTask<bool>(stored);
            }

            return stamp is not null
                ? StoreIfUnchangedAsync(originalCacheKey, entryExpiration, options, value, policy, duration, run, stamp, ct, again: true)
                : new ValueTask<bool>(true);
        }

        /// <summary>Writes the value over what the adoption read saw; when a write has landed since, that one stands and is kept here instead, and nothing is announced.</summary>
        private async ValueTask<bool> StoreIfUnchangedAsync(CacheKey originalCacheKey, DateTimeOffset entryExpiration, TOptions options, TValue value, CachePolicy policy, TimeSpan duration, RehydrateRun run, StampBox stamp, CancellationToken ct, bool again = false)
        {
            switch (await shape.StoreStampedAsync(options, value, policy, stamp).ConfigureAwait(false))
            {
                case StampedWrite.Won:
                    // Written before the event, so a node it wakes reads the new value.
                    return await PublishSetAsync(options).ConfigureAwait(false);
                case StampedWrite.Lost:
                    var now = new StampBox();
                    if (await TryAdoptInnerAsync(originalCacheKey, entryExpiration, policy, duration, run, now, ct).ConfigureAwait(false))
                    {
                        return true;
                    }

                    // Gone since the read, by expiry or a removal: the value fills the key only if it is still absent, once.
                    if (!again && now.TryGet(out var held) && held is null)
                    {
                        var absent = new StampBox();
                        absent.Record(null);
                        return await StoreIfUnchangedAsync(originalCacheKey, entryExpiration, options, value, policy, duration, run, absent, ct, again: true).ConfigureAwait(false);
                    }

                    return true;
                default:
                    return false;
            }
        }

        /// <summary>Keeps the inner tier's copy when another node already refreshed it, so the generator is not run again; true only when the copy was kept.</summary>
        private async ValueTask<bool> TryAdoptInnerAsync(CacheKey originalCacheKey, DateTimeOffset entryExpiration, CachePolicy policy, TimeSpan duration, RehydrateRun run, StampBox stamp, CancellationToken ct, StrongBox<(bool Local, ICacheEntry<TValue>? Entry)>? adoption = null)
        {
            if (shape.InnerIsNull || cache.GetInnerCacheDisconnected())
            {
                if (adoption is not null)
                {
                    adoption.Value = (true, null);
                }

                return false;
            }

            if (!shape.CanAdopt)
            {
                return false;
            }

            var rehydrate = policy.Rehydrate!;
            var options = shape.BuildOptions(originalCacheKey, entryExpiration, ct);
            var budget = RehydrationCoordinator.AdoptReadTimeout(rehydrate, duration);
            var read = LinkReadBudget(cache._clock, budget, ct, out var timeout);
            using var timeoutScope = timeout;
            using var readScope = read;
            var mark = cache.MarkInnerRead(options.CacheKey.Name, options.TopicKey);
            Task<ICacheEntry<TValue>>? reading = null;
            ICacheEntry<TValue> fetched;
            try
            {
                reading = shape.ReadForAdoptionAsync(options.WithToken(read.Token), policy, stamp).AsTask();
                // The token alone does not bound a read that ignores it; an abandoned read is never kept, as nothing below runs for it.
                fetched = await reading.WaitAsync(budget, cache._clock, ct).ConfigureAwait(false);
            }
            catch (Exception ex) when (!(ex is OperationCanceledException && ct.IsCancellationRequested))
            {
                await read.CancelAsync().ConfigureAwait(false);
                reading?.Forget();
                ReportAdoptReadFailed(ex, originalCacheKey, rehydrate);
                return false;
            }

            ct.ThrowIfCancellationRequested();
            if (adoption is not null)
            {
                adoption.Value = (false, fetched);
            }

            if (!fetched.Found || !InnerCopyFreshEnough(fetched.Expiration, cache._clock.GetUtcNow(), rehydrate.Threshold, duration))
            {
                return false;
            }

            try
            {
                if (!Keep(options, policy, fetched, mark))
                {
                    return false;
                }
            }
            catch (Exception ex) when (!(ex is OperationCanceledException && ct.IsCancellationRequested))
            {
                cache.LogRehydrateAdoptFailed(ex, LoggedKey.For(cache._masker, originalCacheKey, shape.EntryType));
                return false;
            }

            run.Adopt(originalCacheKey);
            return true;
        }

        private void ReportAdoptReadFailed(Exception ex, CacheKey originalCacheKey, RehydrateOptions rehydrate)
        {
            var timedOut = ex is TimeoutException or OperationCanceledException;
            var logged = LoggedKey.For(cache._masker, originalCacheKey, shape.EntryType);
            if (timedOut)
            {
                cache.LogRehydrateInnerReadTimedOut(logged);
            }
            else
            {
                cache.LogRehydrateInnerReadFailed(ex, logged);
            }

            cache._rehydrator.TrackAdoptReadFailed(rehydrate, shape.Kind, originalCacheKey, timedOut ? "timeout" : "error");
        }
    }
}
