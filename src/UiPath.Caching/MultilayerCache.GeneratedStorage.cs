namespace UiPath.Caching;

internal sealed partial class MultilayerCache
{
    /// <summary>The token a store of a run's value uses: the starter's, unless it was cancelled while callers that joined still wait for the value, then the run's, which outlives it.</summary>
    private static CancellationToken RunToken(in CacheEntryOptions options, in GenerationScope scope) =>
        options.Token.IsCancellationRequested && !scope.IsAbandoned ? scope.Token : options.Token;

    /// <summary>
    /// A generated value that asks for less than both tiers (<see cref="GeneratedValue{T}.Storage"/>): <see cref="GeneratedStorage.MemoryOnly"/> is kept in
    /// the local tier only, with no inner write and no event; <see cref="GeneratedStorage.None"/> is kept nowhere. Either way the caller, and the calls that
    /// joined the run, get the value. Runs before the check for a value already past its expiration, which keeps nothing and leaves the kept value as
    /// <see cref="GeneratedStorage.None"/> does. An undefined storage throws.
    /// </summary>
    private ValueTask<ICacheEntry<T?>> StoreScoped<T>(CacheEntryOptions options, GeneratedValue<T> generated, CachePolicy policy, in GenerationScope scope)
    {
        var memoryOnly = GeneratedStorageCheck.Defined(generated.Storage) == GeneratedStorage.MemoryOnly;
        var entry = _cacheEntryFactory.Create<T?>(generated.Value, options.Expiration);

        // A generator every caller left answers for nobody, and a newer run may have kept its own value.
        if (scope.IsAbandoned)
        {
            return new(entry);
        }

        var live = generated.Expiration is not { } at || at > _clock.GetUtcNow();
        var uncachedNull = generated.Value is null && !_multiLayerCacheOptions.CacheNullValues;
        var kept = memoryOnly && live && !uncachedNull && KeepScopedLocally(options, generated.Value, generated.SkipFailSafe ? WithoutFailSafe(policy) : policy, entry, scope);

        // A null that is not cached is still the source's newer answer, as for a value stored in both tiers; a keep refused as superseded leaves the kept value.
        if (!kept && (generated.SkipFailSafe || (memoryOnly && live && uncachedNull)))
        {
            DropKeptForUnstored(options.CacheKey.Name);
        }

        if (memoryOnly)
        {
            RecordLateWrite(kept);
        }
        else
        {
            RecordLateUnstored();
        }

        // The inner tier may still hold the expired copy of an earlier value, which a stale miss would adopt again as the kept value. Only a policy that keeps such copies can have left one.
        if (!generated.SkipFailSafe || !StaleCopy.Wanted(policy) || !_innerTier.GivesStaleCopies || _innerCache is not IStaleCopyTier tier)
        {
            return new(entry);
        }

        if (GetInnerCacheDisconnected() || scope.InnerUnconfirmed)
        {
            // No removal can be confirmed, as the tier reads as down or the read of this run was not answered: the copy is refused until the note ends.
            OweStaleDrop(options.CacheKey.Name, policy);
            return new(entry);
        }

        return DropStaleCopyAsync(tier, options, entry, policy, RunToken(options, scope));
    }

    /// <summary>
    /// A value that skips fail-safe and is stored in both tiers replaces the expired copy only when the shared write happens. When it did not, as the tier reads as down, the write failed or
    /// the value is a null that is not cached, the copy stays and is refused as a failed removal is; when it did, the key's note ends.
    /// </summary>
    private void SettleSkippedStore(string name, CachePolicy? skipped, bool written, long began)
    {
        if (skipped is not { } original || !StaleCopy.Wanted(original) || !_innerTier.GivesStaleCopies)
        {
            return;
        }

        if (written)
        {
            ClearStaleDrop(name, began);
        }
        else
        {
            OweStaleDrop(name, original);
        }
    }

    private long BeganSkippedStore(CachePolicy? skipped) => skipped is null ? 0 : StaleDropNow();

    /// <summary>Settles the note of a fill and returns the entry it adopted, or <paramref name="entry"/>; not async, so the miss path keeps the state machine it had.</summary>
    private ICacheEntry<T?> SettleFill<T>(string name, Filled<T> filled, ICacheEntry<T?> entry, CachePolicy policy, CachePolicy? skipped, long began, out bool announce)
    {
        SettleSkippedStore(name, skipped, filled.Won || filled.Removed || filled.Adopted is not null, began);
        announce = filled.Won && AnnouncesFill(policy, name);
        return filled.Adopted ?? entry;
    }

    /// <summary>A null that is not cached writes nothing, so the expired copy stays.</summary>
    private void SettleUncachedNull<T>(string name, T? ret, CachePolicy? skipped, GenerationScope scope, long began)
    {
        if (skipped is not null && ret is null && !_multiLayerCacheOptions.CacheNullValues && !scope.IsAbandoned)
        {
            SettleSkippedStore(name, skipped, false, began);
        }
    }

    // The removal and the note follow the policy of the caller whose run generated the value. A key that callers read under different policies has the guarantee of that caller only: a reader
    // whose policy keeps copies in the shared tier, where the generating caller's did not, may adopt a copy the removal skipped. This limit is documented, and no per-key widest policy is kept.
    private async ValueTask<ICacheEntry<T?>> DropStaleCopyAsync<T>(IStaleCopyTier tier, CacheEntryOptions options, ICacheEntry<T?> entry, CachePolicy policy, CancellationToken token)
    {
        var began = StaleDropNow();
        try
        {
            await tier.DropStaleCopyAsync<T>(options.CacheKey, token).ConfigureAwait(false);
            ClearStaleDrop(options.CacheKey.Name, began);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            // The caller has its value and the removal did not finish: the copy may stay, so it is refused, with nothing to report.
            OweStaleDrop(options.CacheKey.Name, policy);
        }
        catch (Exception ex)
        {
            // The caller has its value; the removal is best effort. The copy stays, so it is refused as the tier is down.
            LogInnerCacheRemoveError(ex, Logged(options, typeof(T)));
            OweStaleDrop(options.CacheKey.Name, policy);
        }

        return entry;
    }

    /// <summary>
    /// Keeps the value locally in the key's turn, for the disconnected cap after a read the inner tier could not confirm. Refused when the key was written
    /// or removed since the generator started, and when the local tier already holds a value for it: the caller missed there, so that value came after the miss,
    /// from a write or a read of this node, and no inner fill is made to arbitrate between the two. A refused keep reads no entry as served and counts no
    /// change of the key's stripe.
    /// </summary>
    private bool KeepScopedLocally<T>(CacheEntryOptions options, T? value, CachePolicy policy, ICacheEntry<T?> entry, in GenerationScope scope)
    {
        var max = GetInnerCacheDisconnected() || scope.InnerUnconfirmed ? DisconnectedLifetime(policy) : ConnectedLifetime(policy);
        try
        {
            return _background.ApplyUnless(
                options.CacheKey.Name,
                (Cache: this, Options: options, Value: value, Policy: policy, Entry: entry, Max: max, scope.Fill),
                static s =>
                {
                    var name = s.Options.CacheKey.Name;
                    if (s.Cache._background.FillIntact(name, s.Fill) && !s.Cache.HoldsLocalValue<T>(name))
                    {
                        return false;
                    }

                    s.Cache._background.FillSuperseded();
                    return true;
                },
                static s => s.Cache.MemorySet(s.Options, s.Value, s.Max, s.Entry, s.Policy));
        }
        catch (Exception ex)
        {
            LogInnerCacheSetError(ex, Logged(options, typeof(T)));
            return false;
        }
    }

    /// <summary>Whether the local tier holds a live value of the key, without marking it read: no caller is served it.</summary>
    private bool HoldsLocalValue<T>(string name) =>
        _memoryCache.TryGetValue(name, out ICacheEntry<T?>? held) && held!.Found && Live(held);
}
