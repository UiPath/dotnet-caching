namespace UiPath.Caching;

internal sealed partial class MultilayerCache
{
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

        // The inner tier may still hold the expired copy of an earlier value, which a stale miss would adopt again as the kept value.
        return generated.SkipFailSafe && _innerTier.GivesStaleCopies && _innerCache is IStaleCopyTier tier && !GetInnerCacheDisconnected()
            ? DropStaleCopyAsync(tier, options, entry)
            : new(entry);
    }

    private async ValueTask<ICacheEntry<T?>> DropStaleCopyAsync<T>(IStaleCopyTier tier, CacheEntryOptions options, ICacheEntry<T?> entry)
    {
        try
        {
            await tier.DropStaleCopyAsync<T>(options.CacheKey, options.Token).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // The caller has its value; the removal is best effort.
            LogInnerCacheRemoveError(ex, Logged(options, typeof(T)));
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
