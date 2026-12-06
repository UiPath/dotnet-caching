namespace UiPath.Caching;

internal sealed partial class MultilayerCache
{
    /// <summary>
    /// A generated value that asks for less than both tiers (<see cref="GeneratedValue{T}.Storage"/>): <see cref="GeneratedStorage.MemoryOnly"/> is kept in
    /// the local tier only, with no inner write and no event; <see cref="GeneratedStorage.None"/> is kept nowhere. Either way the caller, and the calls that
    /// joined the run, get the value.
    /// </summary>
    private ICacheEntry<T?> StoreScoped<T>(CacheEntryOptions options, GeneratedValue<T> generated, CachePolicy policy, in GenerationScope scope)
    {
        var entry = _cacheEntryFactory.Create<T?>(generated.Value, options.Expiration);

        // A generator every caller left answers for nobody, and a newer run may have kept its own value.
        if (scope.IsAbandoned)
        {
            return entry;
        }

        var kept = generated.Storage == GeneratedStorage.MemoryOnly
            && (generated.Value is not null || _multiLayerCacheOptions.CacheNullValues)
            && KeepScopedLocally(options, generated.Value, generated.SkipFailSafe ? WithoutFailSafe(policy) : policy, entry, scope);
        if (!kept && generated.SkipFailSafe)
        {
            DropKeptForUnstored(options.CacheKey.Name);
        }

        RecordLateWrite(kept);
        return entry;
    }

    /// <summary>Keeps the value locally in the key's turn, for the disconnected cap after a read the inner tier could not confirm; refused when the key was written or removed since the generator started.</summary>
    private bool KeepScopedLocally<T>(CacheEntryOptions options, T? value, CachePolicy policy, ICacheEntry<T?> entry, in GenerationScope scope)
    {
        var max = GetInnerCacheDisconnected() || scope.InnerUnconfirmed ? DisconnectedLifetime(policy) : ConnectedLifetime(policy);
        try
        {
            return ApplyLocal(
                options.CacheKey.Name,
                (Cache: this, Options: options, Value: value, Policy: policy, Entry: entry, Max: max, scope.Fill),
                static s =>
                {
                    if (!s.Cache._background.FillIntact(s.Options.CacheKey.Name, s.Fill))
                    {
                        s.Cache._background.FillSuperseded();
                        return false;
                    }

                    return s.Cache.MemorySet(s.Options, s.Value, s.Max, s.Entry, s.Policy);
                });
        }
        catch (Exception ex)
        {
            LogInnerCacheSetError(ex, Logged(options, typeof(T)));
            return false;
        }
    }
}
