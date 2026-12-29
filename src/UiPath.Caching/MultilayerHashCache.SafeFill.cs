namespace UiPath.Caching;

internal sealed partial class MultilayerHashCache
{
    private enum FillState
    {
        Failed,
        Won,
        Existed,
        Superseded,
    }

    /// <summary>Listens for peers' writes of the key and watches it for changes until <see cref="EndFill"/>; untracked with no inner tier to fill.</summary>
    private long BeginFill(InternalHashCacheEntryOptions options)
    {
        if (!_sharedInner)
        {
            return BackgroundWrites.Untracked;
        }

        MarkInnerRead(options.CacheKey.Name, options.TopicKey);
        return _background.BeginFill(options.CacheKey.Name, topic: options.TopicKey);
    }

    private void EndFill(string name, long fill)
    {
        if (fill != BackgroundWrites.Untracked)
        {
            _background.EndFill(name);
        }
    }

    /// <summary>Writes the generated hash only if the key is absent; answers the stored hash, kept here, when it was not.</summary>
    private async ValueTask<ICacheEntry<IDictionary<string, T?>>?> FillHashAsync<T>(InternalHashCacheEntryOptions options, IDictionary<string, T?> values, CachePolicy policy, ISharedHashTier tier, long fill, bool healed = false)
    {
        FillState state;
        try
        {
            state = await _background.FillAsync(
                options.CacheKey.Name,
                (Cache: this, Options: options, Values: values, Policy: policy, Tier: tier, Fill: fill),
                static (s, keeper) => s.Cache.FillInnerAsync(s.Options, s.Values, s.Policy, s.Tier, s.Fill, keeper),
                static (s, written, keeper) => s.Cache.KeepFilled(s.Options, s.Values, s.Policy, s.Fill, written, keeper),
                options.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (options.Token.IsCancellationRequested)
        {
            return null;
        }
        catch (Exception ex)
        {
            LogInnerCacheSetError(ex, Logged(options, typeof(T)));
            return null;
        }

        return state == FillState.Existed
            ? await AdoptStoredAsync(options, values, policy, tier, fill, healed).ConfigureAwait(false)
            : null;
    }

    private async ValueTask<(FillState State, VersionedWrite Counted)> FillInnerAsync<T>(InternalHashCacheEntryOptions options, IDictionary<string, T?> values, CachePolicy policy, ISharedHashTier tier, long fill, BackgroundWrites.Keeper keeper)
    {
        VersionedWrite counted = default;
        var sent = false;
        try
        {
            // Just before the command: a write or removal since the generator started leaves the key to it.
            if (!_background.FillIntact(options.CacheKey.Name, fill))
            {
                return (FillState.Superseded, default);
            }

            sent = true;
            counted = await tier.FillVersionedAsync<T?>(options.CacheKey, values, new HashCacheEntryOptions(options.Expiration, null, options.Metadata, options.SetOption), policy, _peerLimits, _versioned is not null, options.Token).ConfigureAwait(false);
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && options.Token.IsCancellationRequested))
        {
            LogInnerCacheSetError(ex, Logged(options, typeof(T)));
        }
        finally
        {
            if (sent)
            {
                // A fill that found the key left the hash as it was.
                if (!counted.Existed)
                {
                    Returned(keeper, options.CacheKey.Name, counted.Written ? counted.Version : 0);
                }

                FillStored<T>(options, counted, fill);
            }
        }

        if (counted.Written)
        {
            return (FillState.Won, counted);
        }

        return (counted.Existed ? FillState.Existed : FillState.Failed, counted);
    }

    private FillState KeepFilled<T>(InternalHashCacheEntryOptions options, IDictionary<string, T?> values, CachePolicy policy, long fill, (FillState State, VersionedWrite Counted) written, BackgroundWrites.Keeper keeper)
    {
        if (written.State == FillState.Superseded)
        {
            _background.FillSuperseded();
            return written.State;
        }

        switch (written.State)
        {
            case FillState.Won:
                KeepIfIntact(keeper, options, values, ConnectedLifetime(policy), _versioned is null ? 0 : written.Counted.Version, policy, fill);
                break;
            case FillState.Failed when !options.Token.IsCancellationRequested:
                // As a refused write is kept: for the disconnected cap.
                options.NotLanded = true;
                KeepIfIntact(keeper, options, values, DisconnectedLifetime(policy), 0, policy, fill);
                break;
        }

        return written.State;
    }

    /// <summary>The check and the keep are one step under the key's exclusion, so a removal cannot land between them.</summary>
    private void KeepIfIntact<T>(BackgroundWrites.Keeper keeper, InternalHashCacheEntryOptions options, IDictionary<string, T?> values, TimeSpan? max, long version, CachePolicy policy, long fill)
    {
        options.Version = version;
        keeper.Local(
            options.CacheKey.Name,
            (Cache: this, Options: options, Values: values, Max: max, Policy: policy, Fill: fill, Keeper: keeper),
            static s =>
            {
                if (s.Keeper.Unheard || !s.Cache._background.FillIntact(s.Options.CacheKey.Name, s.Fill))
                {
                    s.Cache._background.FillSuperseded();
                    return false;
                }

                if (s.Keeper.Overlapped(s.Options.CacheKey.Name, s.Options.Version))
                {
                    s.Cache._background.FillSuperseded();
                    return s.Cache.DropOverheard(s.Options.CacheKey.Name);
                }

                return s.Cache.MemorySet(s.Options, s.Values, s.Max, policy: s.Policy, read: true);
            },
            static s => s.Cache.DropSuperseded(s.Options.CacheKey.Name, s.Keeper),
            options.Version);
    }

    private async ValueTask<ICacheEntry<IDictionary<string, T?>>?> AdoptStoredAsync<T>(InternalHashCacheEntryOptions options, IDictionary<string, T?> values, CachePolicy policy, ISharedHashTier tier, long fill, bool healed)
    {
        var shape = new HashShape<T>(this);
        // After the fill's own write, which counts as a change of the key, and before the read that no event may hide behind.
        var mark = MarkInnerRead(options.CacheKey.Name, options.TopicKey);
        ICacheEntry<IDictionary<string, T?>> stored;
        try
        {
            stored = await shape.ReadForAdoptionAsync(options, policy, new StampBox()).ConfigureAwait(false);
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && options.Token.IsCancellationRequested))
        {
            LogInnerCacheSetError(ex, Logged(options, typeof(T)));
            return null;
        }

        if (stored is UnreadableEntry<IDictionary<string, T?>>)
        {
            // A field no serializer reads would stay unreadable under a fill that only writes an absent key: it is removed, only while it is what was read, and the fill goes once more.
            return !healed && _background.FillIntact(options.CacheKey.Name, fill) && await RemoveUnreadableAsync<T>(options, policy, tier).ConfigureAwait(false)
                ? await FillHashAsync(options, values, policy, tier, fill, healed: true).ConfigureAwait(false)
                : null;
        }

        if (!stored.Found)
        {
            return null;
        }

        var adopted = options;
        shape.Adopt(ref adopted, stored);
        Layered<T>().KeepFetched(adopted, mark, stored, policy);
        return stored;
    }

    private async ValueTask<bool> RemoveUnreadableAsync<T>(InternalHashCacheEntryOptions options, CachePolicy policy, ISharedHashTier tier)
    {
        try
        {
            return await tier.RemoveIfUnreadableAsync<T>(options.CacheKey, policy, options.Token).ConfigureAwait(false);
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && options.Token.IsCancellationRequested))
        {
            LogInnerCacheSetError(ex, Logged(options, typeof(T)));
            return false;
        }
    }

    private async ValueTask<bool> FillDetachedAsync<T>(InternalHashCacheEntryOptions options, IDictionary<string, T?> values, CachePolicy policy, LocalEntry<T> local, long fill, CancellationToken token)
    {
        try
        {
            return await FillDetachedCoreAsync(options, values, policy, local, fill, token).ConfigureAwait(false);
        }
        finally
        {
            EndFill(options.CacheKey.Name, fill);
        }
    }

    private async ValueTask<bool> FillDetachedCoreAsync<T>(InternalHashCacheEntryOptions options, IDictionary<string, T?> values, CachePolicy policy, LocalEntry<T> local, long fill, CancellationToken token)
    {
        if (_innerCache is not ISharedHashTier tier)
        {
            return await WriteDetachedAsync(options, values, policy, local, token).ConfigureAwait(false);
        }

        VersionedWrite counted = default;
        var sent = false;
        try
        {
            // The key may have changed while the write waited in the queue, or before the hash was kept ahead of it: that change told the kept copy nothing.
            if (!_background.FillIntact(options.CacheKey.Name, fill))
            {
                _background.FillSuperseded();
                DropFilled(options.CacheKey.Name, local.Entry!);
                Returned(options.CacheKey.Name, local.Pending, 0);
                return false;
            }

            sent = true;
            counted = await tier.FillVersionedAsync<T?>(options.CacheKey, values, new HashCacheEntryOptions(options.Expiration, null, options.Metadata, options.SetOption), policy, _peerLimits, _versioned is not null, token).ConfigureAwait(false);
            local.Counted = counted;
            Returned(options.CacheKey.Name, local.Pending, counted.Written ? counted.Version : 0);
            if (counted.Existed)
            {
                // The stored hash is not the one kept ahead of the write: dropped, so the next read takes it from the inner tier.
                DropFilled(options.CacheKey.Name, local.Entry!);
                return true;
            }

            return counted.Written;
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            Returned(options.CacheKey.Name, local.Pending, 0);
            throw;
        }
        catch (Exception ex)
        {
            Returned(options.CacheKey.Name, local.Pending, 0);
            LogInnerCacheSetError(ex, Logged(options, typeof(T)));
            return false;
        }
        finally
        {
            if (sent)
            {
                FillStored<T>(options, counted, fill);
            }

            if (counted is { Written: false, Existed: false })
            {
                MarkNotLanded(options.CacheKey.Name, local.Entry, new LostWrite(0, null, false));
            }
        }
    }

    /// <summary>The hash kept ahead of a fill is not in the inner tier: it goes, and what merges made of it. A whole write since is not made of it and stays; none comes between in the key's local turn.</summary>
    private void DropFilled(string name, object filled) =>
        ApplyLocal(name, (Cache: this, Name: name, Filled: filled), static s =>
        {
            s.Cache.DropReplacement(s.Name, s.Filled, renewed: false);
            return true;
        });
}
