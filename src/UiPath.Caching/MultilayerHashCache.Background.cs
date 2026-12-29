namespace UiPath.Caching;

internal sealed partial class MultilayerHashCache : IAsyncDisposable
{
    public async ValueTask DisposeAsync()
    {
        await DrainBackgroundAsync().ConfigureAwait(false);
        Dispose();
    }

    /// <summary>Local at once for the disconnected cap; the inner write, the promotion and the event follow detached.</summary>
    private bool SetInBackground<T>(InternalHashCacheEntryOptions options, IDictionary<string, T?> values, CachePolicy policy)
    {
        var local = new LocalEntry<T> { Commit = NewCommit() };
        if (_versioned is not null)
        {
            local.Pending = new OwnWrite([.. values.Keys], replace: !options.Partial);
        }

        if (!options.Partial)
        {
            local.Entry = NewEntry(options, values);
        }

        return _background.RunAppending(
            options.CacheKey.Name,
            (Cache: this, Options: options, Value: values, Policy: policy, Local: local),
            static s => s.Cache.KeepBackground(s.Options, s.Value, s.Policy, s.Local),
            static (s, token) => s.Cache.DetachedWriteAsync(s, static (s, token) => s.Cache.WriteDetachedAsync(s.Options, s.Value, s.Policy, s.Local, token), static s => s.Cache.PromoteDetached(s.Options, s.Policy, s.Local), static s => s.Cache.Layered<T>().PublishSetAsync(s.Options, s.Local.Counted), token),
            static s => s.Cache.DropSuperseded(s.Options.CacheKey.Name),
            appended: options.Partial ? BackgroundWrites.Appended.Part : BackgroundWrites.Appended.Whole,
            placed: static (s, order) => s.Local.Order = order);
    }

    /// <summary>A merge builds it under the merge lock from the hash held here, or leaves none.</summary>
    private bool KeepBackground<T>(InternalHashCacheEntryOptions options, IDictionary<string, T?> values, CachePolicy policy, LocalEntry<T> local)
    {
        if (!options.Partial)
        {
            options.Own = local.Pending is null ? null : [local.Pending];
            return MemorySet(options, local.Entry!, DisconnectedLifetime(policy), policy, commit: local.Commit);
        }

        lock (MergeLock(options.CacheKey.Name))
        {
            var merges = TryMergeLocal(ref options, values, out var merged, out var held, local.Pending);
            if (merges || OnlyTier)
            {
                local.Entry = CreateEntry(merged ?? values, options);
                LinkMade(merges ? held : null, local.Entry);
                var kept = MemorySet(options, local.Entry, DisconnectedLifetime(policy), merges ? policy : null, commit: local.Commit);
                if (!merges || MergeStands(options.CacheKey.Name, held!))
                {
                    return kept;
                }
            }
        }

        DropAwaitingRefresh(options.CacheKey.Name);
        return true;
    }

    private void FillInBackground<T>(InternalHashCacheEntryOptions options, IDictionary<string, T?> values, CachePolicy policy, long fill)
    {
        var local = new LocalEntry<T> { Entry = NewEntry(options, values), Commit = NewCommit() };
        if (_versioned is not null)
        {
            local.Pending = new OwnWrite([.. values.Keys], replace: true);
            options.Own = [local.Pending];
        }

        if (fill != BackgroundWrites.Untracked)
        {
            _background.RetainFill(options.CacheKey.Name);
        }

        _background.RunAppending(
            options.CacheKey.Name,
            (Cache: this, Options: options, Value: values, Policy: policy, Local: local, Fill: fill),
            static s => s.Cache.MemorySet(s.Options, s.Local.Entry!, s.Cache.DisconnectedLifetime(s.Policy), s.Policy, commit: s.Local.Commit),
            static (s, token) => s.Cache.DetachedWriteAsync(s, static (s, token) => s.Cache.FillDetachedAsync(s.Options, s.Value, s.Policy, s.Local, s.Fill, token), static s => s.Cache.PromoteDetached(s.Options, s.Policy, s.Local), publish: null, token),
            static s => s.Cache.DropSuperseded(s.Options.CacheKey.Name),
            static s => s.Cache.EndFill(s.Options.CacheKey.Name, s.Fill),
            BackgroundWrites.Appended.Fill);
    }

    private ICacheEntry<IDictionary<string, T?>> NewEntry<T>(InternalHashCacheEntryOptions options, IDictionary<string, T?> values)
    {
        try
        {
            return CreateEntry(values, options);
        }
        catch
        {
            _background.Release();
            throw;
        }
    }

    private ValueTask<bool> WriteDetachedAsync<T>(InternalHashCacheEntryOptions options, IDictionary<string, T?> values, CachePolicy policy, LocalEntry<T> local, CancellationToken token) => options.Partial
        ? WriteDetachedCoreAsync(options, values, policy, local, token)
        : ReplaceStoredAsync(options.CacheKey.Name, (Cache: this, Options: options, Values: values, Policy: policy, Local: local, Token: token), static s => s.Cache.WriteDetachedCoreAsync(s.Options, s.Values, s.Policy, s.Local, s.Token));

    private async ValueTask<bool> WriteDetachedCoreAsync<T>(InternalHashCacheEntryOptions options, IDictionary<string, T?> values, CachePolicy policy, LocalEntry<T> local, CancellationToken token)
    {
        try
        {
            local.Counted = await WriteHashAsync(options, values, policy, _peerLimits, token).ConfigureAwait(false);
            Returned(options.CacheKey.Name, local.Pending, local.Counted.Written ? local.Counted.Version : 0);
            return local.Counted.Written;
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
            if (!local.Counted.Written)
            {
                MarkNotLanded(options.CacheKey.Name, local.Entry, new LostWrite(local.Order, options.Partial ? values.Keys : null, options.Metadata is not null));
            }
        }
    }

    /// <summary>Tells every entry that holds the write's fields which version it took; a write with none left them standing on nothing.</summary>
    private void Returned(string name, OwnWrite? write, long version)
    {
        if (write is null)
        {
            return;
        }

        lock (MergeLock(name))
        {
            if (version > 0)
            {
                write.Version = version;
            }
            else
            {
                write.Failed = true;
            }
        }
    }

    /// <summary>Whether the held copy has the fields of a write that took no version over an update of a peer: the write may be the older of the two.</summary>
    private bool HoldsUpdated<T>(string name, LocalEntry<T> local) =>
        local is { Counted.Version: 0, Pending: { Updated: true } write }
        && _memoryCache.TryGetValue(name, out object? held) && held is not null
        && (!HashVersions.TryGet(held, out var version) || Array.IndexOf(version.Own, write) >= 0);

    private void PromoteDetached<T>(InternalHashCacheEntryOptions options, CachePolicy policy, LocalEntry<T> local) =>
        ApplyLocal(options.CacheKey.Name, (Cache: this, Options: options, Policy: policy, Local: local), static s => s.Cache.PromoteInTurn(s.Options, s.Policy, s.Local));

    private bool PromoteInTurn<T>(InternalHashCacheEntryOptions options, CachePolicy policy, LocalEntry<T> local)
    {
        var name = options.CacheKey.Name;
        if (HoldsUpdated(name, local))
        {
            return DropOverheard(name);
        }

        if (options.Partial && LandedApart(LostUnder(name, out _), local.Counted.Existed, local.Order))
        {
            DropApart(name, local.Entry, local.Order);
            return false;
        }

        return local.Entry is { } entry && Promoted(name, entry, entry, PromoteLocal(options, entry, ConnectedLifetime(policy), policy, local.Commit));
    }

    // The entry is still the held one, and a peer's update waits, for as long as the lock is held.
    private bool PromoteLocal<T>(InternalHashCacheEntryOptions options, ICacheEntry<IDictionary<string, T?>> entry, TimeSpan? maxExpiration, CachePolicy policy, LocalCommit? commit)
    {
        lock (MergeLock(options.CacheKey.Name))
        {
            if (!IsLocalEntry(options.CacheKey.Name, entry))
            {
                return false;
            }

            // The entry keeps what it stands on, now that the write it waited on has told its version.
            options.Version = 0;
            options.Own = null;
            if (HashVersions.TryGet(entry, out var stamp) && stamp.TryResolve(out var number, out var ahead))
            {
                options.Version = number;
                options.Own = ahead;
            }

            return MemorySet(options, entry, maxExpiration, policy, commit: commit);
        }
    }

    private LocalCommit? NewCommit() => _promotesInPlace ? new LocalCommit() : null;

    private sealed class LocalEntry<T>
    {
        public ICacheEntry<IDictionary<string, T?>>? Entry { get; set; }

        public VersionedWrite Counted { get; set; }

        public OwnWrite? Pending { get; set; }

        public LocalCommit? Commit { get; init; }

        /// <summary>As <see cref="BackgroundWrites.Keeper.Order"/>; zero, before every write of the key, for a fill.</summary>
        public long Order { get; set; }
    }
}
