namespace UiPath.Caching;

internal sealed partial class MultilayerCache : IAsyncDisposable
{
    public async ValueTask DisposeAsync()
    {
        await DrainBackgroundAsync().ConfigureAwait(false);
        Dispose();
    }

    /// <summary>Local at once for the disconnected cap; the inner write, the promotion and the event follow detached. Null when the reserved place went back: the caller writes in the foreground.</summary>
    private bool? SetInBackground<T>(CacheEntryOptions options, T? value, CachePolicy policy, WriteReplay.Ticket ticket)
    {
        var entry = NewEntry(options, value);
        if (ticket.Stamp != 0)
        {
            return SetNotedInBackground(options, value, policy, ticket, entry);
        }

        return _background.Run(options.CacheKey.Name, (Cache: this, Options: options, Value: value, Policy: policy, Entry: entry, Commit: NewCommit()), static s => s.Cache.MemorySet(s.Options, s.Value, s.Cache.DisconnectedLifetime(s.Policy), s.Entry, s.Policy, commit: s.Commit), static (s, token) =>
            s.Cache.DetachedWriteAsync(s, static (s, token) => s.Cache.WriteDetachedAsync(s.Options, s.Value, s.Policy, token), static s => s.Cache.PromoteDetached(s.Options, s.Value, s.Policy, s.Entry, s.Commit), static s => s.Cache.Layered<T>().PublishSetAsync(s.Options), token));
    }

    // Its own state, which carries the ticket, so a write with no ticket keeps the state it had.
    private bool? SetNotedInBackground<T>(CacheEntryOptions options, T? value, CachePolicy policy, WriteReplay.Ticket ticket, ICacheEntry<T?> entry) =>
        _background.Run(options.CacheKey.Name, (Cache: this, Options: options, Value: value, Policy: policy, Entry: entry, Ticket: ticket, Commit: NewCommit()), static s => s.Cache.MemorySet(s.Options, s.Value, s.Cache.DisconnectedLifetime(s.Policy), s.Entry, s.Policy, commit: s.Commit), static (s, token) =>
            s.Cache.DetachedWriteAsync(s, static (s, token) => s.Cache.WriteNotedDetachedAsync(s.Options, s.Value, s.Policy, s.Ticket, token), static s => s.Cache.PromoteDetached(s.Options, s.Value, s.Policy, s.Entry, s.Commit), static s => s.Cache.Layered<T>().PublishSetAsync(s.Options), token));

    /// <summary>False when the reserved place went back: the caller writes in the foreground.</summary>
    private bool FillInBackground<T>(CacheEntryOptions options, T? value, CachePolicy policy, ICacheEntry<T?> entry, long fill)
    {
        var name = options.CacheKey.Name;
        var watched = fill != BackgroundWrites.Untracked;
        if (watched)
        {
            _background.RetainFill(name, fill);
        }

        var queued = _background.RunWithoutEvent(
            name,
            (Cache: this, Options: options, Value: value, Policy: policy, Entry: entry, Fill: fill, Commit: NewCommit()),
            static s => s.Cache.MemorySet(s.Options, s.Value, s.Cache.DisconnectedLifetime(s.Policy), s.Entry, s.Policy, commit: s.Commit),
            static (s, token) => s.Cache.DetachedWriteAsync(s, static (s, token) => s.Cache.FillDetachedAsync(s.Options, s.Value, s.Policy, s.Entry, s.Fill, token), static s => s.Cache.PromoteDetached(s.Options, s.Value, s.Policy, s.Entry, s.Commit), publish: null, token),
            static s => s.Cache.EndFill(s.Options.CacheKey.Name, s.Fill)) is not null;
        if (!queued && watched)
        {
            EndFill(name, fill);
        }

        return queued;
    }

    private ICacheEntry<T?> NewEntry<T>(CacheEntryOptions options, T? value)
    {
        try
        {
            return _cacheEntryFactory.Create<T?>(value, options.Expiration);
        }
        catch
        {
            _background.Release();
            throw;
        }
    }

    private async ValueTask<bool> WriteDetachedAsync<T>(CacheEntryOptions options, T? value, CachePolicy policy, CancellationToken token)
    {
        try
        {
            return await ReplaceStoredAsync(options.CacheKey.Name, (Cache: this, Options: options, Value: value, Policy: policy, Token: token), static s => s.Cache._innerCache.SetAsync<T?>(s.Options.CacheKey, s.Value, s.Options.Expiration, s.Policy, s.Token)).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogInnerCacheSetError(ex, Logged(options, typeof(T)));
            return false;
        }
    }

    // The caller was told the write went through, so a detached write that fails is noted, with the place the call took: a later write of the key replaces it only if its call came later.
    private async ValueTask<bool> WriteNotedDetachedAsync<T>(CacheEntryOptions options, T? value, CachePolicy policy, WriteReplay.Ticket ticket, CancellationToken token)
    {
        var written = await WriteDetachedAsync(options, value, policy, token).ConfigureAwait(false);
        if (!written)
        {
            NoteSet(options, value, policy, ticket);
        }

        return written;
    }

    private void PromoteDetached<T>(CacheEntryOptions options, T? value, CachePolicy policy, ICacheEntry<T?> entry, LocalCommit? commit)
    {
        ApplyLocal(options.CacheKey.Name, (Cache: this, Options: options, Value: value, Policy: policy, Entry: entry, Commit: commit), static s =>
            s.Cache.IsLocalEntry(s.Options.CacheKey.Name, s.Entry)
            && s.Cache.Promoted(s.Options.CacheKey.Name, s.Entry, s.Entry, s.Cache.MemorySet(s.Options, s.Value, s.Cache.ConnectedLifetime(s.Policy), s.Entry, s.Policy, commit: s.Commit)));
    }

    /// <summary>The token of <paramref name="entry"/> changed: its fail-safe value goes, and the entry too when a promotion stored it again under a new token meanwhile, or the stored value that took its place.</summary>
    private void DropStoredAgain(string name, ICacheEntry entry, bool renewed)
    {
        StaleOrNull?.Drop(name, entry);
        DropBuiltOver(name, entry);
    }

    /// <summary>Where the first store of a background write leaves its memory-cache entry for the promotion; null where the promotion stores again.</summary>
    private LocalCommit? NewCommit() => _promotesInPlace ? new LocalCommit() : null;

}
