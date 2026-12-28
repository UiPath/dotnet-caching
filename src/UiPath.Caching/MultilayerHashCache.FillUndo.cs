namespace UiPath.Caching;

internal sealed partial class MultilayerHashCache
{
    private void FillStored<T>(InternalHashCacheEntryOptions options, VersionedWrite counted, long fill)
    {
        if (!counted.Existed)
        {
            FillStored(options.CacheKey.Name, options.TopicKey, HashUndo<T>.Instance, counted.Written, fill);
        }
    }

    /// <summary>As <c>MultilayerCache.UndoFillAsync</c>, for a hash.</summary>
    private async Task<string> UndoFillAsync<T>(RecentFills.Due due, CancellationToken token)
    {
        var options = _entryBuilder.BuildStoredEntryOptions<T>(CacheKey.Verbatim(due.Key), token);
        bool? removed;
        try
        {
            removed = await _background.FillAsync(
                due.Key,
                (Cache: this, Options: options, Due: due),
                static async (s, keeper) =>
                {
                    if (!s.Cache.TakeFill(s.Due))
                    {
                        return (bool?)null;
                    }

                    // A removal takes no version.
                    keeper.Returned(s.Due.Key, 0);
                    s.Cache._background.NoteChange(s.Due.Key);
                    s.Cache.RemoveLocal(s.Due.Key);
                    var removed = await s.Cache.UndoInnerAsync<T>(s.Options).ConfigureAwait(false);

                    // Again once it has landed: it may have taken a write that was made meanwhile, whose copy goes too, and that a load begun meanwhile does not know of.
                    s.Cache._background.Heard(s.Due.Key);
                    s.Cache.RemoveLocal(s.Due.Key);
                    return removed;
                },
                static (_, removed, _) => removed,
                token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            return RecentFills.Refused;
        }

        if (removed is null)
        {
            return RecentFills.Superseded;
        }

        await _eventPublisher.CacheRemovedAsync(options, typeof(T), EventCause.Undo).ConfigureAwait(false);
        return removed.Value ? RecentFills.Undone : RecentFills.Unknown;
    }

    private async ValueTask<bool> UndoInnerAsync<T>(InternalHashCacheEntryOptions options)
    {
        try
        {
            return await RemoveInnerAsync(_innerCache.RemoveAsync<T>(options.CacheKey, options.Token), options.Token).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            LogInnerCacheRemoveError(ex, Logged(options, typeof(T)));
            return false;
        }
    }

    private sealed class HashUndo<T> : IFillUndo
    {
        public static readonly HashUndo<T> Instance = new();

        public Task<string> UndoAsync(MultilayerCacheBase cache, RecentFills.Due due, CancellationToken token) =>
            ((MultilayerHashCache)cache).UndoFillAsync<T>(due, token);
    }
}
