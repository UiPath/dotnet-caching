namespace UiPath.Caching;

internal sealed partial class MultilayerCache
{
    /// <summary>Remembers a fill whose command was sent, unless the key was not written.</summary>
    private void FillStored<T>(CacheEntryOptions options, FillResult<T> filled, long fill)
    {
        if (filled.Outcome is not (FillOutcome.Existed or FillOutcome.Removed))
        {
            FillStored(options.CacheKey.Name, options.TopicKey, StringUndo<T>.Instance, filled.Outcome == FillOutcome.Added, fill);
        }
    }

    /// <summary>Removes a generated value that this node stored after a peer had removed the key. The peers hear of it, and none of them answers with an undo of its own.</summary>
    private async Task<string> UndoFillAsync<T>(RecentFills.Due due, CancellationToken token)
    {
        var options = _entryBuilder.BuildStoredEntryOptions<T>(CacheKey.Verbatim(due.Key), token);
        bool? removed;
        try
        {
            // A fill's turn: a write or removal of this node that waits behind it is newer, and only those end the undo.
            removed = await _background.FillAsync(
                due.Key,
                (Cache: this, Options: options, Due: due),
                static async (s, _) =>
                {
                    if (!s.Cache.TakeFill(s.Due))
                    {
                        return (bool?)null;
                    }

                    s.Cache._background.NoteChange(s.Due.Key);
                    s.Cache.RemoveLocal(s.Due.Key);
                    var ticket = s.Cache.TakeTicket();
                    var removed = await s.Cache.UndoInnerAsync<T>(s.Options).ConfigureAwait(false);

                    // Again once it has landed: it may have taken a write that was made meanwhile, whose copy goes too, and that a load begun meanwhile does not know of.
                    s.Cache._background.Heard(s.Due.Key);
                    s.Cache.RemoveLocal(s.Due.Key);
                    if (!removed)
                    {
                        s.Cache.NoteRemoval<T>(s.Options, ticket);
                    }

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

    private async ValueTask<bool> UndoInnerAsync<T>(CacheEntryOptions options)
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

    private sealed class StringUndo<T> : FillUndo
    {
        public static readonly StringUndo<T> Instance = new();

        public override Task<string> UndoAsync(MultilayerCacheBase cache, RecentFills.Due due, CancellationToken token) =>
            ((MultilayerCache)cache).UndoFillAsync<T>(due, token);
    }
}
