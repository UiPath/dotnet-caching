namespace UiPath.Caching;

public abstract partial class MultilayerCacheBase
{
    private const string FillUndoneMetric = "uipath.caching.fill.undone";

    private CancellationTokenSource? _undoing;

    /// <summary>The fills a peer's removal takes back; null for a cache that hears no peers, or whose shared tier refuses a store that ran across a removal.</summary>
    internal RecentFills? StoredFills => _background.Stored;

    /// <summary>Test seam: from now on the cache keeps what it stored, as if it heard no peers.</summary>
    internal void TakeNothingBack() => _background.Stored = null;

    /// <summary>What the one event of a many-key write tells: a write, unless it also sent removals.</summary>
    private protected static EventCause CauseOf(StrongBox<bool>? removals) => removals?.Value == true ? EventCause.None : EventCause.Write;

    /// <summary>Told inside the key's turn, once the store of a generated value has returned; <paramref name="won"/> is false when the outcome is not known. The look back comes after the record: an event heard while the store ran found none.</summary>
    private protected void FillStored(string name, TopicKey topic, FillUndo undo, bool won, long fill)
    {
        if (_background.Stored is not { } stored)
        {
            return;
        }

        stored.Add(name, won, topic, undo);
        stored.Hear(name, _background.ChangesSince(name, fill));
    }

    /// <summary>Asked as a write that replaces the whole value of the key, or its removal, is sent; handed to <see cref="FillReplaced"/> once it has returned.</summary>
    private protected long StoredFill(string name) => _background.Stored?.Mark(name) ?? 0;

    /// <summary>Told the outcome of the write or removal: one that has <paramref name="landed"/> leaves nothing of an earlier fill to take back.</summary>
    private protected void FillReplaced(string name, long stored, bool landed)
    {
        if (landed)
        {
            _background.Stored?.Drop(name, stored);
        }
    }

    /// <summary>Sends a write that replaces the whole value of the key, or its removal, and tells whether it landed.</summary>
    private protected ValueTask<bool> ReplaceStoredAsync<TState>(string name, TState state, Func<TState, ValueTask<bool>> send)
    {
        var stored = StoredFill(name);
        var sent = send(state);
        return stored == 0 ? sent : ReplacedAsync(name, stored, sent);
    }

    /// <inheritdoc cref="ReplaceStoredAsync{TState}(string, TState, Func{TState, ValueTask{bool}})"/>
    private protected async ValueTask<bool> ReplaceStoredAsync<TItem, TState>(TItem[] items, Func<TItem, string> name, TState state, Func<TState, ValueTask<bool>> send)
    {
        var stored = _background.Stored is { Any: true } ? Array.ConvertAll(items, item => StoredFill(name(item))) : [];
        var landed = await send(state).ConfigureAwait(false);
        for (var i = 0; i < stored.Length; i++)
        {
            FillReplaced(name(items[i]), stored[i], landed);
        }

        return landed;
    }

    /// <summary>Whether a removal that a peer sent makes this node remove the key too: asked in the key's turn.</summary>
    private protected bool TakeFill(RecentFills.Due due) => _background.Stored!.Take(due);

    /// <summary>Set by the chunks of a many-key write that send removals, so its one event for the topic is a removal; null for a cache that sends no such event.</summary>
    private protected StrongBox<bool>? RemovalsOfBatch() => BatchTopicInvalidationThreshold is null ? null : new StrongBox<bool>();

    private async ValueTask<bool> ReplacedAsync(string name, long stored, ValueTask<bool> sent)
    {
        var landed = await sent.ConfigureAwait(false);
        FillReplaced(name, stored, landed);
        return landed;
    }

    private void RecordFills()
    {
        var undoing = new CancellationTokenSource();
        _undoing = undoing;
        var stop = undoing.Token;
        _background.Stored = new RecentFills(
            _clock,
            work => _ = Task.Run(() => work(stop), CancellationToken.None),
            (due, token) => ((FillUndo)due.Kind!).UndoAsync(this, due, token),
            FillUndone);
    }

    private void FillUndone(string result)
    {
        try
        {
            Telemetry.TrackMetric(FillUndoneMetric, 1, [new(FailSafeTagCache, Name), new("result", result)]);
        }
        catch (Exception ex)
        {
            Telemetry.TryTrackException(ex);
        }
    }

    /// <summary>How the store of one value type is taken back; one instance for each type, so a record allocates none.</summary>
    private protected abstract class FillUndo
    {
        public abstract Task<string> UndoAsync(MultilayerCacheBase cache, RecentFills.Due due, CancellationToken token);
    }
}
