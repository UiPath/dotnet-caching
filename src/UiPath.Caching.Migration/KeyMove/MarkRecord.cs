namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The mark of one side, on the barrier connection of that side.</summary>
internal sealed class MarkRecord(IDatabase database, RedisKey key)
{
    private const CommandFlags Master = CommandFlags.DemandMaster;

    // No redirect: a raise that another primary took says nothing about the one its caller read.
    private const CommandFlags Pinned = CommandFlags.DemandMaster | CommandFlags.NoRedirect;

    /// <summary>The primary that owns the slot of the mark; null when none does.</summary>
    public async Task<IServer?> OwnerAsync(CancellationToken cancellationToken) =>
        await database.IdentifyEndpointAsync(key, Master).WaitAsync(cancellationToken).ConfigureAwait(false) is { } endpoint
            ? database.Multiplexer.GetServer(endpoint)
            : null;

    /// <summary>Sets the time of the mark, with a new id when the stored one no longer proves anything, and writes the receipt when one is given; null when the reply cannot be read.</summary>
    public async Task<MarkRaise?> RaiseAsync(string runId, string? receiptField, string? receiptToken, CancellationToken cancellationToken)
    {
        RedisValue[] arguments = [runId, "m" + MoveScripts.NewNonce(), receiptField ?? string.Empty, receiptToken ?? string.Empty];
        var raise = database.ScriptEvaluateAsync(MarkScripts.Raise, [key], arguments, Pinned);
        raise.Forget();
        var reply = (RedisValue[]?)await raise.WaitAsync(cancellationToken).ConfigureAwait(false);
        return reply is [var id, var raisedAt, var created] && IsId(id.ToString()) ? new MarkRaise(id.ToString(), raisedAt, created == 1) : null;
    }

    /// <summary>The time of the last raise as stored; null when there is no mark.</summary>
    public Task<RedisValue> RaisedAtAsync(CancellationToken cancellationToken) =>
        database.HashGetAsync(key, MarkScripts.RaisedAtField, Pinned).WaitAsync(cancellationToken);

    public Task RemoveAsync(CancellationToken cancellationToken) => database.KeyDeleteAsync(key, Pinned).WaitAsync(cancellationToken);

    private static bool IsId(string id) => id.StartsWith('m') && MoveKeyNames.IsNonce(id.AsSpan(1));
}
