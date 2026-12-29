namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The mark of one side, on the barrier connection of that side. The end of a move never deletes it: a mark that the next move already read must stay, so it only gets an expiry.</summary>
internal sealed class MarkRecord(IDatabase database, RedisKey key)
{
    private const CommandFlags Master = CommandFlags.DemandMaster;

    // No redirect: a raise that another primary took says nothing about the one its caller read.
    private const CommandFlags Pinned = CommandFlags.DemandMaster | CommandFlags.NoRedirect;

    private static readonly TimeSpan LifeAfterMove = TimeSpan.FromHours(1);

    private byte[]? _prefix;

    /// <summary>The primary that owns the slot of the mark; null when none does.</summary>
    public async Task<IServer?> OwnerAsync(CancellationToken cancellationToken) =>
        await database.IdentifyEndpointAsync(key, Master).WaitAsync(cancellationToken).ConfigureAwait(false) is { } endpoint
            ? database.Multiplexer.GetServer(endpoint)
            : null;

    /// <summary>The raise of a read, on the server itself: sets the time of the mark, with a new id when the stored one no longer proves anything, removes the expiry, and writes the receipt when one is given. Null when the reply cannot be read.</summary>
    public async Task<MarkRaise?> RaiseAsync(IServer owner, string runId, MarkReceipt? receipt, CancellationToken cancellationToken) =>
        await SendRaiseAsync(owner, runId, receipt, RedisValue.EmptyString, cancellationToken).ConfigureAwait(false) is [var id, var raisedAt, var created] && IsId(id.ToString())
            ? new MarkRaise(id.ToString(), raisedAt, created == 1)
            : null;

    /// <summary>The raise of a ticker, only while the time of the mark is still <paramref name="seen"/>. The time the mark has then, <see cref="RedisValue.Null"/> without a mark, or null when the reply cannot be read.</summary>
    public async Task<RedisValue?> RaiseSeenAsync(IServer owner, string runId, RedisValue seen, CancellationToken cancellationToken)
    {
        if (await SendRaiseAsync(owner, runId, null, seen, cancellationToken).ConfigureAwait(false) is not [_, var raisedAt, _])
        {
            return null;
        }

        return raisedAt.IsNullOrEmpty ? RedisValue.Null : raisedAt;
    }

    /// <summary>The time of the last raise as stored; null when there is no mark.</summary>
    public Task<RedisValue> RaisedAtAsync(CancellationToken cancellationToken) =>
        database.HashGetAsync(key, MarkScripts.RaisedAtField, Pinned).WaitAsync(cancellationToken);

    /// <summary>Lets the mark go one hour from now, unless a generation is read before.</summary>
    public Task ExpireAsync(CancellationToken cancellationToken) => database.KeyExpireAsync(key, LifeAfterMove, Pinned).WaitAsync(cancellationToken);

    private static bool IsId(string id) => id.StartsWith('m') && MoveKeyNames.IsNonce(id.AsSpan(1));

    // A server call takes the key as it is, so the prefix of the connection is added here. Without a known prefix nothing is sent.
    private async Task<RedisValue[]?> SendRaiseAsync(IServer owner, string runId, MarkReceipt? receipt, RedisValue seen, CancellationToken cancellationToken)
    {
        if (await PrefixAsync(cancellationToken).ConfigureAwait(false) is not { } prefix)
        {
            return null;
        }

        object[] arguments = [MarkScripts.Raise, 1, key.Prepend(prefix), runId, "m" + MoveScripts.NewNonce(), receipt?.Field ?? string.Empty, receipt?.Token ?? string.Empty, seen];
        var raise = owner.ExecuteAsync(database.Database, "EVAL", arguments, Pinned);
        raise.Forget();
        return (RedisValue[]?)await raise.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask<byte[]?> PrefixAsync(CancellationToken cancellationToken) =>
        _prefix ??= ConnectorKeyPrefix.TryRead(database, out var read) ? read : await ConnectorKeyPrefix.EchoAsync(database).WaitAsync(cancellationToken).ConfigureAwait(false);
}
