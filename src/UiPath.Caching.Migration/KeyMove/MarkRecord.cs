namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The mark of one side, on the barrier connection of that side. The end of a move never deletes it: a mark that the next move already read must stay, so it only gets an expiry.</summary>
internal sealed class MarkRecord(IDatabase database, RedisKey key)
{
    private const CommandFlags Master = CommandFlags.DemandMaster;

    // No redirect: a raise that another primary took says nothing about the one its caller read.
    private const CommandFlags Pinned = CommandFlags.DemandMaster | CommandFlags.NoRedirect;

    private static readonly TimeSpan LifeAfterMove = TimeSpan.FromHours(1);

    private byte[]? _prefix;
    private IServer? _lastOwner;

    /// <summary>The owner the last raise was proven on; null when none is known.</summary>
    public IServer? LastOwner
    {
        get => Volatile.Read(ref _lastOwner);
        set => Volatile.Write(ref _lastOwner, value);
    }

    /// <summary>The primary that owns the slot of the mark; null when none does.</summary>
    public async Task<IServer?> OwnerAsync(CancellationToken cancellationToken) =>
        await database.IdentifyEndpointAsync(key, Master).WaitAsync(cancellationToken).ConfigureAwait(false) is { } endpoint
            ? database.Multiplexer.GetServer(endpoint)
            : null;

    /// <summary>Whether the prefix of the connection is known. From then on a raise is sent before its call returns, so what is sent after the call runs after the raise.</summary>
    public async Task<bool> CanRaiseAsync(CancellationToken cancellationToken) => await PrefixAsync(cancellationToken).ConfigureAwait(false) is not null;

    /// <summary>The raise of a read, on the server itself: sets the time of the mark, with a new id when the stored one no longer proves anything, removes the expiry, and writes the receipt when one is given. Null when the reply cannot be read.</summary>
    public async Task<MarkRaise?> RaiseAsync(IServer owner, string runId, MarkReceipt? receipt, CancellationToken cancellationToken) =>
        RaiseOf(await SendRaiseAsync(owner, runId, receipt, RedisValue.EmptyString, RedisValue.EmptyString, cancellationToken).ConfigureAwait(false));

    /// <summary>The raise that closes a proof, only while the mark still has the <paramref name="id"/> the write saw. Otherwise nothing is written and the raise names the id there is, so a late proof cannot replace the mark that a new primary made. Null without a mark.</summary>
    public async Task<MarkRaise?> RaiseHeldAsync(IServer owner, string runId, string id, CancellationToken cancellationToken) =>
        RaiseOf(await SendRaiseAsync(owner, runId, null, RedisValue.EmptyString, id, cancellationToken).ConfigureAwait(false));

    /// <summary>The raise of a ticker, only while the time of the mark is still <paramref name="seen"/>. The time the mark has then, <see cref="RedisValue.Null"/> without a mark, or null when the reply cannot be read.</summary>
    public async Task<RedisValue?> RaiseSeenAsync(IServer owner, string runId, RedisValue seen, CancellationToken cancellationToken)
    {
        if (await SendRaiseAsync(owner, runId, null, seen, RedisValue.EmptyString, cancellationToken).ConfigureAwait(false) is not [_, var raisedAt, _])
        {
            return null;
        }

        return raisedAt.IsNullOrEmpty ? RedisValue.Null : raisedAt;
    }

    /// <summary>The id of the mark on the server behind a connection, whoever owns it; null when that server has none.</summary>
    public async Task<string?> IdOnAsync(IServer server, CancellationToken cancellationToken) => (string?)await LookAsync(server, MarkScripts.IdField, cancellationToken).ConfigureAwait(false);

    /// <summary>Whether the server behind a connection has the token of a receipt; a raise writes it, and only that one.</summary>
    public async Task<bool> HasOnAsync(IServer server, MarkReceipt receipt, CancellationToken cancellationToken) =>
        (string?)await LookAsync(server, receipt.Field, cancellationToken).ConfigureAwait(false) == receipt.Token;

    /// <summary>The time of the last raise as stored; null when there is no mark.</summary>
    public Task<RedisValue> RaisedAtAsync(CancellationToken cancellationToken) =>
        database.HashGetAsync(key, MarkScripts.RaisedAtField, Pinned).WaitAsync(cancellationToken);

    /// <summary>Lets the mark go one hour from now, unless a generation is read before.</summary>
    public Task ExpireAsync(CancellationToken cancellationToken) => database.KeyExpireAsync(key, LifeAfterMove, Pinned).WaitAsync(cancellationToken);

    private static MarkRaise? RaiseOf(RedisValue[]? reply) => reply is [var id, var raisedAt, var created] && IsId(id.ToString())
        ? new MarkRaise(id.ToString(), raisedAt, created == 1)
        : null;

    private static bool IsId(string id) => id.StartsWith('m') && MoveKeyNames.IsNonce(id.AsSpan(1));

    private async Task<RedisResult?> LookAsync(IServer server, string field, CancellationToken cancellationToken)
    {
        if (await PrefixAsync(cancellationToken).ConfigureAwait(false) is not { } prefix)
        {
            return null;
        }

        object[] arguments = [key.Prepend(prefix), field];
        var look = server.ExecuteAsync(database.Database, "HGET", arguments, Pinned);
        look.Forget();
        return await look.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    // A server call takes the key as it is, so the prefix of the connection is added here. Without a known prefix nothing is sent.
    private async Task<RedisValue[]?> SendRaiseAsync(IServer owner, string runId, MarkReceipt? receipt, RedisValue seen, RedisValue held, CancellationToken cancellationToken)
    {
        if (await PrefixAsync(cancellationToken).ConfigureAwait(false) is not { } prefix)
        {
            return null;
        }

        object[] arguments = [MarkScripts.Raise, 1, key.Prepend(prefix), runId, "m" + MoveScripts.NewNonce(), receipt?.Field ?? string.Empty, receipt?.Token ?? string.Empty, seen, held];
        var raise = owner.ExecuteAsync(database.Database, "EVAL", arguments, Pinned);
        raise.Forget();
        return (RedisValue[]?)await raise.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask<byte[]?> PrefixAsync(CancellationToken cancellationToken) =>
        _prefix ??= ConnectorKeyPrefix.TryRead(database, out var read) ? read : await ConnectorKeyPrefix.EchoAsync(database).WaitAsync(cancellationToken).ConfigureAwait(false);
}
