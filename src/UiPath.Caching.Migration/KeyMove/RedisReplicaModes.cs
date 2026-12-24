namespace UiPath.Caching.Migration.KeyMove;

// Both modes live on the destination: replication belongs to a server, so one value serves every group of the application.
internal sealed class RedisReplicaModes(IDatabase dst, MoveKeyNames names, string app, MoveScripts scripts) : IReplicaModes
{
    private const string Confirmed = "confirmed";
    private const string Unconfirmed = "unconfirmed";
    private const CommandFlags Master = CommandFlags.DemandMaster;

    public async Task<ReplicaMode?> ReadAsync(RecordSide side, CancellationToken cancellationToken) =>
        ModeOf(await TextAsync(side, cancellationToken).ConfigureAwait(false));

    public async Task<bool> SwapAsync(RecordSide side, ReplicaMode mode, ReplicaMode? replaces, ReplicaModeClaim claim, CancellationToken cancellationToken)
    {
        if (await SwapTextAsync(replaces is { } held ? TextOf(held) : RedisValue.Null).ConfigureAwait(false))
        {
            return true;
        }

        if (replaces is not null)
        {
            return false;
        }

        // A text that is no mode reads as none, so a swap that expects none replaces it.
        var stored = await TextAsync(side, cancellationToken).ConfigureAwait(false);
        return !stored.IsNull && ModeOf(stored) is null && await SwapTextAsync(stored).ConfigureAwait(false);

        Task<bool> SwapTextAsync(RedisValue expected) =>
            scripts.SwapReplicaModeAsync(names.Claim(app), Key(side), names.State(claim.Group), claim, expected, TextOf(mode)).WaitAsync(cancellationToken);
    }

    public Task<bool> ClearAsync(CancellationToken cancellationToken) =>
        scripts.ClearReplicaModesAsync(names.Claim(app), Key(RecordSide.Src), Key(RecordSide.Dst)).WaitAsync(cancellationToken);

    private static ReplicaMode? ModeOf(RedisValue text) => text.ToString() switch
    {
        Confirmed => ReplicaMode.Confirmed,
        Unconfirmed => ReplicaMode.Unconfirmed,
        _ => null,
    };

    private static string TextOf(ReplicaMode mode) => mode == ReplicaMode.Confirmed ? Confirmed : Unconfirmed;

    private Task<RedisValue> TextAsync(RecordSide side, CancellationToken cancellationToken) =>
        dst.StringGetAsync(Key(side), Master).WaitAsync(cancellationToken);

    private RedisKey Key(RecordSide side) => names.ReplicaMode(app, SideCapabilities.Label(side));
}
