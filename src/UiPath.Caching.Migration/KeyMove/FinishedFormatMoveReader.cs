namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Reads the group's in-place format move that the source holds once it is done, swept and its claim closed.</summary>
internal sealed class FinishedFormatMoveReader(MoveViews views, SideConnections conns, MovePlacement placement) : IFinishedFormatMoves
{
    private const string FormatClaimFieldPrefix = "rt:";
    private const CommandFlags Master = CommandFlags.DemandMaster;

    /// <summary>The finished format move's state; null when the source holds none.</summary>
    public async Task<StateRecord?> ReadAsync(string group, CancellationToken cancellationToken)
    {
        var state = await ReadStateAsync(group, cancellationToken).ConfigureAwait(false);
        return state is { Durable: true, State: KeyMoveStates.Done } && state.Swept == state.Id && await ClosedAsync(group, state, cancellationToken).ConfigureAwait(false) ? state : null;
    }

    /// <summary>The names of the records an instance enrollment of the group leaves behind, which an enable made before the key move left standing.</summary>
    public IReadOnlyList<string> EnrollmentRecordNames(string group) => placement.EnrollmentRecordNames(group);

    public async Task<bool> EnrollmentOwnedAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        var dstKey = placement.Names(RecordSide.Dst).InstanceEnrollment(group, RecordSide.Dst);
        var srcKey = placement.Names(RecordSide.Src).InstanceEnrollment(group, RecordSide.Src);
        var dst = conns.Barrier(RecordSide.Dst).HashGetAsync(dstKey, MoveScripts.EnrollmentField, Master);
        var src = conns.Barrier(RecordSide.Src).HashGetAsync(srcKey, MoveScripts.EnrollmentField, Master);
        var fresh = $"fresh:{state.Id}:{state.CacheSet}";
        var used = $"used:{state.Id}:{state.CacheSet}";
        return IsBootstrap(await dst.WaitAsync(cancellationToken).ConfigureAwait(false), fresh, used) && IsBootstrap(await src.WaitAsync(cancellationToken).ConfigureAwait(false), fresh, used);
    }

    public async Task<FormatMoveCheck> CheckAsync(string group, string id, CancellationToken cancellationToken)
    {
        var state = await ReadStateAsync(group, cancellationToken).ConfigureAwait(false);
        if (state is not { State: KeyMoveStates.Done } || state.Id != id)
        {
            return FormatMoveCheck.Other;
        }

        return state.Durable && state.Swept == state.Id && await ClosedAsync(group, state, cancellationToken).ConfigureAwait(false) ? FormatMoveCheck.Finished : FormatMoveCheck.Unfinished;
    }

    private static bool IsBootstrap(RedisValue value, string fresh, string used) => value == fresh || value == used;

    // The in-place move keeps its state under no connection prefix, and its claim and control records under it.
    private async Task<StateRecord?> ReadStateAsync(string group, CancellationToken cancellationToken)
    {
        var stateKey = new MoveKeyNames(string.Empty, placement.Names(RecordSide.Src).LibraryPrefix, cluster: false).State(group);
        return StateRecord.Parse(await views.SourceRaw.HashGetAllAsync(stateKey, Master).WaitAsync(cancellationToken).ConfigureAwait(false));
    }

    private async Task<bool> ClosedAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        var field = (string?)await conns.Barrier(RecordSide.Src).HashGetAsync(placement.Claim(RecordSide.Src).Key, FormatClaimFieldPrefix + group, Master).WaitAsync(cancellationToken).ConfigureAwait(false);
        if (ClaimGrammar.Parse(field) is not { } claim)
        {
            return state.Claim.Length == 0;
        }

        return !claim.IsMalformed && claim.Status == ClaimGrammar.Closed && claim.Token == state.Claim;
    }
}
