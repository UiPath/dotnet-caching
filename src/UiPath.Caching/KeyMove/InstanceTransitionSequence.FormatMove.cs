using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class InstanceTransitionSequence
{
    private const string FormatClaimFieldPrefix = "rt:";

    // The source's control records are the group's in-place format move's, which it leaves behind when done; the lease is checked right before the delete, and the generation is proven in it.
    private async Task ClearFinishedFormatMoveAsync(string group, Episode episode, CancellationToken cancellationToken)
    {
        try
        {
            if (await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) is not { } pair ||
                await ReadFinishedFormatMoveAsync(group, cancellationToken).ConfigureAwait(false) is not { } finished ||
                await CheckLeaseAsync(episode, cancellationToken).ConfigureAwait(false) is not null)
            {
                return;
            }

            var proof = pair.Src.ControlProof();
            _ = await src.RunManyAsync([.. Keys(RecordSide.Src, group).Select(key => MoveScripts.ClearFinishedControlOp(key, finished.Id, proof))], wayBack: false).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException or FormatException)
        {
            // The records stay, and the admission that follows refuses on them.
        }
    }

    private async Task<StateRecord?> ReadFinishedFormatMoveAsync(string group, CancellationToken cancellationToken)
    {
        // The in-place move keeps its state under no connection prefix, and its claim and control records under it.
        var stateKey = new MoveKeyNames(string.Empty, placement.Names(RecordSide.Src).LibraryPrefix, cluster: false).State(group);
        var state = StateRecord.Parse(await views.SourceRaw.HashGetAllAsync(stateKey, Master).WaitAsync(cancellationToken).ConfigureAwait(false));
        if (state is not { Durable: true, State: KeyMoveStates.Done } || state.Swept != state.Id)
        {
            return null;
        }

        var field = (string?)await conns.Barrier(RecordSide.Src).HashGetAsync(placement.Claim(RecordSide.Src).Key, FormatClaimFieldPrefix + group, Master).WaitAsync(cancellationToken).ConfigureAwait(false);
        if (ClaimGrammar.Parse(field) is not { } claim)
        {
            return state.Claim.Length == 0 ? state : null;
        }

        return !claim.IsMalformed && claim.Status == ClaimGrammar.Closed && claim.Token == state.Claim ? state : null;
    }
}
