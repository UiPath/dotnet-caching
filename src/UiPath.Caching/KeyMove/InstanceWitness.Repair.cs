using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class InstanceWitness
{
    internal const string RepairIdentity = "wr:id";
    internal const string RepairKey = "wr:key";
    internal const string RepairSide = "wr:side";
    private const string RepairProof = "repair-";

    /// <summary>Prepares a same-state transition that fences operations from the old epoch; the state holds one repair at a time, so it must be durable.</summary>
    internal StateTarget CreateRepairTarget(StateRecord state, string logical, RecordSide side)
    {
        ArgumentException.ThrowIfNullOrEmpty(logical);
        if (!state.Durable)
        {
            throw new InvalidOperationException("A direct key repair requires a durable state.");
        }

        return CreateRepairRecord(state, logical, side);
    }

    /// <summary>Flushes the rolled key and proves a replacement witness after both control records have advanced.</summary>
    internal async Task<bool> FinishKeyRepairAsync(string group, StateRecord state, Func<Task<bool>> holdsLease, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var logical = state.Field(RepairKey);
        return logical.Length != 0 && RepairSideFor(state) is { } side &&
            await FlushAndClearKeyAsync(group, logical, side, state, holdsLease).ConfigureAwait(false);
    }

    private static RecordSide? RepairSideFor(StateRecord state)
    {
        if (state.Field(RepairIdentity) != state.Id || !ValidRepairEpoch(state))
        {
            return null;
        }

        return state.Field(RepairSide) switch
        {
            "src" => RecordSide.Src,
            "dst" => RecordSide.Dst,
            _ => null,
        };
    }

    private static string RepairToken(string prefix, RecordSide side) => prefix + RepairProof + SideCapabilities.Label(side);

    private static bool ValidRepairEpoch(StateRecord state)
    {
        if (IsJoinedGatedEntryRepair(state))
        {
            return InstanceGateApproval.PreviousState(state) is { } prior && prior.Ep == state.Ep - 2;
        }

        return state.Prev.Split(':') is [var previousState, var previousDirection, _, var previousEpoch, var previousId] &&
            previousState == state.State && previousDirection == state.Direction && previousId != state.Id &&
            long.TryParse(previousEpoch, out var epoch) && epoch == state.Ep - 1;
    }

    private async Task<bool> FlushAndClearKeyAsync(string group, string logical, RecordSide side, StateRecord state, Func<Task<bool>> holdsLease)
    {
        var records = placement.Names(side).WitnessRecords(side, group, logical);
        var local = records.Effect;
        var tokenPrefix = WitnessTokenPrefix(state.Id);
        var replacement = RepairToken(tokenPrefix, side);
        var flush = KeyRepairFlush(logical, side, records);
        return await holdsLease().ConfigureAwait(false) &&
            await scripts(side).ApplyWitnessRepairAsync(local.Control, flush.Receipt, state, tokenPrefix, flush.Remove, replacement, flush.Digest).ConfigureAwait(false) &&
            await scripts(side).CheckWitnessTokenAsync(local.Control, local.Tokens, state.Id, replacement).ConfigureAwait(false) == true &&
            await holdsLease().ConfigureAwait(false) &&
            // A promotion during lease validation may have rolled the flush back. Keep the old peer set if the token disappeared.
            await scripts(side).CheckWitnessTokenAsync(local.Control, local.Tokens, state.Id, replacement).ConfigureAwait(false) == true &&
            await ReplaceKeyRepairWitnessAsync(group, logical, side, state, tokenPrefix, replacement).ConfigureAwait(false);
    }

    private MoveScripts.WitnessRepairFlush KeyRepairFlush(string logical, RecordSide side, InstanceKeyRecords records)
    {
        var local = records.Effect;
        return new MoveScripts.WitnessRepairFlush(placement.Names(side).WitnessKeyReceipt(logical, peer: false), [local.Tokens, local.Data, local.Fence, local.Marker], records.TokenDigest);
    }

    private Task<bool> ReplaceKeyRepairWitnessAsync(string group, string logical, RecordSide side, StateRecord state, string tokenPrefix, RedisValue replacement)
    {
        var other = Other(side);
        var peerNames = placement.Names(other);
        var peer = peerNames.WitnessRecords(other, group, logical);
        return scripts(other).ReplaceRepairWitnessesAsync(peer.Effect.Control, peer.PeerWitnesses, peerNames.WitnessKeyReceipt(logical, peer: true), state, tokenPrefix, replacement, Index(group, logical, other, peer.PeerDigest));
    }

    /// <summary>Prepares the same transition for a checkpoint repair, which names a slot instead of a key.</summary>
    private StateTarget CreateRepairRecord(StateRecord state, string logical, RecordSide side)
    {
        // A state that still owes its entry checkpoint carries no repair record of its own, so a repair may join it.
        if (!state.Durable && (state.Field(RepairIdentity) == state.Id || !HasEntryObligation(state)))
        {
            throw new InvalidOperationException("A transition is still in flight, and a second repair would overwrite its repair record.");
        }

        var target = ControlUpkeep.SameState(state, null, time);
        return target with { Set = [(RepairIdentity, target.Id), (RepairKey, logical), (RepairSide, SideCapabilities.Label(side))] };
    }
}
