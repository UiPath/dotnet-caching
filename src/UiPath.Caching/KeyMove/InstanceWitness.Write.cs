using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class InstanceWitness
{
    /// <summary>The checkpoint records of a side that has one control slot, under the destination's slot as every write names them; null when a side needs a slot index.</summary>
    internal CheckpointKeys? ExitCheckpointRecords(string group, RecordSide side)
    {
        var dst = placement.Names(RecordSide.Dst);
        return dst.NeedsContractSlotIndex || placement.Names(RecordSide.Src).NeedsContractSlotIndex
            ? null
            : CheckpointRecords(group, dst.FixedContractSlot, side);
    }

    /// <summary>One step of a writer program in a two-copy state: the effect under the control identity alone, WIT on the peer, then CHK on this side.</summary>
    /// <param name="step">Names the step, operation id included; the token is the identity's prefix and the step. Only a call that repeats the whole step resumes it: the writer gives each call a fresh operation id, so its retry adds new tokens.</param>
    /// <param name="bump">Replaces the fence and, when marking, sets the marker to the token, in the effect's own atomic step.</param>
    /// <param name="wait">The replica wait after the effect, before WIT and CHK; null waits for nothing. An effect it does not confirm ends the step unknown.</param>
    /// <param name="hash">The hash effect a value that is not null stands for; null for a string.</param>
    internal Task<CheckedMoveResult> WriteStepAsync(
        string group,
        string logical,
        RecordSide side,
        string id,
        RedisValue value,
        long lifetime,
        string step,
        CheckedBump? bump,
        IReplicaWait? wait,
        CancellationToken cancellationToken,
        InstanceHashEffect? hash = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(logical);
        ArgumentException.ThrowIfNullOrEmpty(step);
        return CheckedStepAsync(group, logical, side, CheckedMoveExpectation.Identity(id), value, lifetime, WriteToken(id, step), wait, cancellationToken, bump: bump, proves: true, hash: hash);
    }

    /// <summary>Whether a side can take one more token and one more peer witness for the key, and its proven tokens, taken out of the proven set once they are due for compaction.</summary>
    /// <remarks>Read before the write's first step, so every proven token returned was applied on the side before the write's own effect there.</remarks>
    internal Task<WitnessRoom> WitnessRoomAsync(string group, string logical, RecordSide side, string id)
    {
        var records = placement.Names(side).WitnessRecords(side, group, logical);
        return scripts(side).WitnessRoomAsync(records.Effect.Control, records.Effect.Tokens, records.PeerWitnesses, records.Proven, id);
    }

    /// <summary>Adds the tokens of a write that did not end applied back to the proven set of a side, so a later write retires them.</summary>
    internal Task<bool> ReturnProvenAsync(string group, string logical, RecordSide side, string id, RedisValue[] tokens)
    {
        var records = placement.Names(side).WitnessRecords(side, group, logical);
        return scripts(side).ReturnProvenAsync(records.Effect.Control, records.Proven, id, tokens);
    }

    /// <summary>CMP1: the peer of a side drops its witnesses of that side's retired tokens, before the side drops the tokens.</summary>
    internal Task<bool> RetirePeerWitnessesAsync(string group, string logical, RecordSide side, string id, RedisValue[] tokens, CancellationToken cancellationToken)
    {
        var other = Other(side);
        var peer = placement.Names(other).WitnessRecords(other, group, logical);
        return scripts(other).RetireTokensAsync(peer.Effect.Control, peer.PeerWitnesses, peer.PeerDigest, default, default, id, tokens).WaitAsync(cancellationToken);
    }

    /// <summary>CMP2: a side drops its retired tokens from its token set, except the one that is its marker, which stays proven.</summary>
    internal Task<bool> RetireTokensAsync(string group, string logical, RecordSide side, string id, RedisValue[] tokens, CancellationToken cancellationToken)
    {
        var records = placement.Names(side).WitnessRecords(side, group, logical);
        return scripts(side).RetireTokensAsync(records.Effect.Control, records.Effect.Tokens, records.TokenDigest, records.Proven, records.Effect.Marker, id, tokens).WaitAsync(cancellationToken);
    }

    /// <summary>UNMK: clears the marker a write set on a side, while it is still that write's token. -1 identity, 0 replaced or gone, 1 cleared.</summary>
    internal Task<long> UnmarkWriteAsync(string group, string logical, RecordSide side, string id, string step, CancellationToken cancellationToken)
    {
        var effect = placement.Names(side).WitnessRecords(side, group, logical).Effect;
        return scripts(side).InstanceUnmarkAsync(effect.Control, effect.Marker, id, WriteToken(id, step)).WaitAsync(cancellationToken);
    }

    /// <summary>CHKC: whether a side's control record for the key still names the identity the write ran under.</summary>
    internal Task<bool> HoldsControlAsync(string group, string logical, RecordSide side, string id, CancellationToken cancellationToken)
    {
        var control = placement.Names(side).WitnessRecords(side, group, logical).Effect.Control;
        return scripts(side).HoldsControlAsync(control, id).WaitAsync(cancellationToken);
    }

    /// <summary>The keys of a side's copy of a key, for the one-copy steps of a writer.</summary>
    internal CheckedMoveKeys Effect(string group, string logical, RecordSide side) => placement.Names(side).WitnessRecords(side, group, logical).Effect;

    /// <summary>Whether the control record of the key's slot on the source holds <paramref name="id"/>.</summary>
    internal async Task<bool> SourceControlHoldsAsync(string group, string logical, string id) =>
        await ScriptsOf(RecordSide.Src).ControlIdAsync(Effect(group, logical, RecordSide.Src).Control).ConfigureAwait(false) == id;

    /// <summary>The scripts of a side, for the one-copy steps of a writer.</summary>
    internal MoveScripts ScriptsOf(RecordSide side) => scripts(side);

    private static string WriteToken(string id, string step) => WitnessTokenPrefix(id) + step;
}
