namespace UiPath.Caching.Migration.KeyMove;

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
        EffectRoom room,
        CancellationToken cancellationToken,
        InstanceHashEffect? hash = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(logical);
        ArgumentException.ThrowIfNullOrEmpty(step);
        return CheckedStepAsync(group, logical, side, CheckedMoveExpectation.Identity(id), value, lifetime, WriteToken(id, step), wait, cancellationToken, bump: bump, proves: true, room: room, hash: hash);
    }

    /// <summary>Whether a side can take one more token and one more peer witness for the key. A side without scripts also gives its proven tokens, taken out of the proven set once they are due for compaction.</summary>
    internal Task<WitnessRoom> WitnessRoomAsync(string group, string logical, RecordSide side, string id)
    {
        var records = placement.Names(side).WitnessRecords(side, group, logical);
        return scripts(side).WitnessRoomAsync(records.Effect.Control, records.Effect.Tokens, records.PeerWitnesses, records.Proven, id);
    }

    /// <summary>Whether the client has a connection to the primary of a side's records of the key, as far as it knows; no command is sent.</summary>
    internal bool Connected(string group, string logical, RecordSide side) => scripts(side).Connected(placement.Names(side).ControlFor(group, logical));

    /// <summary>Adds the tokens of a write that did not end applied back to the proven set of a side, so a later write retires them.</summary>
    internal Task<bool> ReturnProvenAsync(string group, string logical, RecordSide side, string id, RedisValue[] tokens)
    {
        var records = placement.Names(side).WitnessRecords(side, group, logical);
        return scripts(side).ReturnProvenAsync(records.Effect.Control, records.Proven, id, tokens);
    }

    /// <summary>The peer of a side drops its witnesses of that side's retired tokens, before the side drops the tokens.</summary>
    internal Task<bool> RetirePeerWitnessesAsync(string group, string logical, RecordSide side, string id, RedisValue[] tokens, CancellationToken cancellationToken)
    {
        var other = Other(side);
        var peer = placement.Names(other).WitnessRecords(other, group, logical);
        return scripts(other).RetireTokensAsync(peer.Effect.Control, peer.PeerWitnesses, peer.PeerDigest, default, default, id, tokens).WaitAsync(cancellationToken);
    }

    /// <summary>A side drops its retired tokens from its token set, except the one that is its marker, which stays proven.</summary>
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

    /// <summary>FILLC: the one conditional command that stores a generated value in a two-copy state, on the side its evidence names.</summary>
    internal Task<long> FillCopiesAsync(string group, string logical, FillEvidence evidence, RedisValue value, InstanceHashEffect? hash, long lifetime, CheckedBump bump) =>
        scripts(evidence.Side).FillCopiesAsync(placement.Names(evidence.Side).WitnessRecords(evidence.Side, group, logical), evidence, value, hash, lifetime, bump);

    /// <summary>The keys of a side's copy of a key, for the one-copy steps of a writer.</summary>
    internal CheckedMoveKeys Effect(string group, string logical, RecordSide side) => placement.Names(side).WitnessRecords(side, group, logical).Effect;

    /// <summary>The keys, by position, that one command to a side may name; null when it may name them all.</summary>
    internal int[][]? SlotGroups(RecordSide side, string[] logical) => placement.Names(side).SlotGroups(logical);

    /// <summary>Whether the control record of the key's slot on <paramref name="side"/> holds <paramref name="id"/>.</summary>
    internal async Task<bool> ControlHoldsAsync(RecordSide side, string group, string logical, string id) =>
        await ScriptsOf(side).ControlIdAsync(Effect(group, logical, side).Control).ConfigureAwait(false) == id;

    /// <summary>Whether the control record of the key's slot on <paramref name="side"/> holds <paramref name="id"/> with no exit fence: written, or the code that refuses a write.</summary>
    internal Task<long> ControlStandingAsync(RecordSide side, string group, string logical, string id) =>
        ScriptsOf(side).ControlStandingAsync(Effect(group, logical, side).Control, id);

    /// <summary>The scripts of a side, for the one-copy steps of a writer.</summary>
    internal MoveScripts ScriptsOf(RecordSide side) => scripts(side);

    private static string WriteToken(string id, string step) => WitnessTokenPrefix(id) + step;
}
