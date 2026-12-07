using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class InstanceWitness
{
    /// <summary>One step of a writer program in a two-copy state: the effect under the control identity alone, WIT on the peer, then CHK on this side.</summary>
    /// <param name="step">Names the step within the write; the token is the identity's prefix and the step, so a retry of the step resumes it.</param>
    /// <param name="bump">Replaces the fence and, when marking, sets the marker to the token, in the effect's own atomic step.</param>
    /// <param name="wait">The replica wait after the effect, before WIT and CHK; null waits for nothing.</param>
    internal Task<CheckedMoveResult> WriteStepAsync(
        string group,
        string logical,
        RecordSide side,
        string id,
        RedisValue value,
        long lifetime,
        string step,
        CheckedBump? bump,
        Func<RecordSide, RedisKey, CancellationToken, Task>? wait,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(logical);
        ArgumentException.ThrowIfNullOrEmpty(step);
        return CheckedStepAsync(group, logical, side, CheckedMoveExpectation.Identity(id), value, lifetime, WriteToken(id, step), wait, cancellationToken, bump: bump);
    }

    /// <summary>Whether a side can take one more token and one more peer witness for the key, so a write is refused before its first step at the cap.</summary>
    internal Task<bool> HasWitnessRoomAsync(string group, string logical, RecordSide side)
    {
        var records = placement.Names(side).WitnessRecords(side, group, logical);
        return scripts(side).WitnessRoomAsync(records.Effect.Tokens, records.PeerWitnesses);
    }

    /// <summary>UNMK: clears the marker a write set, while it is still that write's token. -1 identity, 0 replaced or gone, 1 cleared.</summary>
    internal Task<long> UnmarkWriteAsync(string group, string logical, string id, string step, CancellationToken cancellationToken)
    {
        var effect = placement.Names(RecordSide.Dst).WitnessRecords(RecordSide.Dst, group, logical).Effect;
        return scripts(RecordSide.Dst).InstanceUnmarkAsync(effect.Control, effect.Marker, id, WriteToken(id, step)).WaitAsync(cancellationToken);
    }

    /// <summary>CHKC: whether a side's control record for the key still names the identity the write ran under.</summary>
    internal Task<bool> HoldsControlAsync(string group, string logical, RecordSide side, string id, CancellationToken cancellationToken)
    {
        var control = placement.Names(side).WitnessRecords(side, group, logical).Effect.Control;
        return scripts(side).HoldsControlAsync(control, id).WaitAsync(cancellationToken);
    }

    /// <summary>The keys of a side's copy of a key, for the one-copy steps of a writer.</summary>
    internal CheckedMoveKeys Effect(string group, string logical, RecordSide side) => placement.Names(side).WitnessRecords(side, group, logical).Effect;

    /// <summary>The scripts of a side, for the one-copy steps of a writer.</summary>
    internal MoveScripts ScriptsOf(RecordSide side) => scripts(side);

    private static string WriteToken(string id, string step) => WitnessTokenPrefix(id) + step;
}
