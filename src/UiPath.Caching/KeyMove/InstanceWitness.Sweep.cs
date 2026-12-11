using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class InstanceWitness
{
    /// <summary>The forward done state before <c>lswept</c>, in which L is swept.</summary>
    internal static bool IsSweepState(StateRecord state) =>
        state is { Durable: true, State: KeyMoveStates.Done, Direction: MoverPasses.Forward } && state.Swept != state.Id;

    /// <summary>
    /// Deletes the source copy L of one key in the done state, before <c>lswept</c>: SNAP on the source under the done identity, VCHK against the
    /// destination's witness, then CMPDEL as a checked effect, witnessed on the destination and checked on the source. The destination copy is the
    /// only one a done read uses, so L is residue and goes whatever it holds.
    /// </summary>
    internal Task<InstancePromotionOutcome> SweepAsync(string group, string logical, StateRecord adopted, InstancePromotionOptions options, CancellationToken cancellationToken) =>
        SweepAsync(group, logical, KeyMoveKind.String, adopted, options, cancellationToken);

    /// <summary>
    /// <see cref="SweepAsync(string, string, StateRecord, InstancePromotionOptions, CancellationToken)"/> of a key of <paramref name="kind"/>. A hash compares by its digest,
    /// which only the scripts compute, so a source without scripts sweeps no hash.
    /// </summary>
    internal async Task<InstancePromotionOutcome> SweepAsync(
        string group, string logical, KeyMoveKind kind, StateRecord adopted, InstancePromotionOptions options, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(logical);
        ArgumentNullException.ThrowIfNull(options);
        if (!IsSweepState(adopted) || (kind == KeyMoveKind.Hash && !scripts(RecordSide.Src).UsesScripts))
        {
            return InstancePromotionOutcome.Refused;
        }

        if (IsHeld(adopted))
        {
            return InstancePromotionOutcome.Held;
        }

        var unit = new PromotionUnit(group, logical, adopted.Id, false, options, options.Changes?.Current ?? 0, time.GetTimestamp(), kind == KeyMoveKind.Hash);
        try
        {
            return await SweepCoreAsync(unit, cancellationToken).ConfigureAwait(false);
        }
        catch (OwnershipLostException)
        {
            return InstancePromotionOutcome.Abandoned;
        }
        catch (Exception ex) when (Unreachable(ex))
        {
            return InstancePromotionOutcome.Unknown;
        }
    }

    private async Task<InstancePromotionOutcome> SweepCoreAsync(PromotionUnit unit, CancellationToken cancellationToken)
    {
        var source = Keys(unit.Group, unit.Logical, RecordSide.Src);
        var snapshot = await scripts(RecordSide.Src).InstanceSnapshotAsync(source, unit.Id, InstanceRead.Snapshot, unit.HashFields).WaitAsync(cancellationToken).ConfigureAwait(false);
        var (stop, _) = await CheckSnapshotAsync(unit, Keys(unit.Group, unit.Logical, RecordSide.Dst), snapshot, cancellationToken).ConfigureAwait(false);
        if (stop is { } stopped)
        {
            return stopped;
        }

        if (unit.Hash && MoveScripts.IsOverLimit(snapshot.GetValueOrDefault().Value))
        {
            return InstancePromotionOutcome.SourceChanged;
        }

        if (await HeldAsync(unit.Group, cancellationToken).ConfigureAwait(false))
        {
            return InstancePromotionOutcome.Held;
        }

        var snap = snapshot.GetValueOrDefault();
        var expected = new CheckedMoveExpectation(unit.Id, snap.Fence, snap.Value, snap.Marker, snap.Sample.Key.Tokens.Length, Hash: unit.Hash);
        var deleted = await CheckedStepAsync(
            unit.Group, unit.Logical, RecordSide.Src, expected, RedisValue.Null, MoveScripts.NoExpiry, PromotionToken(unit.Id), unit.Options.OptionalWait, cancellationToken, () => Abandons(unit))
            .ConfigureAwait(false);
        return AfterCheckedStep(deleted.Outcome, InstancePromotionOutcome.SourceRetired, InstancePromotionOutcome.SourceChanged);
    }
}
