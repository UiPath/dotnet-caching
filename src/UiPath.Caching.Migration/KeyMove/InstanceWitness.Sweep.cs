namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class InstanceWitness
{
    /// <summary>The forward done state before <c>lswept</c>, in which L is swept.</summary>
    internal static bool IsSweepState(StateRecord state) =>
        state is { Durable: true, State: KeyMoveStates.Done, Direction: MoverPasses.Forward } && state.Swept != state.Id;

    /// <summary>The forward copying state, in which a library cache's source keys are retired.</summary>
    internal static bool IsRetireState(StateRecord state) =>
        state is { Durable: true, State: KeyMoveStates.Copying, Direction: MoverPasses.Forward };

    /// <summary>Deletes the source copy of a key of a library cache in the forward copying state and copies nothing: the factory cache reads and writes the destination itself, so a source value is cache data it fills again on a miss, and publishing it could bring back one that expired or was replaced there. The delete is checked as a sweep is.</summary>
    internal Task<InstancePromotionOutcome> RetireAsync(string group, string logical, StateRecord adopted, InstancePromotionOptions options, CancellationToken cancellationToken) =>
        SweepAsync(group, logical, KeyMoveKind.String, adopted, options, cancellationToken, retire: true);

    /// <summary>Deletes the in-place copy of one key in the done state, before <c>lswept</c>: SNAP on the source under the done identity, VCHK against the destination's witness, then CMPDEL as a checked effect witnessed on the destination. The destination copy is the only one a done read uses, so the source copy is residue and goes whatever it holds.</summary>
    internal Task<InstancePromotionOutcome> SweepAsync(string group, string logical, StateRecord adopted, InstancePromotionOptions options, CancellationToken cancellationToken) =>
        SweepAsync(group, logical, KeyMoveKind.String, adopted, options, cancellationToken);

    /// <summary><see cref="SweepAsync(string, string, StateRecord, InstancePromotionOptions, CancellationToken)"/> of a key of <paramref name="kind"/>. A hash compares by its digest, which only the scripts compute, so a source without scripts sweeps no hash.</summary>
    internal async Task<InstancePromotionOutcome> SweepAsync(
        string group, string logical, KeyMoveKind kind, StateRecord adopted, InstancePromotionOptions options, CancellationToken cancellationToken, bool retire = false)
    {
        ArgumentException.ThrowIfNullOrEmpty(logical);
        ArgumentNullException.ThrowIfNull(options);
        if (!(retire ? IsRetireState(adopted) : IsSweepState(adopted)) || (kind == KeyMoveKind.Hash && !scripts(RecordSide.Src).UsesScripts))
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
        var snapshot = await scripts(RecordSide.Src).InstanceSnapshotAsync(source, unit.Id, InstanceReads.Snapshot, unit.HashFields).WaitAsync(cancellationToken).ConfigureAwait(false);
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
