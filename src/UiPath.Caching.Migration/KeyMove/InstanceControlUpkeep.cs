using System.Diagnostics;

namespace UiPath.Caching.Migration.KeyMove;

internal sealed class InstanceControlUpkeep(IRecordReader records, InstanceTransitionSequence sequence, StateStore store, InstanceClaimRecovery claims, KeyMoveStateOptions options, TimeProvider time, Action<string, string>? report = null, IFinishedFormatMoves? finishedFormat = null, Action<string, string, string>? alert = null, Func<string, CancellationToken, Task<StateRecord?>>? reread = null) : IControlUpkeep
{
    public async Task<(UpkeepVerdict Verdict, bool SrcMissing)> CheckAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        if (!ControlUpkeep.Applies(state))
        {
            return (UpkeepVerdict.NotApplicable, false);
        }

        var verdict = UpkeepVerdict.Healthy;
        var all = await records.ReadAllAsync(group, cancellationToken).ConfigureAwait(false);
        var srcMissing = !all.Any(r => r.Side == RecordSide.Src && r.Fields.Count > 0);

        foreach (var (_, _, fields) in all)
        {
            if (!fields.TryGetValue(StateFields.Ep, out var text) || !long.TryParse(text, out var ep) || ep < state.Ep)
            {
                verdict = UpkeepVerdict.Rebuild;
            }
            else if (ep > state.Ep || fields.GetValueOrDefault(StateFields.Id) != state.Id)
            {
                return (UpkeepVerdict.IdentityConflict, srcMissing);
            }
            else if (fields.GetValueOrDefault(StateFields.Durable) != "1" || state.CacheIds.Any(cid => !fields.ContainsKey("c:" + cid)) || HoldsUnownedFence(fields, ep))
            {
                verdict = UpkeepVerdict.Rebuild;
            }
        }

        return (verdict, srcMissing);
    }
    public Task<TransitionResult> RebuildAsync(string group, StateRecord state, SequenceOptions? sequenceOptions, CancellationToken cancellationToken) =>
        RebuildAsync(group, state, null, sequenceOptions, cancellationToken);

    public Task<TransitionResult> RebuildAsync(string group, StateRecord state, string? newCaches, SequenceOptions? sequenceOptions, CancellationToken cancellationToken)
    {
        if (!state.Durable)
        {
            return Task.FromResult(new TransitionResult(TransitionOutcome.StateChanged, Detail: "a transition is in flight; it is resumed, not rebuilt"));
        }

        ControlUpkeep.RequireOpenSet(state, newCaches);
        return sequence.RunAsync(group, StateExpectation.Holding(state.Ep, state.Id, 1), ControlUpkeep.SameState(state, newCaches, time), sequenceOptions, cancellationToken);
    }

    public Task RunAsync(string group, LeaderLease lease, CancellationToken cancellationToken) =>
        ControlUpkeep.RunLoopAsync(this, options, time, group, lease, cancellationToken);

    public async Task CheckOnceAsync(string group, CancellationToken cancellationToken, LeaderLease? lease = null)
    {
        try
        {
            if (await store.ReadAsync(group, cancellationToken).ConfigureAwait(false) is not { } state)
            {
                await claims.RefreshAsync(group, null, cancellationToken).ConfigureAwait(false);
                return;
            }

            var sequenceOptions = lease is null ? null : new SequenceOptions(HoldsLease: () => lease.HoldsLease, Fence: lease.Fence);
            if (state.HasInitialEnrollmentShape)
            {
                // The claims come first and the look at the source after them: a read that stalls delays nothing that recovers.
                await RecoverClaimsAsync(group, sequenceOptions, cancellationToken).ConfigureAwait(false);
                await DiagnoseInitialAsync(group, state, cancellationToken).ConfigureAwait(false);
                return;
            }

            var (verdict, srcMissing) = await CheckAsync(group, state, cancellationToken).ConfigureAwait(false);
            switch (verdict)
            {
                case UpkeepVerdict.IdentityConflict:
                    Report(KeyMoveGateIds.IdentityConflict, group, cancellationToken);
                    return;
                case UpkeepVerdict.Rebuild:
                    Report(srcMissing ? "src_records_missing" : "rebuild", group, cancellationToken);
                    var result = await RebuildAsync(group, state, sequenceOptions, cancellationToken).ConfigureAwait(false);
                    if (result.Outcome != TransitionOutcome.Completed)
                    {
                        return;
                    }

                    break;
            }

            await RecoverClaimsAsync(group, sequenceOptions, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            Report("upkeep_failed", ex.Message, cancellationToken);
        }
    }
    // The conflict of an enable made before a finished key move, with the text for it; null for any other conflict. The source read is only a diagnosis, bounded on its own: a failure or a stall of it leaves the plain conflict.
    internal async Task<string?> PriorStateAdviceAsync(string group, StateRecord state, (long Ep, string Id)? srcAhead, CancellationToken cancellationToken)
    {
        if (finishedFormat is null || srcAhead is not { } ahead || !state.IsInitialEnrollment)
        {
            return null;
        }

        using var bound = new CancellationTokenSource(options.RetryInterval, time);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, bound.Token);
        try
        {
            return await finishedFormat.CheckAsync(group, ahead.Id, linked.Token).ConfigureAwait(false) == FormatMoveCheck.Finished
                ? InstanceStateBeforeKeyMoveAdvice.Describe(group, state, ahead.Ep, ahead.Id)
                : null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return null;
        }
    }

    // The control records are looked at for a source record above the enrollment's ep, and its identity is kept only for a committed done record that the destination's own records do not contradict: both sides must support the diagnosis, and the caller then proves a key move by the identity. A read that fails or stalls leaves the enrollment as it was.
    internal async Task<(UpkeepVerdict Verdict, (long Ep, string Id)? SrcAhead)> SourceAheadOfInitialAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        using var bound = new CancellationTokenSource(options.RetryInterval, time);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, bound.Token);
        try
        {
            return Classify(await records.ReadAllAsync(group, linked.Token).ConfigureAwait(false), state);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException || (ex is OperationCanceledException && !cancellationToken.IsCancellationRequested))
        {
            return (UpkeepVerdict.NotApplicable, null);
        }
    }

    // An initial Off enrollment needs no control rebuild; it is only looked at for a source that has outgrown it. The look is a report and nothing else: whatever it finds, or fails to find, changes no recovery. The whole look, its final reread included, has one deadline of a retry interval, so a stalled read delays the groups after this one by no more than that. Once a conflict is known, a look that runs out of time, or whose reread fails, leaves the plain conflict.
    internal async Task DiagnoseInitialAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        using var bound = new CancellationTokenSource(options.RetryInterval, time);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, bound.Token);
        var conflict = false;
        (string Code, string Detail)? found = null;
        try
        {
            var (verdict, srcAhead) = await SourceAheadOfInitialAsync(group, state, linked.Token).ConfigureAwait(false);
            if (verdict != UpkeepVerdict.IdentityConflict)
            {
                return;
            }

            conflict = true;
            var advice = await PriorStateAdviceAsync(group, state, srcAhead, linked.Token).ConfigureAwait(false);

            // The driver runs beside the upkeep: a start that moved the enrollment on while it was looked at is no conflict.
            var now = reread is null ? await store.ReadAsync(group, linked.Token).ConfigureAwait(false) : await reread(group, linked.Token).ConfigureAwait(false);
            if (now is null || now.Ep != state.Ep || now.Id != state.Id)
            {
                return;
            }

            // A pending acquisition adds nothing to the identity but ends the unused enrollment, so only the plain conflict stands for it.
            found = advice is null || !now.IsInitialEnrollment
                ? (KeyMoveGateIds.IdentityConflict, group)
                : (KeyMoveGateIds.InstanceStateBeforeKeyMove, advice);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException || (ex is OperationCanceledException && !cancellationToken.IsCancellationRequested))
        {
            // The look is optional and the next check makes it again, but a conflict that is already known is told as the plain one, whether the look ran out of time or a read failed: only a reread that answers and shows the enrollment moved on is silent.
            if (conflict)
            {
                found = (KeyMoveGateIds.IdentityConflict, group);
            }
        }

        // Delivered outside the catch: a failure of the callback is not a failed look, and adds no second alert.
        if (found is { } raised)
        {
            Raise(group, raised.Code, raised.Detail, cancellationToken);
        }
    }
    private static (UpkeepVerdict Verdict, (long Ep, string Id)? SrcAhead) Classify(IReadOnlyList<(RecordSide Side, int Slot, IReadOnlyDictionary<string, string> Fields)> all, StateRecord state)
    {
        var ahead = false;
        var contradicted = false;
        var destination = new List<(long Ep, IReadOnlyDictionary<string, string> Fields)>();
        (long Ep, string Id)? done = null;
        foreach (var (side, _, fields) in all)
        {
            if (!fields.TryGetValue(StateFields.Ep, out var text) || !long.TryParse(text, out var ep))
            {
                continue;
            }

            if (side == RecordSide.Dst)
            {
                destination.Add((ep, fields));
                contradicted |= ep > state.Ep || (ep == state.Ep && fields.GetValueOrDefault(StateFields.Id) != state.Id);
            }
            else if (ep > state.Ep)
            {
                ahead = true;
                done ??= IsDoneRecord(fields) ? (ep, fields.GetValueOrDefault(StateFields.Id) ?? string.Empty) : null;
            }
        }

        if (!ahead)
        {
            return (UpkeepVerdict.NotApplicable, null);
        }

        return (UpkeepVerdict.IdentityConflict, contradicted || DestinationSlotsDisagree(destination) ? null : done);
    }

    // The rule of the sampler the nodes use: the destination's records at its highest epoch have to agree on identity, state and direction, and slots that differ in any of them are a conflict of the destination.
    private static bool DestinationSlotsDisagree(List<(long Ep, IReadOnlyDictionary<string, string> Fields)> destination)
    {
        if (destination.Count == 0)
        {
            return false;
        }

        var top = destination.Max(record => record.Ep);
        var atTop = destination.Where(record => record.Ep == top).Select(record => record.Fields).ToArray();
        return atTop.Any(fields => !SameSlot(fields, atTop[0]));
    }

    private static bool SameSlot(IReadOnlyDictionary<string, string> fields, IReadOnlyDictionary<string, string> first) =>
        fields.GetValueOrDefault(StateFields.Id) == first.GetValueOrDefault(StateFields.Id)
        && fields.GetValueOrDefault(StateFields.State) == first.GetValueOrDefault(StateFields.State)
        && fields.GetValueOrDefault(StateFields.Direction) == first.GetValueOrDefault(StateFields.Direction);
    private static bool IsDoneRecord(IReadOnlyDictionary<string, string> fields) =>
        fields.GetValueOrDefault(StateFields.Durable) == "1" && fields.GetValueOrDefault(StateFields.State) == KeyMoveStates.Done;

    // An exit fence over a durable state has no publication; the same-state ENTER at the next epoch lifts it.
    private static bool HoldsUnownedFence(IReadOnlyDictionary<string, string> fields, long ep) =>
        fields.TryGetValue(MoveScripts.ExitFenceEpochField, out var fence) && long.TryParse(fence, out var fenced) && fenced > ep;

    // The callback belongs to the caller: its failure is no failure of the upkeep, and only the upkeep's own cancellation passes through.
    private static void Deliver(string code, Action send, CancellationToken cancellationToken)
    {
        try
        {
            send();
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested))
        {
            Trace.TraceError($"A key move alert handler threw on '{code}': {ex.Message}");
        }
    }

    // The claim comes after the records: its OPEN restore recreates im: from ct, and the mirror follows.
    private async Task RecoverClaimsAsync(string group, SequenceOptions? sequenceOptions, CancellationToken cancellationToken) =>
        await claims.RefreshAsync(
            group,
            await store.ReadAsync(group, cancellationToken).ConfigureAwait(false),
            cancellationToken,
            (expected, ct) => sequence.RepairPublishedOffAsync(group, expected, sequenceOptions, ct)).ConfigureAwait(false);

    // A report that names its group goes through the group-aware callback when there is one.
    private void Raise(string group, string code, string detail, CancellationToken cancellationToken)
    {
        if (alert is { } named)
        {
            Deliver(code, () => named(group, code, detail), cancellationToken);
            return;
        }

        Report(code, detail, cancellationToken);
    }

    private void Report(string code, string detail, CancellationToken cancellationToken) =>
        Deliver(code, () => report?.Invoke(code, detail), cancellationToken);
}