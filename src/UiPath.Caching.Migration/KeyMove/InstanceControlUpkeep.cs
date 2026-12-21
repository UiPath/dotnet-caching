namespace UiPath.Caching.Migration.KeyMove;

internal sealed class InstanceControlUpkeep(IRecordReader records, InstanceTransitionSequence sequence, StateStore store, InstanceClaimRecovery claims, KeyMoveStateOptions options, TimeProvider time, Action<string, string>? report = null, FinishedFormatMoveReader? finishedFormat = null) : IControlUpkeep
{
    public async Task<(UpkeepVerdict Verdict, bool SrcMissing)> CheckAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        var (verdict, srcMissing, _) = await JudgeAsync(group, state, cancellationToken).ConfigureAwait(false);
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
            var (verdict, srcMissing, srcAhead) = await JudgeAsync(group, state, cancellationToken).ConfigureAwait(false);
            switch (verdict)
            {
                case UpkeepVerdict.IdentityConflict:
                    if (await PriorStateAlertAsync(group, state, srcAhead, cancellationToken).ConfigureAwait(false) is { } advice)
                    {
                        report?.Invoke(KeyMoveGateIds.InstanceStateBeforeKeyMove, advice);
                        return;
                    }

                    report?.Invoke(KeyMoveGateIds.IdentityConflict, group);
                    return;
                case UpkeepVerdict.Rebuild:
                    report?.Invoke(srcMissing ? "src_records_missing" : "rebuild", group);
                    var result = await RebuildAsync(group, state, sequenceOptions, cancellationToken).ConfigureAwait(false);
                    if (result.Outcome != TransitionOutcome.Completed)
                    {
                        return;
                    }

                    break;
            }

            // The claim comes after the records: its OPEN restore recreates im: from ct, and the mirror follows.
            await claims.RefreshAsync(
                group,
                await store.ReadAsync(group, cancellationToken).ConfigureAwait(false),
                cancellationToken,
                (expected, ct) => sequence.RepairPublishedOffAsync(group, expected, sequenceOptions, ct)).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            report?.Invoke("upkeep_failed", ex.Message);
        }
    }

    // An exit fence over a durable state has no publication; the same-state ENTER at the next epoch lifts it.
    private static bool HoldsUnownedFence(IReadOnlyDictionary<string, string> fields, long ep) =>
        fields.TryGetValue(MoveScripts.ExitFenceEpochField, out var fence) && long.TryParse(fence, out var fenced) && fenced > ep;

    private async Task<(UpkeepVerdict Verdict, bool SrcMissing, (long Ep, string Id)? SrcAhead)> JudgeAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        if (!ControlUpkeep.Applies(state))
        {
            return (UpkeepVerdict.NotApplicable, false, null);
        }

        var verdict = UpkeepVerdict.Healthy;
        var all = await records.ReadAllAsync(group, cancellationToken).ConfigureAwait(false);
        var srcMissing = !all.Any(r => r.Side == RecordSide.Src && r.Fields.Count > 0);

        foreach (var (side, _, fields) in all)
        {
            if (!fields.TryGetValue(StateFields.Ep, out var text) || !long.TryParse(text, out var ep) || ep < state.Ep)
            {
                verdict = UpkeepVerdict.Rebuild;
            }
            else if (ep > state.Ep || fields.GetValueOrDefault(StateFields.Id) != state.Id)
            {
                // A source record above the state's ep may be a finished key move's: the caller finds out.
                return (UpkeepVerdict.IdentityConflict, srcMissing, side == RecordSide.Src && ep > state.Ep ? (ep, fields.GetValueOrDefault(StateFields.Id) ?? string.Empty) : null);
            }
            else if (fields.GetValueOrDefault(StateFields.Durable) != "1" || state.CacheIds.Any(cid => !fields.ContainsKey("c:" + cid)) || HoldsUnownedFence(fields, ep))
            {
                verdict = UpkeepVerdict.Rebuild;
            }
        }

        return (verdict, srcMissing, null);
    }

    // The conflict of an enable made before a finished key move, with the text for it; null for any other conflict.
    private async Task<string?> PriorStateAlertAsync(string group, StateRecord state, (long Ep, string Id)? srcAhead, CancellationToken cancellationToken)
    {
        if (finishedFormat is null || srcAhead is not { } ahead || await finishedFormat.CheckAsync(group, ahead.Id, cancellationToken).ConfigureAwait(false) != FormatMoveCheck.Finished)
        {
            return null;
        }

        return InstanceStateBeforeKeyMoveAdvice.Describe(group, state, ahead.Ep, ahead.Id, finishedFormat.EnrollmentRecordNames(group));
    }
}
