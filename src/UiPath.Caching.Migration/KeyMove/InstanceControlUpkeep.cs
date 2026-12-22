namespace UiPath.Caching.Migration.KeyMove;

internal sealed class InstanceControlUpkeep(IRecordReader records, InstanceTransitionSequence sequence, StateStore store, InstanceClaimRecovery claims, KeyMoveStateOptions options, TimeProvider time, Action<string, string>? report = null, IFinishedFormatMoves? finishedFormat = null) : IControlUpkeep
{
    public async Task<(UpkeepVerdict Verdict, bool SrcMissing)> CheckAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        var (verdict, srcMissing, _) = await JudgeAsync(group, state, diagnoseInitial: false, cancellationToken).ConfigureAwait(false);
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
            var (verdict, srcMissing, srcAhead) = await JudgeAsync(group, state, diagnoseInitial: true, cancellationToken).ConfigureAwait(false);
            switch (verdict)
            {
                case UpkeepVerdict.IdentityConflict:
                    if (await PriorStateAdviceAsync(group, state, srcAhead, cancellationToken).ConfigureAwait(false) is { } advice)
                    {
                        report?.Invoke(KeyMoveGateIds.InstanceStateBeforeKeyMove, advice);
                    }
                    else
                    {
                        report?.Invoke(KeyMoveGateIds.IdentityConflict, group);
                    }

                    // An initial Off enrollment is looked at for the report alone: its claims are recovered as they were before the look.
                    if (ControlUpkeep.Applies(state))
                    {
                        return;
                    }

                    break;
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

    internal async Task<(UpkeepVerdict Verdict, bool SrcMissing, (long Ep, string Id)? SrcAhead)> JudgeAsync(string group, StateRecord state, bool diagnoseInitial, CancellationToken cancellationToken)
    {
        if (!ControlUpkeep.Applies(state))
        {
            // An initial Off enrollment needs no control rebuild; it is only looked at for a source that has outgrown it, and its claim recovery runs whatever the look says.
            return diagnoseInitial && state.IsInitialEnrollment
                ? await SourceAheadOfInitialAsync(group, state, cancellationToken).ConfigureAwait(false)
                : (UpkeepVerdict.NotApplicable, false, null);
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

    // The conflict of an enable made before a finished key move, with the text for it; null for any other conflict. The source read is only a diagnosis: a failure of it leaves the plain conflict.
    internal async Task<string?> PriorStateAdviceAsync(string group, StateRecord state, (long Ep, string Id)? srcAhead, CancellationToken cancellationToken)
    {
        if (finishedFormat is null || srcAhead is not { } ahead || !state.IsInitialEnrollment)
        {
            return null;
        }

        try
        {
            return await finishedFormat.CheckAsync(group, ahead.Id, cancellationToken).ConfigureAwait(false) == FormatMoveCheck.Finished
                ? InstanceStateBeforeKeyMoveAdvice.Describe(group, state, ahead.Ep, ahead.Id)
                : null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return null;
        }
    }

    // An exit fence over a durable state has no publication; the same-state ENTER at the next epoch lifts it.
    private static bool HoldsUnownedFence(IReadOnlyDictionary<string, string> fields, long ep) =>
        fields.TryGetValue(MoveScripts.ExitFenceEpochField, out var fence) && long.TryParse(fence, out var fenced) && fenced > ep;

    // The source's records are looked at for one above the enrollment's ep, and its identity is kept only for a committed done record, which the caller then proves a key move by. This is a diagnosis alone: a read that fails leaves the enrollment as it was, so the claim recovery after it still runs.
    private async Task<(UpkeepVerdict Verdict, bool SrcMissing, (long Ep, string Id)? SrcAhead)> SourceAheadOfInitialAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        try
        {
            var ahead = false;
            (long Ep, string Id)? done = null;
            foreach (var (side, _, fields) in await records.ReadAllAsync(group, cancellationToken).ConfigureAwait(false))
            {
                if (side == RecordSide.Src && fields.TryGetValue(StateFields.Ep, out var text) && long.TryParse(text, out var ep) && ep > state.Ep)
                {
                    ahead = true;
                    if (fields.GetValueOrDefault(StateFields.Durable) == "1" && fields.GetValueOrDefault(StateFields.State) == KeyMoveStates.Done)
                    {
                        done ??= (ep, fields.GetValueOrDefault(StateFields.Id) ?? string.Empty);
                    }
                }
            }

            return ahead ? (UpkeepVerdict.IdentityConflict, false, done) : (UpkeepVerdict.NotApplicable, false, null);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return (UpkeepVerdict.NotApplicable, false, null);
        }
    }
}