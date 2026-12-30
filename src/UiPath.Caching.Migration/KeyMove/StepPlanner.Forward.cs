namespace UiPath.Caching.Migration.KeyMove;

internal static partial class StepPlanner
{
    private const string ReplicaUnhealthy = "replica_unhealthy";
    private const string ClosePending = "close_pending";
    private const string AbandonRefused = "abandon_refused";

    private static async Task<StepPlan> StageStepAsync(StepInput i, StageDriverOptions options, StepSide side)
    {
        var state = i.State;
        return (state.State, state.Direction) switch
        {
            (KeyMoveStates.Off, _) => await FromOffAsync(i, options, side).ConfigureAwait(false),
            (KeyMoveStates.Preparing, "fwd") => await FromPreparingAsync(i, options, side).ConfigureAwait(false),
            (KeyMoveStates.Switching, "fwd") => await FromFreezeAsync(i, side).ConfigureAwait(false),
            (KeyMoveStates.Copying, "fwd") => await FromCopyingAsync(i, options, side).ConfigureAwait(false),
            (KeyMoveStates.Copied, "fwd") => await FromCopiedAsync(i, options, side).ConfigureAwait(false),
            (KeyMoveStates.Done, _) => FromDone(i),
            (KeyMoveStates.Preparing, "rev") => await FromReturningAsync(i, options).ConfigureAwait(false),
            (KeyMoveStates.Copying, "rev") => await FromCopyingBackAsync(i).ConfigureAwait(false),
            (KeyMoveStates.Copied, "rev") => await FromCopiedBackAsync(i, side).ConfigureAwait(false),
            _ => StepPlan.Wait("unknown_state", $"{KeyMoveStates.NameOf(state.State, state.Direction)}:{state.Direction}"),
        };
    }

    private static async Task<StepPlan> FromOffAsync(StepInput i, StageDriverOptions options, StepSide side)
    {
        // A reverse exit leaves destination keys behind, swept whatever the flags say; no move starts until the pending field is cleared.
        if (side.Hold is null && i.State.Field(StateFields.DestinationSweepPending) == i.State.Id)
        {
            return new StepPlan(StepKind.SweepDestination);
        }

        if (FlagBlocks(i, 3) is { } blocked)
        {
            return blocked;
        }

        if (side.Hold is not null)
        {
            return StepPlan.Nothing;
        }

        // The groups of an instance move start in the order of the options. A group can wait here for hours, so it asks before its dry run and its scans.
        // A stored claim token means that its start began before and keeps every other group out, so it goes on even when the order has changed since.
        if (i.State.Field(StateFields.PendToken).Length == 0 && i.EarlierGroup is { } earlier && await earlier().ConfigureAwait(false) is { } waiting)
        {
            return StartBlocked([waiting]);
        }

        // An instance move's planner reads the destination's node list, so a view that is not stable names that side.
        var onInstances = StartGates.SidesOnInstances(i);
        var failures = StartGates.Readiness(i, options, onInstances, onInstances ? "dst" : null);
        return failures.Count == 0
            ? await StartWithDryRunAsync(i, options).ConfigureAwait(false)
            : StartBlocked(failures);
    }

    private static async Task<StepPlan> StartWithDryRunAsync(StepInput i, StageDriverOptions options)
    {
        var dry = DryRunStamp.TryParse(i.State.Field(StateFields.DryRun));
        if (dry is null || dry.LeaderStateId != i.State.Id || i.Now - dry.At > options.DryRunMaxAge)
        {
            return await RequestDryRunAsync(i, new GateFailure(KeyMoveGateIds.StartDryRun, "no_recent_dry_run")).ConfigureAwait(false);
        }

        if (!StartGates.SidesOnInstances(i) && StartGates.LeftoverEstimateOutdated(dry, options.Leftovers))
        {
            return await RequestDryRunAsync(i, new GateFailure(KeyMoveGateIds.StartDryRun, "dry_run_outdated")).ConfigureAwait(false);
        }

        var unsettled = dry.Unsettled;
        var failures = StartGates.DryRun(i, unsettled);
        if (unsettled.Length > 0 && i.Now - dry.At >= options.DryRunRetry)
        {
            return await RequestDryRunAsync(i, new GateFailure(KeyMoveGateIds.StartUnsettledKeys, unsettled)).ConfigureAwait(false);
        }

        if (failures.Count > 0)
        {
            return StartBlocked(failures);
        }

        var preflight = await i.Preflight(false).ConfigureAwait(false);
        if (StartGates.Server(preflight) is { } server)
        {
            failures.Add(server);
        }

        if (failures.Count > 0)
        {
            return StartBlocked(failures);
        }

        var standard = await StartGates.StandardEmptyAsync(i, dry, options.Leftovers).ConfigureAwait(false);
        var blocked = standard.Failure ?? await ReceivingSetsAsync(i).ConfigureAwait(false);
        if (blocked is not null)
        {
            return StartBlocked([blocked]);
        }

        var spec = new TransitionSpec("X1", KeyMoveStates.Preparing, "fwd", 0, NewMoveId: true, TakeClaim: i.Facts.TakesClaim(i.Group), Binding: BindingChange.Mint);
        return new StepPlan(StepKind.Transit, spec, CommitAlerts: standard.Tolerated is { } tolerated ? [tolerated] : null, StandardRules: standard.Rules);
    }

    private static StepPlan StartBlocked(List<GateFailure> failures) =>
        StepPlan.Wait("start_blocked", string.Join(',', failures));

    private static async Task<StepPlan> RequestDryRunAsync(StepInput i, GateFailure reason)
    {
        if (StartGates.Server(await i.Preflight(false).ConfigureAwait(false)) is { } server)
        {
            return StartBlocked([reason, server]);
        }

        return new StepPlan(StepKind.RunDryRun, Alerts: [new StageAlert("start_blocked", reason.ToString())]);
    }

    private static async Task<StepPlan> FromPreparingAsync(StepInput i, StageDriverOptions options, StepSide side)
    {
        if (i.Flag.Lowered is <= 2)
        {
            return await Reverse6Async(i).ConfigureAwait(false);
        }

        if (FlagBlocks(i, 3) is { } blocked)
        {
            return blocked;
        }

        if (side.Hold is not null)
        {
            return StepPlan.Nothing;
        }

        if (!AllAcknowledge(i))
        {
            return StepPlan.Wait(StagePending, $"ack:{Outstanding(i)}");
        }

        var noOrigin = i.Facts.HasNoOrigin(i.Group, i.State.CacheIds);
        if (!noOrigin && i.ViewStable < options.AckStableWindow)
        {
            return StepPlan.Wait(StagePending, "ack_stable");
        }

        if (await StartGates.ReplicasAsync(i).ConfigureAwait(false) is { } preflight)
        {
            return StepPlan.Wait(ReplicaUnhealthy, preflight.Reason);
        }

        return noOrigin
            ? new StepPlan(StepKind.Transit, new TransitionSpec("X2", KeyMoveStates.Switching, "fwd", 0))
            : new StepPlan(StepKind.Transit, new TransitionSpec("X3", KeyMoveStates.Copying, "fwd", 1, Pre: PreStep.StandardInventory));
    }

    private static async Task<StepPlan> FromFreezeAsync(StepInput i, StepSide side)
    {
        if (i.Flag.Lowered is <= 2)
        {
            return await Reverse6Async(i).ConfigureAwait(false);
        }

        if (FlagBlocks(i, 3) is { } blocked)
        {
            return blocked;
        }

        if (side.Hold is not null)
        {
            return StepPlan.Nothing;
        }

        if (!AllAcknowledge(i))
        {
            return StepPlan.Wait(StagePending, $"ack:{Outstanding(i)}");
        }

        if (await StartGates.ReplicasAsync(i).ConfigureAwait(false) is { } preflight)
        {
            return StepPlan.Wait(ReplicaUnhealthy, preflight.Reason);
        }

        return new StepPlan(StepKind.Transit, new TransitionSpec("X3", KeyMoveStates.Copying, "fwd", 1, Pre: PreStep.StandardInventory));
    }

    private static async Task<StepPlan> FromCopyingAsync(StepInput i, StageDriverOptions options, StepSide side)
    {
        if (i.Flag.Lowered is <= 2)
        {
            return Reverse7(i, options);
        }

        if (FlagBlocks(i, 4) is { } blocked)
        {
            return blocked;
        }

        if (side.Hold is not null)
        {
            return StepPlan.Nothing;
        }

        var drain = await i.Drain().ConfigureAwait(false);
        var pending = DrainFailures(i, drain);
        if (drain is { Canary: > 0 })
        {
            pending.Add(KeyMoveGateIds.DrainCanaryZero);
        }

        if (pending.Count > 0)
        {
            return StepPlan.Wait(StagePending, $"copied:{string.Join(',', pending)}");
        }

        if (await StartGates.ReplicasAsync(i).ConfigureAwait(false) is { } preflight)
        {
            return StepPlan.Wait(ReplicaUnhealthy, preflight.Reason);
        }

        var post = new List<(string, string)> { (StateFields.CopiedAt, Number(i.Now.ToUnixTimeMilliseconds())) };
        post.AddRange(drain!.Residue.Select(r => (StateFields.ResiduePrefix + r.Key, Number(r.Value))));
        return new StepPlan(StepKind.Transit, new TransitionSpec("X4", KeyMoveStates.Copied, "fwd", 1, PostFields: post));
    }

    private static List<string> DrainFailures(StepInput i, DrainReport? drain)
    {
        var pending = new List<string>();
        if (drain is not { Passed: true })
        {
            pending.Add(KeyMoveGateIds.DrainConfirmingPass);
            pending.Add(KeyMoveGateIds.DrainSkippedAccounted);
        }

        if (i.Fresh.Any(a => a.PromotionUnits(i.Group) != 0))
        {
            pending.Add(KeyMoveGateIds.DrainPromotionsIdle);
        }

        return pending;
    }

    private static async Task<StepPlan> FromCopiedAsync(StepInput i, StageDriverOptions options, StepSide side)
    {
        if (i.Flag.Lowered is <= 2)
        {
            return Reverse7(i, options);
        }

        if (i.Flag.Lowered == 3)
        {
            return side.Hold is not null ? StepPlan.Nothing : new StepPlan(StepKind.Transit, new TransitionSpec("X13", KeyMoveStates.Copying, "fwd", 1, NewMoveId: true));
        }

        if (FlagBlocks(i, 5) is { } blocked)
        {
            return blocked;
        }

        if (side.Hold is not null)
        {
            return StepPlan.Nothing;
        }

        // An instance move's planner reads the destination's node list, so a view that is not stable names that side.
        var failures = await CloseGates.CheapAsync(i, options, side: StartGates.SidesOnInstances(i) ? "dst" : null).ConfigureAwait(false);
        if (failures.Count == 0 && await CloseGates.InventoryAsync(i).ConfigureAwait(false) is { } inventory)
        {
            failures.Add(inventory);
        }

        if (failures.Count > 0)
        {
            return StepPlan.Wait(ClosePending, string.Join(',', failures));
        }

        if (await SetsLeftAsync(i, DrainSides.Old, ClosePending, KeyMoveGateIds.CloseSetsDrained).ConfigureAwait(false) is { } sets)
        {
            return sets;
        }

        if (await StreamsLeftAsync(i, ClosePending, KeyMoveGateIds.CloseStreamsDrained).ConfigureAwait(false) is { } streams)
        {
            return streams;
        }

        if (await StartGates.ReplicasAsync(i).ConfigureAwait(false) is { } preflight)
        {
            return StepPlan.Wait(ReplicaUnhealthy, preflight.Reason);
        }

        return new StepPlan(StepKind.Transit, new TransitionSpec("X5", KeyMoveStates.Done, "fwd", 1, RecheckViews: true, PostFields: [(StateFields.DoneAt, Number(i.Now.ToUnixTimeMilliseconds()))]));
    }

    // A node that acts on another state than the closed one, such as one that runs the instance move that follows, reads the standard keys that the flip takes out of use
    // and the purge deletes, so none may be alive when the flip starts, a repeated one included. Past the flip the purge has its own wait.
    private static StepPlan ColdStart(StepInput i) =>
        i.State.State == KeyMoveStates.Done && Outstanding(i) is { Length: > 0 } others
            ? StepPlan.Wait(AbandonRefused, $"a node does not act on the closed state: {others}")
            : new StepPlan(StepKind.ColdStart);

    // done permits only operator abandon, for groups whose caches all accept a refill. An instance move has no exit from done.
    private static StepPlan FromDone(StepInput i)
    {
        if (!i.Facts.InstanceMove(i.Group) && Approval.ValidFor(i.State, ApprovalKinds.Abandon) is not null)
        {
            // A node that restarts after the abandon could not attach a cache that has no source, and a stale advert may hide one.
            if (StartGates.StaleNodes(i) is { Length: > 0 } stale)
            {
                return StepPlan.Wait(AbandonRefused, $"a node advert is stale: {stale}");
            }

            if (StartGates.Sourceless(i) is { Length: > 0 } sourceless)
            {
                return StepPlan.Wait(AbandonRefused, $"a cache has no source: {sourceless}");
            }

            return i.Facts.AllAcceptRefill(i.Group, i.State.CacheIds)
                ? ColdStart(i)
                : StepPlan.Wait(AbandonRefused, "a cache does not accept a refill");
        }

        return i.Flag.Lowered is not null ? StepPlan.Wait("flag_below_closed", i.Group) : StepPlan.Nothing;
    }
}
