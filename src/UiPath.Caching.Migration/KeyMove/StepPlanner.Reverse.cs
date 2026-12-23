namespace UiPath.Caching.Migration.KeyMove;

internal static partial class StepPlanner
{
    private const string StagePending = "stage_pending";

    // The holdout reported while the source node list could not be read on this pass.
    private const string SourceUnread = "src_unread";

    // The abort: preparing or switching back to off; nothing was moved, so the new side holds no set. A group releases any held claim on the way.
    private static async Task<StepPlan> Reverse6Async(StepInput i) =>
        await SetsLeftAsync(i, DrainSides.New, ReceivingNotEmpty, KeyMoveGateIds.WayBackSetsDrained).ConfigureAwait(false)
        ?? new(StepKind.Transit, new TransitionSpec("X6", KeyMoveStates.Off, "none", 0, WayBack: true, ReleaseClaim: i.State.Claim.Length > 0, Binding: BindingChange.ClearAll));

    // The turn back: copying or copied to returning through the reverse gates, or a stored forced reverse.
    private static StepPlan Reverse7(StepInput i, StageDriverOptions options)
    {
        var (failures, overrides) = StartGates.Reverse(i, options);
        if (failures.Count > 0)
        {
            return StepPlan.Wait("reverse_blocked", string.Join(',', failures));
        }

        var plan = new StepPlan(StepKind.Transit, new TransitionSpec("X7", KeyMoveStates.Preparing, "rev", 1, NewMoveId: true, WayBack: true, Binding: BindingChange.Retire));
        return overrides.Count == 0 ? plan : plan.WithOverrides(ApprovalKinds.ForceReverse, overrides);
    }

    // returning is the NoOrigin barrier; every fresh advert acknowledges it. Retirement requires a complete pass with no markers of the retiring generation.
    private static async Task<StepPlan> FromReturningAsync(StepInput i, StageDriverOptions options)
    {
        if (!AllAcknowledge(i))
        {
            return StepPlan.Wait(StagePending, $"ack:{Outstanding(i)}");
        }

        var verdict = await i.Retire().ConfigureAwait(false);
        if (verdict is { Clear: true, Complete: true })
        {
            return new StepPlan(StepKind.Transit, new TransitionSpec("X8", KeyMoveStates.Copying, "rev", 1, WayBack: true, Binding: BindingChange.ClearRetiring));
        }

        // Blocked is said only by complete passes that found markers, and only after they kept finding them for RetireWait.
        if (verdict.Complete && verdict.BlockedFor >= options.RetireWait)
        {
            return StepPlan.Wait("reverse_blocked", $"{KeyMoveGateIds.ReverseRetire}:{verdict.Remaining}");
        }

        return StepPlan.Wait(StagePending, verdict.Complete ? $"{KeyMoveGateIds.ReverseRetire}:{verdict.Remaining}" : $"{KeyMoveGateIds.ReverseRetire}:scanning");
    }

    // The reverse pass inventories standard keys and is independent of the canary and holds.
    private static async Task<StepPlan> FromCopyingBackAsync(StepInput i)
    {
        var drain = await i.Drain().ConfigureAwait(false);
        var pending = DrainFailures(i, drain);
        if (pending.Count > 0)
        {
            return StepPlan.Wait(StagePending, $"copied-back:{string.Join(',', pending)}");
        }

        // The residue of the reverse is the inventory of N: it replaces whatever the forward move stored.
        var (post, delete) = ResidueFields(i.State, drain!.Residue);
        return new StepPlan(StepKind.Transit, new TransitionSpec("X9", KeyMoveStates.Copied, "rev", 1, WayBack: true, PostFields: post, PostDelete: delete));
    }

    // The stamp that lets the nodes of an instance move stop publishing on the destination, which the retire drains, written with whatever the step does.
    private static async Task<StepPlan> FromCopiedBackAsync(StepInput i, StepSide side)
    {
        // A group with no stream to retire, such as one on Pub/Sub or with broadcast off, keeps publishing on both instances and needs no stamp.
        var plan = await CopiedBackStepAsync(i, side).ConfigureAwait(false);
        if (!StartGates.SidesOnInstances(i) || i.StreamsLeft is null)
        {
            return plan;
        }

        var stamped = i.State.Field(StateFields.WayBackSourceOnly) == i.State.Id;
        var holdouts = SourceOnlyHoldouts(i);
        if (!stamped && AllAcknowledge(i) && holdouts == string.Empty)
        {
            return plan with { Fields = [.. plan.FieldList, (StateFields.WayBackSourceOnly, i.State.Id)] };
        }

        // A step that waits names the nodes that hold the stamp back, or, once it is written, the nodes of an earlier build that still publish on the
        // destination, whose writes a stream retire may then wait on.
        var detail = stamped ? EarlierBuilds(i) is { Length: > 0 } earlier ? $"publishing={earlier}" : null : holdouts is { Length: > 0 } ? holdouts : null;
        return plan.Kind == StepKind.None && detail is not null
            ? plan with { Alerts = [.. plan.AlertList, new StageAlert(StagePending, $"{KeyMoveGateIds.WayBackSourceOnly}:{detail}")] }
            : plan;
    }

    // The nodes that keep the way back at copied publishing on the destination: those of either node list, stale ones included, of a build that takes the
    // destination alone in forward copying or copied while no advert of theirs acknowledged it. Such a node, left behind by the turn back, hears only what is
    // published there. The router refreshes its two adverts apart, so a node may be listed on one instance only, or, restarted on an earlier build under the
    // same identity, by an advert of each build: a node takes both sides only when every advert it has says so. Empty for none; a node list that could not
    // be read holds the stamp back as well.
    private static string SourceOnlyHoldouts(StepInput i)
    {
        if (i.SourceAdvertised is not { } source)
        {
            return SourceUnread;
        }

        return string.Join(',', i.Advertised.Concat(source).GroupBy(a => a.Node, StringComparer.Ordinal)
            .Where(node => !node.All(a => a.ListensOnBoth) && !node.Any(a => a.Acknowledges(i.Group, i.State)))
            .Select(node => node.Key));
    }

    // The nodes of either node list whose build publishes on the destination at the way back at copied whatever the stamp says.
    private static string EarlierBuilds(StepInput i) =>
        string.Join(',', i.Advertised.Concat(i.SourceAdvertised ?? []).GroupBy(a => a.Node, StringComparer.Ordinal).Where(node => !node.All(a => a.ListensOnBoth)).Select(node => node.Key));

    // Sweep only after a complete inventory under this identity and a current pass confirming the counts.
    private static async Task<StepPlan> CopiedBackStepAsync(StepInput i, StepSide side)
    {
        if (!AllAcknowledge(i))
        {
            return StepPlan.Wait(StagePending, $"release_ack:{Outstanding(i)}");
        }

        if (i.State.Field(StateFields.ResidueId) != i.State.Id)
        {
            return StepPlan.Wait(StagePending, "release_inventory_pending");
        }

        if (side.Fields.Any(f => f.Field.StartsWith(StateFields.ResiduePrefix, StringComparison.Ordinal)))
        {
            return StepPlan.Wait(StagePending, "release_inventory_changed");
        }

        if (i.State.CacheIds.Where(c => i.State.Residue is null || !i.State.Residue.ContainsKey(c)).ToArray() is { Length: > 0 } unknown)
        {
            return StepPlan.Wait(StagePending, $"release_residue_unknown:{string.Join(',', unknown)}");
        }

        if (await i.Drain().ConfigureAwait(false) is not { } inventory || i.State.CacheIds.Any(c => !inventory.Residue.ContainsKey(c)))
        {
            return StepPlan.Wait(StagePending, "release_inventory_pending");
        }

        var withoutRefill = i.State.CacheIds.Where(c => inventory.Residue[c] > 0 && i.Facts.HasNoOrigin(i.Group, [c]) && !i.Facts.AllAcceptRefill(i.Group, [c])).ToArray();
        if (withoutRefill.Length > 0)
        {
            return StepPlan.Wait("reverse_blocked", $"release_noorigin_residue:{string.Join(',', withoutRefill)}");
        }

        if (await SetsLeftAsync(i, DrainSides.New, ReceivingNotEmpty, KeyMoveGateIds.WayBackSetsDrained).ConfigureAwait(false) is { } sets)
        {
            return sets;
        }

        // Over two instances the destination is retired only once the stamp is written, so the nodes that read it stop adding to what the retire drains.
        if (StartGates.SidesOnInstances(i) && i.StreamsLeft is not null && i.State.Field(StateFields.WayBackSourceOnly) != i.State.Id)
        {
            return StepPlan.Wait(ReceivingNotEmpty, $"{KeyMoveGateIds.WayBackStreamsDrained}:{KeyMoveGateIds.WayBackSourceOnly}");
        }

        if (await StreamsLeftAsync(i, ReceivingNotEmpty, KeyMoveGateIds.WayBackStreamsDrained).ConfigureAwait(false) is { } streams)
        {
            return streams;
        }

        return new StepPlan(StepKind.Transit, new TransitionSpec("X10", KeyMoveStates.Off, "none", 0, WayBack: true, ReleaseClaim: i.State.Claim.Length > 0, Pre: PreStep.SweepStandard, Binding: BindingChange.ClearAll));
    }

    private static (List<(string Field, string Value)> Set, List<string> Delete) ResidueFields(StateRecord state, IReadOnlyDictionary<string, long> residue)
    {
        var set = residue.Select(r => (StateFields.ResiduePrefix + r.Key, Number(r.Value))).ToList();
        var delete = (state.Residue?.Keys ?? []).Where(c => !residue.ContainsKey(c)).Select(c => StateFields.ResiduePrefix + c).ToList();
        return (set, delete);
    }
}
