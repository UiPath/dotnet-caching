namespace UiPath.Caching.Migration.KeyMove;

internal static partial class StepPlanner
{
    private static async Task<StepSide> SideEffectsAsync(StepInput i, StageDriverOptions options)
    {
        var state = i.State;
        var alerts = new List<StageAlert>();
        var fields = new List<(string, string)>();
        var (set, clear) = await PlanAutomaticHoldAsync(i, options, state).ConfigureAwait(false);

        if (state is { State: KeyMoveStates.Copied, Direction: "fwd" })
        {
            await RepairForwardAsync(i, fields).ConfigureAwait(false);
        }

        if (state is { State: KeyMoveStates.Copying or KeyMoveStates.Copied, Direction: "fwd" } && await i.Drain().ConfigureAwait(false) is { Canary: > 0 })
        {
            // A pass that counts a post-transition write restarts the soak.
            fields.Add((StateFields.CanaryAt, Number(i.Now.ToUnixTimeMilliseconds())));
        }

        if (state is { State: KeyMoveStates.Copied, Direction: "rev" })
        {
            await RepairReverseAsync(i, fields).ConfigureAwait(false);
        }

        return DescribeSideEffects(i, state, set, clear, fields, alerts);
    }

    private static async Task<(string? Set, bool Clear)> PlanAutomaticHoldAsync(StepInput i, StageDriverOptions options, StateRecord state)
    {
        string? set = null;
        var clear = false;
        if (state.State == KeyMoveStates.Off && state.HoldAuto.Length > 0)
        {
            // Clear stale automatic holds in off because the node checks that would clear them are inactive.
            clear = true;
        }

        if (state.State is KeyMoveStates.Preparing or KeyMoveStates.Switching or KeyMoveStates.Copying or KeyMoveStates.Copied)
        {
            var cause = await AutoCauseAsync(i, options).ConfigureAwait(false);
            if (cause is not null && state.HoldAuto.Length == 0)
            {
                set = cause;
            }
            else if (cause is null && state.HoldAuto.Length > 0 && !InstanceMovePause.IsOwn(state.HoldAuto))
            {
                // The instance move's pause lifts its own holds.
                clear = !state.HoldAuto.StartsWith("canary", StringComparison.Ordinal) || await CleanPassAsync(i).ConfigureAwait(false);
            }
        }

        return (set, clear);
    }

    private static StepSide DescribeSideEffects(StepInput i, StateRecord state, string? set, bool clear, List<(string, string)> fields, List<StageAlert> alerts)
    {
        var hold = HoldReason(state, set, clear);
        if (hold is not null)
        {
            alerts.Add(new StageAlert("held", hold));
        }

        return new StepSide(set, clear, AllAcknowledge(i) && state.AllAck != state.Id && state.State != KeyMoveStates.Off, fields, alerts, hold);
    }

    private static string? HoldReason(StateRecord state, string? set, bool clear)
    {
        if (state.HoldOp.Length > 0)
        {
            return $"op:{state.HoldOp}";
        }

        // The pause of an instance move could not set its hold over that of the lost evidence, so the step that lifts this one goes no further.
        if (state.HoldAuto.Length > 0 && (!clear || state.HoldAuto == EvidenceMode.LostHold))
        {
            return $"auto:{state.HoldAuto}";
        }

        return set is null ? null : $"auto:{set}";
    }

    // A node without the key move tokens, or a canary over its threshold in the forward direction, holds the group until the cause is gone.
    private static async Task<string?> AutoCauseAsync(StepInput i, StageDriverOptions options)
    {
        if (i.Fresh.Where(a => !a.HasKm).Select(a => a.Node).ToArray() is { Length: > 0 } noKm)
        {
            return "no_km:" + string.Join(',', noKm);
        }

        if (i.Fresh.Where(a => !a.Lists(i.Group)).Select(a => a.Node).ToArray() is { Length: > 0 } noKmg)
        {
            return "no_kmg:" + string.Join(',', noKmg);
        }

        if (i.State is { State: KeyMoveStates.Copying or KeyMoveStates.Copied, Direction: "fwd" } && await i.Drain().ConfigureAwait(false) is { } drain && drain.Canary > options.CanaryThreshold)
        {
            return "canary";
        }

        return null;
    }

    // A forward move clears a canary hold only after a report counts zero canary keys. A reverse move clears it without a report.
    private static async Task<bool> CleanPassAsync(StepInput i) =>
        i.State.Direction == "rev" || await i.Drain().ConfigureAwait(false) is { Canary: 0 };

    // Forward copied residue and copied time are written after the step from copying to copied. If a crash or failed write omitted them, the leader writes them from a master inventory.
    private static async Task RepairForwardAsync(StepInput i, List<(string, string)> fields)
    {
        var state = i.State;
        if (state.Field(StateFields.CopiedAt).Length == 0)
        {
            fields.Add((StateFields.CopiedAt, Number(i.Now.ToUnixTimeMilliseconds())));
        }

        var missing = state.CacheIds.Where(c => state.Residue is null || !state.Residue.ContainsKey(c)).ToArray();
        if (missing.Length > 0 && state.HoldOp.Length == 0 && await i.ResidueInventory().ConfigureAwait(false) is { } inventory)
        {
            fields.AddRange(missing.Select(c => (StateFields.ResiduePrefix + c, Number(inventory.GetValueOrDefault(c)))));
        }
    }

    // Copied-back residue is N's inventory under this identity. Write a complete report with the identity marker; changed counts are stored before release. Missing or incomplete reports prove nothing and write nothing.
    private static async Task RepairReverseAsync(StepInput i, List<(string, string)> fields)
    {
        var state = i.State;
        if (await i.Drain().ConfigureAwait(false) is not { } inventory || state.CacheIds.Any(c => !inventory.Residue.ContainsKey(c)))
        {
            return;
        }

        fields.AddRange(ResidueFields(state, inventory.Residue).Set.Where(f => state.Residue is not { } held || !held.TryGetValue(f.Field[StateFields.ResiduePrefix.Length..], out var count) || Number(count) != f.Value));
        if (state.Field(StateFields.ResidueId) != state.Id)
        {
            fields.Add((StateFields.ResidueId, state.Id));
        }
    }
}
