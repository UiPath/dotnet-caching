namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class StageDriver
{
    private const string InstanceGateRefusedAlert = "instance_gate_refused";
    private const string InstanceGatesUnavailable = "instance.gates:unavailable";
    private const string RefillAcceptedAlert = "refill_accepted";
    private const string OlderNodeAlert = "older_node_refuses_writes";

    /// <summary>Whether a gate decision lets the step go on: a bound transition also needs the approval.</summary>
    internal static bool Accepts(InstanceGateDecision decision, bool bound) => decision.Failures.Count == 0 && (!bound || decision.Approval is not null);

    // A gate that only waits for its inventory scans is pending, not refused.
    internal static string GateAlert(InstanceGateDecision decision) =>
        decision.Failures.Count > 0 && decision.Failures.All(failure => failure.Reason == InstanceInventoryCache.Pending) ? StagePending : InstanceGateRefusedAlert;

    // The recheck a leader runs when it resumes a pending transition, followed by a report of what its decision found.
    internal static Func<string, StateRecord, CancellationToken, Task<InstanceGateDecision>> Reporting(
        Func<string, StateRecord, CancellationToken, Task<InstanceGateDecision>> recheck, Action<string, InstanceGateDecision> report) =>
        async (group, pending, cancellationToken) =>
        {
            var decision = await recheck(group, pending, cancellationToken).ConfigureAwait(false);
            report(group, decision);
            return decision;
        };

    // An instance group checks its start before the claim, so no claim is taken while the start is refused, and no node whose claim scripts refuse the instance fields sees one.
    private async Task<bool> InstanceStartAllowedAsync(string group, StateRecord state, StepInput input, InstanceMoveGateInput? gate, CancellationToken cancellationToken)
    {
        var missing = string.Join(',', input.Fresh.Where(advert => !advert.HasInstanceClaim).Select(advert => advert.Node));
        if (missing.Length > 0)
        {
            await RecordGateAsync(group, state, StartBlockedAlert, $"{KeyMoveGateIds.StartInstanceClaim}:{missing}").ConfigureAwait(false);
            return false;
        }

        if (gate is null)
        {
            await RecordGateAsync(group, state, InstanceGateRefusedAlert, InstanceGatesUnavailable).ConfigureAwait(false);
            return false;
        }

        var decision = await InstanceMoveGates.BeforeStartAsync(gate, options, cancellationToken).ConfigureAwait(false);
        return await AcceptedAsync(group, state, decision, bound: false).ConfigureAwait(false);
    }

    // The approval binds the gated transition to the evidence the gate read; any other transition keeps only the recovery gate.
    private async Task<SequenceOptions?> ApproveInstanceAsync(string group, StateRecord state, InstanceMoveGateInput gate, StateTarget target, SequenceOptions sequence, CancellationToken cancellationToken)
    {
        var recovering = RecoveringWithReports(InstanceMoveGates.WithRecovery(sequence, gate, options));
        var check = InstanceGateApproval.ClassifyTransition(target.Prev, target.State, target.Direction, target.NPop).Name switch
        {
            "X1" => InstanceMoveGates.BeforeStartAsync(gate, options, cancellationToken, target),
            "X2" => InstanceMoveGates.BeforeSwitchAsync(gate, options, target, cancellationToken),
            "X3" or "X3o" => InstanceMoveGates.BeforeCopyAsync(gate, options, cancellationToken, target),
            "X5" => InstanceMoveGates.BeforeCloseAsync(gate, options, target, cancellationToken),
            _ => null,
        };
        if (check is null)
        {
            return recovering;
        }

        var decision = await check.ConfigureAwait(false);
        return await AcceptedAsync(group, state, decision, bound: true).ConfigureAwait(false) ? decision.Bind(recovering) : null;
    }

    // Past preparing no gate waits for a node of an earlier build, so the leader tells of one that joined.
    private void AlertOlderNodes(string group, StateRecord state, StepInput input)
    {
        var preparing = state.State == KeyMoveStates.Preparing && state.Direction != MoverPasses.Reverse;
        if (preparing || !InstanceWritePrograms.Moving(state) || !IsInstanceGroup(group) || services.Gates is not { } gates)
        {
            return;
        }

        foreach (var failure in InstanceMoveGates.OlderNodeWrites([.. gates.RequirementsOf(group).Where(cache => cache.OlderNodeRefusesWrites)], [.. input.Fresh, .. Fresh(input.SourceAdvertised ?? [])]))
        {
            Notify(group, OlderNodeAlert, failure.Reason);
        }
    }

    private bool IsInstanceGroup(string group) => services.Facts.InstanceMove(group);

    // A start judges the count of the destination by its own WAIT reading; a later step goes by what the writes wait for.
    private async ValueTask<bool> DestinationConfirmsAsync(StateRecord state, CancellationToken cancellationToken) =>
        state.State == KeyMoveStates.Off || services.Replicas is not { } modes || await modes.WaitsAsync(RecordSide.Dst, cancellationToken).ConfigureAwait(false);

    // Only an instance group reads gate inputs, so an in-place group's pass reads nothing more.
    private async Task<InstanceMoveGateInput?> GateInputAsync(string group, StepInput input, CancellationToken cancellationToken) =>
        IsInstanceGroup(group) && services.Gates is { } gates ? await gates.ForAsync(input, cancellationToken).ConfigureAwait(false) : null;

    private async Task<SequenceOptions> RecoveringAsync(string group, SequenceOptions sequence, StepInput input, CancellationToken cancellationToken) =>
        await GateInputAsync(group, input, cancellationToken).ConfigureAwait(false) is { } gate ? RecoveringWithReports(InstanceMoveGates.WithRecovery(sequence, gate, options)) : sequence;

    // A leader that resumes a pending transition reads the gates again, and what that read finds of leftovers is told as every other decision is.
    private SequenceOptions RecoveringWithReports(SequenceOptions recovering) =>
        recovering with { RecheckInstanceGate = Reporting(recovering.RecheckInstanceGate!, (decided, decision) => ReportLeftovers(decided, decision, bound: true)) };

    // What a gate found of leftover keys is told on every decision, whether it passes or not: the gauges follow the last inventory, and the alerts repeat at most once a minute.
    private void ReportLeftovers(string group, InstanceGateDecision decision, bool bound)
    {
        if (decision.Leftovers is not { } leftovers)
        {
            return;
        }

        KeyMoveTelemetry.RecordLeftovers(group, leftovers.InPlace, leftovers.Cap);
        KeyMoveTelemetry.RecordLeftovers(group, leftovers.Unclaimed, leftovers.UnclaimedCap, KeyMoveTelemetry.UnclaimedKind);
        if (leftovers.ForeignAccepted)
        {
            KeyMoveTelemetry.RecordLeftovers(group, leftovers.Foreign, leftovers.ForeignCap, KeyMoveTelemetry.ForeignKind);
        }

        if (leftovers.AlertFor(decision.Failures.Count == 0, bound) is { } alert)
        {
            Notify(group, alert.Code, alert.Detail);
        }
    }

    private async Task<bool> AcceptedAsync(string group, StateRecord state, InstanceGateDecision decision, bool bound)
    {
        ReportLeftovers(group, decision, bound);
        if (Accepts(decision, bound))
        {
            // Only the bound decision tells: a start that stops at the claim would repeat it for a move that never starts.
            foreach (var cache in bound ? decision.RefillAccepted : [])
            {
                Notify(group, RefillAcceptedAlert, cache);
            }

            return true;
        }

        var detail = decision.Failures.Count == 0 ? InstanceGatesUnavailable : string.Join(',', decision.Failures);
        await RecordGateAsync(group, state, GateAlert(decision), detail).ConfigureAwait(false);
        return false;
    }
}
