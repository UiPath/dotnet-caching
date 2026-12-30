namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The gate check of a transition that is already pending. The writes of its group wait meanwhile, so the scans the check lacks are waited for here, not until the next step.</summary>
internal sealed class PendingRecheck(InstanceMoveGateInput gate, StageDriverOptions options, TimeProvider time)
{
    // A copy can need a scan of the source, one of the destination, and the source again once its scan is too old.
    private const int Rounds = 4;

    /// <summary>Whether all the decision lacks are inventory scans that have not ended.</summary>
    public static bool LacksOnlyScans(InstanceGateDecision decision) =>
        decision.Failures.Count > 0 && decision.Failures.All(failure => failure.Reason == InstanceInventoryCache.Pending);

    /// <summary>Whether another attempt can do without a change of the fleet or the servers: a scan ends, and evidence with too little life left is read again.</summary>
    public static bool ComesByItself(IReadOnlyList<GateFailure> failures) =>
        failures.Count > 0 && failures.All(failure => failure.Reason is InstanceInventoryCache.Pending or InstanceMoveGates.EvidenceExpired);

    /// <summary>Waits until the scans end or the time is over; what a failed scan found is for the read that follows.</summary>
    public static async Task<bool> EndAsync(Task scans, TimeSpan limit, TimeProvider time, CancellationToken cancellationToken)
    {
        try
        {
            await Settled().WaitAsync(limit, time, cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch (TimeoutException)
        {
            return false;
        }

        async Task Settled() => await scans.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
    }

    /// <summary>Samples both node lists and the close flags in them for the gate, while the leader waits for a scan. When two reads of a node list are further apart than an advert lives, nothing shows that a node stayed in between, and its view counts as changed.</summary>
    public static Task ObserveViewsAsync(InstanceMoveGateInput gate, string group, CancellationToken cancellationToken) =>
        Task.WhenAll(
            gate.Source.ObserveCloseFlags?.Invoke(group, cancellationToken) ?? Task.CompletedTask,
            gate.Destination.ObserveCloseFlags?.Invoke(group, cancellationToken) ?? Task.CompletedTask);

    /// <summary>What <paramref name="recheck"/> decides, asked again once the scans it lacked have ended. A scan that takes longer than a step is left to the next step.</summary>
    public async Task<InstanceGateDecision> RunAsync(
        Func<string, StateRecord, CancellationToken, Task<InstanceGateDecision>> recheck, string group, StateRecord pending, CancellationToken cancellationToken)
    {
        await ObserveViewsAsync(gate, group, cancellationToken).ConfigureAwait(false);
        var decision = await recheck(group, pending, cancellationToken).ConfigureAwait(false);
        var left = options.StepInterval;
        for (var round = 1; round < Rounds && LacksOnlyScans(decision); round++)
        {
            var began = time.GetTimestamp();
            if (!await ScansEndedAsync(group, left, cancellationToken).ConfigureAwait(false))
            {
                return decision;
            }

            left -= time.GetElapsedTime(began);
            decision = await recheck(group, pending, cancellationToken).ConfigureAwait(false);
        }

        return decision;
    }

    private static Task Flight(InstanceMoveGateSide side) => side.InventoryFlight?.Invoke() ?? Task.CompletedTask;

    private async Task<bool> ScansEndedAsync(string group, TimeSpan limit, CancellationToken cancellationToken)
    {
        var scans = Task.WhenAll(Flight(gate.Source), Flight(gate.Destination));
        var period = options.AdvertFresh / 3;

        // The reads count as well, since the writes of the group wait however slowly a node list answers. One that is still out at the end is given up.
        using var reading = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var began = time.GetTimestamp();
        while (Left() is var wait && wait > TimeSpan.Zero)
        {
            if (await EndAsync(scans, wait < period ? wait : period, time, cancellationToken).ConfigureAwait(false))
            {
                return true;
            }

            if (Left() is var rest && rest > TimeSpan.Zero && !await EndAsync(ObserveViewsAsync(gate, group, reading.Token), rest, time, cancellationToken).ConfigureAwait(false))
            {
                await reading.CancelAsync().ConfigureAwait(false);
            }
        }

        return scans.IsCompleted;

        TimeSpan Left() => limit - time.GetElapsedTime(began);
    }
}
