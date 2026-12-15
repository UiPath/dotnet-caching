using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The plan of a managed write while its group's state settles, or after the server refused it under an identity the node did not know; one per client.</summary>
internal sealed class WritePlanWaits(IKeyMovePlane plane, string group, TimeProvider clock, TimeSpan poll, Func<KeyMovePlan> writePlan)
{
    /// <summary>A write that waits for a new snapshot does so up to the time the rules left, then it is closed.</summary>
    public ValueTask<KeyMovePlan> SettleAsync(KeyMovePlan plan, CancellationToken cancellationToken) =>
        plan.Mode == KeyMoveMode.Wait ? WaitAsync(plan, false, cancellationToken) : ValueTask.FromResult(plan);

    /// <summary>A unit the gate refused leaves it before the state is read, so it does not hold back the node's ack.</summary>
    public async ValueTask<KeyMovePlan?> NextAsync(AdmittedUnit unit, CancellationToken cancellationToken)
    {
        if (!unit.Refused)
        {
            return writePlan();
        }

        unit.Dispose();
        return await CaughtUpAsync((unit.Ep, unit.Id), cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Null when the node, having read the state, still acts under the refused identity.</summary>
    public async ValueTask<KeyMovePlan?> CaughtUpAsync((long Ep, string Id) refused, CancellationToken cancellationToken)
    {
        await plane.CatchUpAsync(group, TimeSpan.Zero, cancellationToken).ConfigureAwait(false);
        var plan = writePlan();
        if (plan.Mode == KeyMoveMode.Wait)
        {
            plan = await WaitAsync(plan, true, cancellationToken).ConfigureAwait(false);
        }

        return plan.Mode != KeyMoveMode.Unavailable && plan.Act is { } act && act.Ep == refused.Ep && act.Id == refused.Id ? null : plan;
    }

    // A write the server refused reads the state at each poll while it waits.
    private async ValueTask<KeyMovePlan> WaitAsync(KeyMovePlan plan, bool caughtUp, CancellationToken cancellationToken)
    {
        var until = clock.GetTimestamp() + (long)((plan.Rules.WriteWait ?? TimeSpan.Zero).TotalSeconds * clock.TimestampFrequency);
        while (plan.Mode == KeyMoveMode.Wait && clock.GetTimestamp() < until)
        {
            await Task.Delay(poll, clock, cancellationToken).ConfigureAwait(false);
            if (caughtUp)
            {
                await plane.CatchUpAsync(group, poll, cancellationToken).ConfigureAwait(false);
            }

            plan = writePlan();
        }

        return plan.Mode == KeyMoveMode.Wait ? plan with { Mode = KeyMoveMode.Unavailable } : plan;
    }
}
