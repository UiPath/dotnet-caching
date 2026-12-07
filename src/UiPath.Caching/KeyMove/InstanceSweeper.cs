using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>
/// The final-stage delete of an instance move: the mover's passes sweep L on the source, and a drained sweep stores <c>lswept</c> on the destination,
/// only after every effect on either instance, the sweep's deletes included, is witnessed on the other and none is rolled. There is no override.
/// </summary>
/// <remarks>
/// A later rollback of the source shows as rolled, because the destination holds the witness of every delete. A destination failover that loses
/// <c>lswept</c> reopens the sweep state: the mover sweeps again, finds nothing, and the sweeper stores it again. The host runs one step at a time.
/// </remarks>
internal sealed class InstanceSweeper(
    string group,
    InstanceMover mover,
    InstanceWitness witness,
    IGenerationSource generations,
    Func<CancellationToken, Task<StateRecord?>> readState,
    InstanceSweepStore store)
{
    internal const string UnverifiedAlert = "instance_sweep_unverified";
    internal const string SweptAlert = "instance_sweep_stored";
    internal const string StaleWait = "certificate_stale";
    internal const string UnverifiedWait = "unverified";
    internal const string NotStoredWait = "not_stored";

    /// <summary>Runs one mover step; a drained sweep is verified and stored.</summary>
    public async Task<InstanceMoverStep> RunOnceAsync(CancellationToken cancellationToken)
    {
        var step = await mover.RunOnceAsync(cancellationToken).ConfigureAwait(false);
        if (step is not { Kind: InstanceMoverStepKind.Drained, Certificate: { } certificate })
        {
            return step;
        }

        try
        {
            return await StoreAsync(step, certificate, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return InstanceMoverStep.Waiting(InstanceMover.UnavailableWait);
        }
    }

    // The next confirming pass has already started, so a wait here is retried at the next drained step.
    private async Task<InstanceMoverStep> StoreAsync(InstanceMoverStep drained, InstanceDrainCertificate certificate, CancellationToken cancellationToken)
    {
        // A drained copy is the drain gate's, not the sweeper's.
        var state = await readState(cancellationToken).ConfigureAwait(false);
        if (state is null || !InstanceWitness.IsSweepState(state))
        {
            return drained;
        }

        if (state.HoldOp.Length != 0 || state.HoldAuto.Length != 0)
        {
            return InstanceMoverStep.Waiting(InstanceMover.HeldWait);
        }

        if (await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) is not { } now || !certificate.IsCurrent(state, now, mover.ScanPlan))
        {
            return InstanceMoverStep.Waiting(StaleWait);
        }

        // The leader's witness pass: each side's tokens are written into the other's witness set, a roll refuses, and the pass ends only with every
        // token witnessed and on the generations it began with. A destination that lost the witness of a delete is witnessed again here.
        if (!await witness.SettleAsync(group, state.Id, store.HoldsLease, cancellationToken).ConfigureAwait(false))
        {
            store.Report?.Invoke(UnverifiedAlert, group);
            return InstanceMoverStep.Waiting(UnverifiedWait);
        }

        // The write checks the holds again, so a hold set during the settle pass stops lswept.
        var stored = await store.Scripts.StoreSweptAsync(store.State, state.Id, store.Fence).ConfigureAwait(false);
        if (stored != MoveScripts.Written)
        {
            return InstanceMoverStep.Waiting(stored == MoveScripts.StateHeld ? InstanceMover.HeldWait : NotStoredWait);
        }

        store.Report?.Invoke(SweptAlert, group);
        return new InstanceMoverStep(InstanceMoverStepKind.Swept, Certificate: certificate);
    }
}
