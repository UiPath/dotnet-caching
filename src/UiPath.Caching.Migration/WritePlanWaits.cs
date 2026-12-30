using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The plan of a managed write while its group's state settles, or after the server refused it under an identity the node did not know; one per client.</summary>
internal sealed class WritePlanWaits(IKeyMovePlane plane, string group, TimeProvider clock, TimeSpan poll, Func<KeyMovePlan> writePlan)
{
    // The enable that deletes the record of a finished move writes its own right after. One that stopped in between is repeated by its caller.
    private static readonly TimeSpan RecordWait = TimeSpan.FromSeconds(2);

    /// <summary>The scripts of the client check the control record after the sweep too, so it needs the identity that is there.</summary>
    public bool ChecksRecordAfterSweep { get; init; }

    /// <summary>A write that waits for a new snapshot does so up to the time the rules left, then it is closed.</summary>
    public ValueTask<KeyMovePlan> SettleAsync(KeyMovePlan plan, CancellationToken cancellationToken) =>
        plan.Mode == KeyMoveMode.Wait ? WaitAsync(plan, false, cancellationToken) : ValueTask.FromResult(plan);

    /// <summary>A unit the gate refused leaves it before the state is read, so it does not hold back the node's ack.</summary>
    public async ValueTask<KeyMovePlan?> NextAsync(AdmittedUnit unit, string standardKey, CancellationToken cancellationToken)
    {
        if (!unit.Refused)
        {
            return writePlan();
        }

        unit.Dispose();
        return await CaughtUpAsync((unit.Ep, unit.Id), standardKey, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Null when the node, having read the state, still acts under the refused identity, unless the instance move of the group took over the records of the finished move.</summary>
    public async ValueTask<KeyMovePlan?> CaughtUpAsync((long Ep, string Id) refused, string standardKey, CancellationToken cancellationToken)
    {
        await plane.CatchUpAsync(group, TimeSpan.Zero, cancellationToken).ConfigureAwait(false);
        var plan = writePlan();
        if (plan.Mode == KeyMoveMode.Wait)
        {
            plan = await WaitAsync(plan, true, cancellationToken).ConfigureAwait(false);
        }

        if (plan.Mode == KeyMoveMode.Unavailable || plan.Act is not { } act || act.Ep != refused.Ep || act.Id != refused.Id)
        {
            return plan;
        }

        return KeyMovePlanning.RunsOnStandardCopy(plan) && await SuccessorIdAsync(standardKey, cancellationToken).ConfigureAwait(false) is { } id ? plan with { RecordId = id } : null;
    }

    /// <summary>The identity that replaced the one of a move that is done and swept, while the instance move that wrote it has not started; it does not start while this node is listed. Null when another move holds the record.</summary>
    public async ValueTask<string?> SuccessorIdAsync(string standardKey, CancellationToken cancellationToken)
    {
        var until = clock.GetTimestamp() + (long)(RecordWait.TotalSeconds * clock.TimestampFrequency);
        while (plane.Data is { } data && data.IsConnected() && !cancellationToken.IsCancellationRequested)
        {
            var record = await ReadRecordAsync(data, standardKey).ConfigureAwait(false);
            if (cancellationToken.IsCancellationRequested)
            {
                return null;
            }

            // An abandon of the finished key move also leaves its record off, but with the stage it left.
            if (record is not { Id: null })
            {
                return record is { State: KeyMoveStates.Off, Previous: KeyMoveStates.Off } ? record.Value.Id : null;
            }

            if (!ChecksRecordAfterSweep)
            {
                return string.Empty;
            }

            if (clock.GetTimestamp() >= until)
            {
                return null;
            }

            await Task.Delay(poll, clock, CancellationToken.None).ConfigureAwait(false);
        }

        return null;
    }

    // Null when it cannot be read.
    private async ValueTask<(string? Id, string? State, string? Previous)?> ReadRecordAsync(KeyMoveData data, string standardKey)
    {
        try
        {
            return await data.Scripts.ReadRecordHeadAsync(data.Names.ControlFor(group, standardKey)).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return null;
        }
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
