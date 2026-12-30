namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Moves the gate to the identity the snapshot shows durable, and acknowledges it once every unit of an older identity completed or was re-admitted.</summary>
internal sealed class AckCoordinator(GroupStateMonitor monitor, EpochGate gate, StageDriverOptions options, TimeProvider time, Func<string, ActedState, bool>? beforeAck = null, Action<string, long>? noMoveRecords = null)
{
    public bool Tick(string group)
    {
        if (monitor.KnowsNoState(group))
        {
            // No switch of the gate for a pending state: without its identity the gate admits no unit under it.
            monitor.UnderLatest(group, (_, _) =>
            {
                monitor.Await(group, id => gate.SettledBefore(group, id));
                return false;
            });
        }

        var (rules, _) = monitor.RulesAndReadFor(group);
        if (rules.Acting is not { } acting)
        {
            if (rules.NoMoveRecords)
            {
                // Decided on the latest snapshot at the moment it is applied, with no read able to land between.
                monitor.UnderLatest(group, (latest, reads) =>
                {
                    if (latest is { Acting: null, NoMoveRecords: true })
                    {
                        noMoveRecords?.Invoke(group, reads);
                    }

                    return false;
                });
            }

            return false;
        }

        gate.Switch(group, acting.Ep, acting.Id);
        return gate.OlderUnits(group) == 0 && monitor.UnderLatest(group, (latest, reads) =>
            latest.Acting is { } now
            && now.Ep == acting.Ep
            && now.Id == acting.Id
            && (beforeAck?.Invoke(group, now with { Reads = reads }) ?? true)
            && monitor.Acknowledge(group, now.Ep, now.Id));
    }

    public async Task RunAsync(IReadOnlyList<string> groups, CancellationToken cancellationToken)
    {
        try
        {
            while (true)
            {
                foreach (var group in groups)
                {
                    Tick(group);
                }

                await Task.Delay(options.AckInterval, time, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            // Cancellation ends this background loop.
        }
    }
}
