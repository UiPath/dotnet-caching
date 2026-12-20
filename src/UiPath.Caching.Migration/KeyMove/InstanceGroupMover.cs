namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The leader's mover and sweeper of one instance group, one step at a time; a node that stops leading drops the pass.</summary>
internal sealed class InstanceGroupMover(string group, Func<(InstanceMover Mover, InstanceSweeper Sweeper)> build, Action<string, string>? report = null) : IDisposable
{
    internal const string FailedAlert = "instance_mover_failed";
    internal const string FailedWait = "failed";

    private readonly SemaphoreSlim _gate = new(1, 1);
    private (InstanceMover Mover, InstanceSweeper Sweeper) _parts = build();
    private bool _reset;
    private bool _failing;

    public InstanceDrainCertificate? Certificate => _parts.Mover.Certificate;

    public string ScanPlan => _parts.Mover.ScanPlan;

    /// <summary>Whether the next step goes on without a poll: after a scanned page, or a pass that ended clean, counted and moved keys.</summary>
    public static bool GoesOnAtOnce(InstanceMoverStep? step) =>
        step is { Kind: InstanceMoverStepKind.Moving } or { Kind: InstanceMoverStepKind.PassEnded, Ended: { Counted: true, Failed: 0, Moved: > 0 } };

    /// <summary>Runs one step while this node leads the group; null when it does not, after the pass and its certificate were dropped once.</summary>
    public async Task<InstanceMoverStep?> StepAsync(bool leads, CancellationToken cancellationToken)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (!leads)
            {
                if (!_reset)
                {
                    _parts.Mover.Reset();
                    _reset = true;
                }

                return null;
            }

            _reset = false;
            return await RunAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>Steps the group until cancelled: a page, or a pass that moved keys, goes on at once; any other step waits one poll.</summary>
    public async Task LoopAsync(Func<bool> leads, TimeSpan poll, TimeProvider time, CancellationToken cancellationToken)
    {
        try
        {
            while (true)
            {
                if (!GoesOnAtOnce(await StepAsync(leads(), cancellationToken).ConfigureAwait(false)))
                {
                    await Task.Delay(poll, time, cancellationToken).ConfigureAwait(false);
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Stopped.
        }
    }

    /// <summary>The allowed keys the move's record holds now; null when it is missing or differs between the servers.</summary>
    public Task<InstanceAllowedKeys?> ReadAllowedAsync(CancellationToken cancellationToken) => _parts.Mover.ReadAllowedAsync(cancellationToken);

    public void Dispose() => _gate.Dispose();

    // The mover handles Redis and timeout errors itself; anything else, such as a disposed connection under the step, gets a new mover.
    // The alert is raised once per run of failed steps.
    private async Task<InstanceMoverStep> RunAsync(CancellationToken cancellationToken)
    {
        try
        {
            var step = await _parts.Sweeper.RunOnceAsync(cancellationToken).ConfigureAwait(false);
            _failing = false;
            return step;
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            if (!_failing)
            {
                report?.Invoke(FailedAlert, $"{group}:{ex.GetType().Name}");
                _failing = true;
            }

            _parts = build();
            return InstanceMoverStep.Waiting(FailedWait);
        }
    }
}
