namespace UiPath.Caching.Migration.KeyMove;

/// <summary>One background loop per group, started together and stopped together.</summary>
internal sealed class GroupLoops
{
    private CancellationTokenSource? _stop;
    private Task[] _loops = [];

    public void Start(IEnumerable<string> groups, Func<string, CancellationToken, Task> run, string alreadyRunning, CancellationToken cancellationToken)
    {
        if (_stop is not null)
        {
            throw new InvalidOperationException(alreadyRunning);
        }

        // The groups and the token are taken now: a caller that changes its collection or stops this later must not reach into the loops.
        var snapshot = groups.Distinct(StringComparer.Ordinal).ToArray();
        var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        _stop = stop;
        _loops = [.. snapshot.Select(g => Task.Run(() => run(g, stop.Token), CancellationToken.None))];
    }

    public async Task StopAsync()
    {
        if (_stop is null)
        {
            return;
        }

        await _stop.CancelAsync().ConfigureAwait(false);
        await Task.WhenAll(_loops).ConfigureAwait(false);
        _stop.Dispose();
        _stop = null;
    }
}
