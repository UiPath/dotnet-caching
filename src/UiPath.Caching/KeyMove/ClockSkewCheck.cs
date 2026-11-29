using System.Net;

namespace UiPath.Caching.KeyMove;

/// <summary>Reads the clock of every connected server each round and alerts once when one is past the bound or cannot be read, and again after <see cref="ClearRounds"/> clean rounds; it changes nothing else.</summary>
internal sealed class ClockSkewCheck(TimeSpan bound, TimeSpan readTimeout, TimeProvider time, Action<string, string> alert)
{
    public const int ClearRounds = 2;

    private readonly PendingReads _reads = new();
    private bool _alerted;
    private int _cleanRounds;

    /// <returns>The endpoints of the servers the client has connected, replicas included.</returns>
    public static List<EndPoint> Connected(IEnumerable<IServer> servers) => [.. servers.Where(server => server.IsConnected).Select(server => server.EndPoint)];

    /// <summary>Runs one round at a time: reads every server at once, all under one read timeout.</summary>
    public async Task RunAsync(IReadOnlyList<EndPoint> servers, Func<EndPoint, CancellationToken, Task<ClockReading?>> read, CancellationToken cancellationToken)
    {
        if (servers.Count == 0)
        {
            return;
        }

        using var timeout = new CancellationTokenSource(readTimeout, time);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeout.Token);
        var reads = new Task<string?>[servers.Count];
        for (var i = 0; i < reads.Length; i++)
        {
            reads[i] = ProblemAsync(servers[i], read, linked.Token, cancellationToken);
        }

        var problems = (await Task.WhenAll(reads).ConfigureAwait(false)).OfType<string>().ToArray();
        Record(problems.Length == 0 ? null : string.Join("; ", problems));
    }

    /// <summary>A round that could not run at all counts as a round with a problem.</summary>
    public void Fail(string reason) => Record(reason);

    // A read that fails or runs past the timeout gives nothing, and so does a server whose previous read is still out; only the caller's own cancellation ends the round.
    private async Task<string?> ProblemAsync(EndPoint server, Func<EndPoint, CancellationToken, Task<ClockReading?>> read, CancellationToken roundToken, CancellationToken cancellationToken)
    {
        ClockReading? reading = null;
        try
        {
            if (_reads.TryStart(server, () => read(server, roundToken)) is { } pending)
            {
                reading = await pending.WaitAsync(roundToken).ConfigureAwait(false);
            }
        }
        catch (Exception)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
        }

        if (reading is not { } measured)
        {
            return $"{server}: its clock could not be read";
        }

        return measured.Exceeds(bound)
            ? $"{server}: its clock is {measured.Offset.TotalSeconds:0.###}s from this node's, within {measured.Uncertainty.TotalSeconds:0.###}s, past the {bound.TotalSeconds:0.###}s bound"
            : null;
    }

    private void Record(string? problem)
    {
        if (problem is not null)
        {
            _cleanRounds = 0;
            if (!_alerted)
            {
                _alerted = true;
                alert("clock_skew", problem);
            }
        }
        else if (_alerted && ++_cleanRounds >= ClearRounds)
        {
            _alerted = false;
            alert("clock_skew_cleared", "every server clock is read and within the bound again");
        }
    }
}