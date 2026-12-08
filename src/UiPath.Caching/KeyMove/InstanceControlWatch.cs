using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>Samples the control records of a group on both instances, and says whether they agree on one move.</summary>
/// <param name="interval">The time between two samples; a sample counts as current for three of them.</param>
internal sealed class InstanceControlWatch(string group, IInstanceStateReader reader, TimeProvider time, TimeSpan interval)
{
    private const int CurrentIntervals = 3;

    private volatile Agreement? _agreement;

    /// <summary>True when the latest sample found both instances' records durable and equal in identity, state, direction and nPop; false before the first sample, after a failed or disagreeing one, and once it is too old.</summary>
    public bool Agrees(string id) =>
        _agreement is { } seen && seen.Id == id && time.GetElapsedTime(seen.At) < interval * CurrentIntervals;

    public async Task SampleAsync(CancellationToken cancellationToken)
    {
        try
        {
            var source = reader.ProbeSourceAsync(group, cancellationToken);
            var destination = reader.SampleDestinationAsync(group, cancellationToken);
            await Task.WhenAll(source, destination).ConfigureAwait(false);
            _agreement = Match(await source.ConfigureAwait(false), await destination.ConfigureAwait(false));
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            _agreement = null;
        }
    }

    public async Task RunAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            await SampleAsync(cancellationToken).ConfigureAwait(false);
            await Task.Delay(interval, time, cancellationToken).ConfigureAwait(false);
        }
    }

    private static bool Same(ControlSample a, ControlSample b) =>
        a.Id == b.Id && a.State == b.State && a.Direction == b.Direction && a.NPop == b.NPop && a.Durable && b.Durable && !b.Conflicting;

    private Agreement? Match(ControlSample? source, ControlSample? destination) =>
        source is not null && destination is not null && Same(source, destination) ? new Agreement(destination.Id, time.GetTimestamp()) : null;

    private sealed record Agreement(string Id, long At);
}
