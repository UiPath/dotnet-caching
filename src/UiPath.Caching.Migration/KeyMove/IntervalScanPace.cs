namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Waits the same interval before every page that continues a cursor, whatever the health of the servers.</summary>
internal sealed class IntervalScanPace(TimeSpan interval, TimeProvider time) : IScanPace
{
    public TimeSpan Interval => interval;

    public ValueTask WaitAsync(CancellationToken cancellationToken) => new(Task.Delay(interval, time, cancellationToken));
}
