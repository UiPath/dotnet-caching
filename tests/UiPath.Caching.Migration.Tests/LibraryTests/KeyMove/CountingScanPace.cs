using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// A pace that never waits and counts the pages it was asked about.
internal sealed class CountingScanPace : IScanPace
{
    private int _calls;

    public int Calls => Volatile.Read(ref _calls);

    public ValueTask WaitAsync(CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref _calls);
        return ValueTask.CompletedTask;
    }
}
