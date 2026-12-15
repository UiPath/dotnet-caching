using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed class IntervalScanPaceTests
{
    [Fact]
    public async Task Each_wait_lasts_the_interval_on_the_clock_it_was_given()
    {
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var pace = new IntervalScanPace(TimeSpan.FromMilliseconds(50), time);

        var first = pace.WaitAsync(TestContext.Current.CancellationToken);
        time.Advance(TimeSpan.FromMilliseconds(49));
        first.IsCompleted.Should().BeFalse("the interval has not passed");
        time.Advance(TimeSpan.FromMilliseconds(1));
        await first;

        var second = pace.WaitAsync(TestContext.Current.CancellationToken);
        second.IsCompleted.Should().BeFalse("every page waits the full interval");
        time.Advance(TimeSpan.FromMilliseconds(50));
        await second;
    }
}
