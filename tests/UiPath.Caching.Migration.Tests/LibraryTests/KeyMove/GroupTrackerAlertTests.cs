using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed class GroupTrackerAlertTests
{
    private readonly ManualTimeProvider _time = new(DateTimeOffset.UnixEpoch);

    [Fact]
    public void An_alert_is_new_once_until_it_clears_and_comes_back()
    {
        var tracker = new GroupTracker(new GroupRegistration("g", false, true), _time);

        tracker.TakeNewAlerts(["a", "b"]).Should().Equal("a", "b");
        tracker.TakeNewAlerts(["b", "c"]).Should().Equal("c");
        tracker.TakeNewAlerts([]).Should().BeEmpty();
        tracker.TakeNewAlerts(["a"]).Should().Equal("a");
    }

    [Fact]
    public void Two_steps_that_see_the_same_alerts_at_once_report_each_code_to_one_of_them()
    {
        var tracker = new GroupTracker(new GroupRegistration("g", false, true), _time);
        var reported = new System.Collections.Concurrent.ConcurrentBag<string>();
        using var barrier = new Barrier(8);

        Parallel.For(0, 8, new ParallelOptions { MaxDegreeOfParallelism = 8 }, _ =>
        {
            barrier.SignalAndWait();
            foreach (var code in tracker.TakeNewAlerts(["a", "b", "c"]))
            {
                reported.Add(code);
            }
        });

        reported.OrderBy(code => code).Should().Equal("a", "b", "c");
    }
}
