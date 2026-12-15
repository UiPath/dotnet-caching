using System.Collections.Concurrent;
using System.Reflection;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public class ThrottledAlertsTests
{
    [Fact]
    public void The_same_alert_passes_once_per_period_and_a_different_one_passes_at_once()
    {
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var seen = new List<string>();
        var throttle = new ThrottledAlerts(a => seen.Add(a.Detail), time, TimeSpan.FromSeconds(2));
        var one = Alert("key-1");

        throttle.Raise(one);
        throttle.Raise(one);
        throttle.Raise(Alert("key-2"));
        time.Advance(TimeSpan.FromSeconds(1));
        throttle.Raise(one);
        time.Advance(TimeSpan.FromSeconds(2));
        throttle.Raise(one);

        seen.Should().Equal("key-1", "key-2", "key-1");
    }

    [Fact]
    public async Task Concurrent_units_raise_one_missing_target_alert_per_cache_in_each_period()
    {
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        var period = TimeSpan.FromSeconds(1);
        var seen = 0;
        var throttle = new ThrottledAlerts(Deliver, time, period);
        var alert = new KeyMoveAlert("group", "mover_no_target", "cache");
        throttle.Raise(alert);
        time.Advance(period);

        var first = Task.Run(() => throttle.Raise(alert), TestContext.Current.CancellationToken);
        try
        {
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
            throttle.Raise(alert);
        }
        finally
        {
            release.Set();
        }

        await first;
        throttle.Raise(alert);
        seen.Should().Be(2);

        void Deliver(KeyMoveAlert _)
        {
            if (Interlocked.Increment(ref seen) == 2)
            {
                entered.SetResult();
                release.Wait(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
            }
        }
    }

    [Fact]
    public void Alerts_that_repeat_per_key_pass_once_per_scope_with_the_count_left_out_and_build_the_detail_only_when_sent()
    {
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var seen = new List<string>();
        var built = 0;
        var throttle = new ThrottledAlerts(a => seen.Add(a.Detail), time, TimeSpan.FromSeconds(2));

        KeyMoveAlert Scoped(string scope, string key) => new("g1", "blocked", scope, () =>
        {
            built++;
            return $"key {key}";
        });

        throttle.Raise(Scoped("cache-a", "k1"));
        throttle.Raise(Scoped("cache-a", "k2"));
        throttle.Raise(Scoped("cache-a", "k3"));
        throttle.Raise(Scoped("cache-b", "k4"));
        time.Advance(TimeSpan.FromSeconds(2));
        throttle.Raise(Scoped("cache-a", "k5"));

        seen.Should().Equal("key k1", "key k4", "key k5 2 more since the last alert.");
        built.Should().Be(3, "a suppressed alert never builds its detail");
    }

    [Fact]
    public void Without_a_handler_nothing_is_kept()
    {
        var throttle = new ThrottledAlerts(null, new ManualTimeProvider(DateTimeOffset.UnixEpoch), TimeSpan.FromSeconds(2));

        var act = () => throttle.Raise(Alert("k"));

        act.Should().NotThrow();
        var sent = (ConcurrentDictionary<(string Group, string Code, string Detail), long>)typeof(ThrottledAlerts)
            .GetField("_sent", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(throttle)!;
        sent.Should().BeEmpty();
    }

    [Fact]
    public void A_failed_delivery_does_not_start_the_throttle_window()
    {
        var calls = 0;
        var throttle = new ThrottledAlerts(Deliver, new ManualTimeProvider(DateTimeOffset.UnixEpoch), TimeSpan.FromMinutes(1));

        var alert = Alert("key");
        Assert.Throws<InvalidOperationException>(() => throttle.Raise(alert));
        throttle.Raise(alert);
        throttle.Raise(alert);
        calls.Should().Be(2);

        void Deliver(KeyMoveAlert _)
        {
            if (++calls == 1)
            {
                throw new InvalidOperationException();
            }
        }
    }

    private static KeyMoveAlert Alert(string detail) => new("g1", "ambiguous_ownership", detail);
}
