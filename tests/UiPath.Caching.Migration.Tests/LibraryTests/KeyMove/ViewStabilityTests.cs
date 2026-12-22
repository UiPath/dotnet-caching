using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The stability of a view counts from the last change in membership or freshness; with continuity it also restarts when an advert lapsed between two samples that both look fresh.
public sealed class ViewStabilityTests
{
    private const string Group = "g";
    private static readonly TimeSpan Fresh = TimeSpan.FromSeconds(120);

    [Theory]
    [InlineData(false, 119, 0.5, 2, false)]
    [InlineData(true, 119, 0.5, 2, true)]
    [InlineData(true, 10, 0.5, 2, false)]
    [InlineData(true, 0, 0, 200, true)]
    public void An_advert_that_lapsed_between_two_fresh_samples_restarts_a_view_that_asks_for_continuity(bool continuous, double firstAge, double secondAge, double gap, bool restarted)
    {
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var stability = new ViewStability(time, continuous);
        stability.Observe(Group, [Advert(firstAge)], Fresh);
        time.Advance(TimeSpan.FromSeconds(gap));

        var stable = stability.Observe(Group, [Advert(secondAge)], Fresh);

        stable.Should().Be(restarted ? TimeSpan.Zero : TimeSpan.FromSeconds(gap));
    }

    [Theory]
    [InlineData(1000, 31_000, false)]
    [InlineData(31_000, 1000, true)]
    [InlineData(1000, 130_000, true)]
    public void Publication_stamps_that_run_back_or_apart_by_more_than_the_lifetime_restart_a_view_that_asks_for_continuity(long first, long second, bool restarted)
    {
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var stability = new ViewStability(time, continuous: true);
        stability.Observe(Group, [Advert(0, first)], Fresh);
        time.Advance(TimeSpan.FromSeconds(30));

        var stable = stability.Observe(Group, [Advert(0, second)], Fresh);

        stable.Should().Be(restarted ? TimeSpan.Zero : TimeSpan.FromSeconds(30));
    }

    [Fact]
    public void A_joining_node_restarts_the_view_whether_or_not_it_asks_for_continuity()
    {
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var stability = new ViewStability(time);
        stability.Observe(Group, [Advert(0)], Fresh);
        time.Advance(TimeSpan.FromSeconds(10));

        stability.Observe(Group, [Advert(0), Advert(0) with { Node = "b" }], Fresh).Should().Be(TimeSpan.Zero);
    }

    private static NodeAdvert Advert(double age, long? published = null) => new("a", TimeSpan.FromSeconds(age), [], published);
}