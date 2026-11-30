namespace UiPath.Caching.Tests;

/// <summary>The bounds an anchored judgment hands on count from the judgment on the monotonic clock, so no reading of the UTC clock lifts them past the key's own end.</summary>
public class ObservedBoundsTests
{
    private static readonly TimeSpan Ttl = TimeSpan.FromSeconds(120);
    private static readonly TimeSpan Window = TimeSpan.FromSeconds(60);

    public static TheoryData<int, int, int> Judgments()
    {
        var data = new TheoryData<int, int, int>();
        foreach (var utcStep in new[] { 0, 3600, -3600 })
        {
            foreach (var elapsed in new[] { 0, 5 })
            {
                foreach (var frameAhead in new[] { 86400, 1 })
                {
                    data.Add(utcStep, elapsed, frameAhead);
                }
            }
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(Judgments))]
    public void The_bounds_never_pass_the_send_plus_the_ttl(int utcStepSeconds, int elapsedSeconds, int frameAheadSeconds)
    {
        var clock = new ManualTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        var sentAt = clock.GetTimestamp();
        var frameExpiration = clock.GetUtcNow().AddSeconds(frameAheadSeconds);
        clock.Advance(TimeSpan.FromSeconds(elapsedSeconds));
        clock.StepUtc(TimeSpan.FromSeconds(utcStepSeconds));

        var observed = Judge(clock, Ttl - TimeSpan.FromSeconds(elapsedSeconds), Window, frameExpiration);

        var send = clock.TimestampFrequency;
        observed.FreshUntil.Should().BeLessThanOrEqualTo(sentAt + (long)((Ttl - Window).TotalSeconds * send));
        observed.KeptUntil.Should().BeLessThanOrEqualTo(sentAt + (long)(Ttl.TotalSeconds * send));
        (observed.KeptUntil - observed.FreshUntil).Should().Be((long)(Window.TotalSeconds * send));
    }

    [Fact]
    public void Zero_is_a_valid_kept_bound()
    {
        var clock = new ManualTimeProvider();
        clock.Advance(-TimeSpan.FromSeconds(61));

        var observed = ObservedBounds.From(clock, clock.GetTimestamp(), TimeSpan.FromSeconds(1), Window);

        observed.FreshUntil.Should().Be(-Window.Ticks);
        observed.KeptUntil.Should().Be(0);
        observed.IsSet.Should().BeTrue();
        default(ObservedBounds).IsSet.Should().BeFalse();
    }

    [Fact]
    public void An_expired_frame_inside_its_window_is_aged_by_its_ttl_at_least()
    {
        var clock = new ManualTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        var ttl = TimeSpan.FromSeconds(20);
        var window = TimeSpan.FromSeconds(60);
        var frameExpiration = clock.GetUtcNow().AddSeconds(10);
        clock.StepUtc(TimeSpan.FromHours(-1));

        var observed = Judge(clock, ttl, window, frameExpiration);

        observed.Age(clock, clock.GetTimestamp()).Should().BeGreaterThanOrEqualTo(TimeSpan.FromSeconds(40));
    }

    /// <summary>The judgment of <c>RedisCache.JudgeFrame</c>: the key's deadline is the UTC reading plus the life left, and the logical expiration is the frame's own, held under the deadline less the window.</summary>
    private static ObservedBounds Judge(TimeProvider clock, TimeSpan remaining, TimeSpan window, DateTimeOffset frameExpiration)
    {
        var judgedAt = clock.GetTimestamp();
        var now = clock.GetUtcNow();
        var deadline = now + remaining;
        var logical = new DateTimeOffset(Math.Min(frameExpiration.UtcTicks, Math.Max(0, deadline.UtcTicks - window.Ticks)), TimeSpan.Zero);
        return ObservedBounds.From(clock, judgedAt, logical - now, window);
    }
}
