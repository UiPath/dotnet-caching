using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests;

public sealed class InjectedClockTests
{
    private readonly ManualTimeProvider _clock = new(DateTimeOffset.UnixEpoch);

    [Fact]
    public void The_local_tier_expires_an_entry_when_the_injected_clock_passes_its_deadline()
    {
        using var tier = new LocalTier(_clock);
        var epoch = new CacheEpoch();
        var key = new LocalKey("c", "k");
        tier.TryFill(key, tier.Capture(key, epoch), epoch, new Item("v"), _clock.GetUtcNow().AddMinutes(1)).Should().BeTrue();

        _clock.Advance(TimeSpan.FromSeconds(59));
        tier.TryGet(key, epoch, out _).Should().BeTrue();

        _clock.Advance(TimeSpan.FromSeconds(2));
        tier.TryGet(key, epoch, out _).Should().BeFalse();
    }

    [Fact]
    public void Latency_samples_age_on_the_monotonic_clock_and_not_on_a_wall_clock_that_jumps()
    {
        var latency = new MoverLatency(_clock);
        var window = TimeSpan.FromMinutes(1);
        for (var i = 0; i < MoverLatency.MinSamples; i++)
        {
            latency.Record(TimeSpan.FromMilliseconds(5));
        }

        _clock.JumpWall(TimeSpan.FromDays(1));
        latency.P99(window).Should().Be(TimeSpan.FromMilliseconds(5));

        _clock.Advance(window + TimeSpan.FromSeconds(1));
        latency.P99(window).Should().BeNull();
    }

    [Fact]
    public async Task A_retry_gives_up_when_its_life_has_passed_on_the_monotonic_clock_and_not_when_the_wall_clock_jumps()
    {
        var gaveUp = new List<string>();
        using var set = new MoveRetrySet(_clock, new KeyMoveOptions(), gaveUp.Add, background: false);
        set.Add("k", _clock.GetUtcNow().AddMinutes(1), _ => Task.FromResult(false));

        _clock.JumpWall(TimeSpan.FromDays(1));
        await set.RunDueAsync(all: true);

        gaveUp.Should().BeEmpty();
        set.IsPending("k").Should().BeTrue();

        _clock.Advance(TimeSpan.FromMinutes(2));
        await set.RunDueAsync(all: true);

        gaveUp.Should().Equal("k");
    }
}
