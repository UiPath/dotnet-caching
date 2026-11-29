using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

public sealed class InjectedClockTests
{
    private readonly ManualTimeProvider _clock = new();

    [Fact]
    public void A_cache_polls_its_connection_on_the_injected_clock()
    {
        using var peers = new CachePeers(_clock);

        var node = peers.Add("a");
        var before = node.Inner.ConnectedReads;

        _clock.HasTimerDueIn(TimeSpan.FromSeconds(5)).Should().BeTrue();
        _clock.Advance(TimeSpan.FromSeconds(5));

        node.Inner.ConnectedReads.Should().BeGreaterThan(before, "the poll reads the connection state when the injected clock reaches it");
    }

    [Fact]
    public void A_cooldown_ends_when_the_injected_clock_passes_it()
    {
        var value = new StaleValue(Substitute.For<ICacheEntry>(), 1, _clock.GetUtcNow(), _clock.GetUtcNow().AddHours(1), 0);
        value.Cool(_clock, TimeSpan.FromMinutes(1));

        _clock.Advance(TimeSpan.FromSeconds(59));
        _clock.JumpWall(TimeSpan.FromDays(1));
        value.Cooling(_clock).Should().BeTrue("a wall clock that jumped forward does not end the cooldown");

        _clock.Advance(TimeSpan.FromSeconds(2));
        _clock.JumpWall(TimeSpan.FromDays(-2));
        value.Cooling(_clock).Should().BeFalse("a wall clock that jumped back does not extend it");
    }
}