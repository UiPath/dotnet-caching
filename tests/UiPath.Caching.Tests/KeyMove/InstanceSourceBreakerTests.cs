using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Tests.KeyMove;

public sealed class InstanceSourceBreakerTests
{
    private static readonly InstanceSourceBreakerOptions Small = new()
    {
        SrcDownBreaker = 3,
        SrcDownWindow = TimeSpan.FromSeconds(10),
        SrcDownOpenFor = TimeSpan.FromSeconds(5),
        SrcDownOriginCap = 2,
    };

    [Fact]
    public void The_breaker_opens_after_the_failures_of_one_window()
    {
        var time = new ManualTimeProvider();
        var breaker = new InstanceSourceBreaker(Small, time, _ => Task.CompletedTask);

        breaker.Failed();
        time.Advance(TimeSpan.FromSeconds(4));
        breaker.Failed();
        breaker.Admits().Should().BeTrue();
        time.Advance(TimeSpan.FromSeconds(6));
        breaker.Failed();

        breaker.State.Should().Be(SourceBreakerState.Open);
        breaker.Admits().Should().BeFalse();
    }

    [Fact]
    public void Failures_spread_wider_than_the_window_keep_it_closed()
    {
        var time = new ManualTimeProvider();
        var breaker = new InstanceSourceBreaker(Small, time, _ => Task.CompletedTask);

        for (var failure = 0; failure < 6; failure++)
        {
            breaker.Failed();
            time.Advance(TimeSpan.FromSeconds(6));
        }

        breaker.State.Should().Be(SourceBreakerState.Closed);
        breaker.Admits().Should().BeTrue();
    }

    [Fact]
    public void One_probe_runs_after_the_open_period_and_its_answer_closes_the_breaker()
    {
        var time = new ManualTimeProvider();
        var probe = new TaskCompletionSource();
        var probes = 0;
        var breaker = new InstanceSourceBreaker(Small, time, _ =>
        {
            probes++;
            return probe.Task;
        });
        Open(breaker);

        time.Advance(TimeSpan.FromSeconds(4));
        breaker.Admits().Should().BeFalse();
        probes.Should().Be(0);
        time.Advance(TimeSpan.FromSeconds(1));
        breaker.Admits().Should().BeFalse();
        breaker.Admits().Should().BeFalse();

        probes.Should().Be(1);
        breaker.State.Should().Be(SourceBreakerState.HalfOpen);
        probe.SetResult();
        breaker.State.Should().Be(SourceBreakerState.Closed);
        breaker.Admits().Should().BeTrue();
    }

    [Fact]
    public void A_failed_probe_opens_the_breaker_for_another_period()
    {
        var time = new ManualTimeProvider();
        var breaker = new InstanceSourceBreaker(Small, time, _ => Task.FromException(new TimeoutException("no answer")));
        Open(breaker);

        time.Advance(TimeSpan.FromSeconds(5));
        breaker.Admits().Should().BeFalse();

        breaker.State.Should().Be(SourceBreakerState.Open);
        time.Advance(TimeSpan.FromSeconds(4));
        breaker.Admits().Should().BeFalse();
        breaker.State.Should().Be(SourceBreakerState.Open);
    }

    [Fact]
    public async Task A_probe_that_never_answers_ends_after_the_open_period_and_opens_the_breaker()
    {
        var time = new ManualTimeProvider();
        var asked = CancellationToken.None;
        var breaker = new InstanceSourceBreaker(Small, time, token =>
        {
            asked = token;
            return new TaskCompletionSource().Task;
        });
        Open(breaker);

        time.Advance(Small.SrcDownOpenFor);
        breaker.Admits().Should().BeFalse();
        breaker.State.Should().Be(SourceBreakerState.HalfOpen);
        time.Advance(Small.SrcDownOpenFor);
        await breaker.Probing;

        asked.IsCancellationRequested.Should().BeTrue();
        breaker.State.Should().Be(SourceBreakerState.Open);
        breaker.Admits().Should().BeFalse();
    }

    [Fact]
    public void A_disconnected_source_is_not_admitted_while_the_breaker_is_closed()
    {
        var connected = false;
        var breaker = new InstanceSourceBreaker(Small, new ManualTimeProvider(), _ => Task.CompletedTask, () => connected);

        breaker.Admits().Should().BeFalse();
        connected = true;
        breaker.Admits().Should().BeTrue();
        breaker.State.Should().Be(SourceBreakerState.Closed);
    }

    [Fact]
    public void Origin_loads_beyond_the_cap_are_refused_until_one_ends()
    {
        var breaker = new InstanceSourceBreaker(Small, new ManualTimeProvider(), _ => Task.CompletedTask);

        breaker.TryEnterOrigin().Should().BeTrue();
        breaker.TryEnterOrigin().Should().BeTrue();
        breaker.TryEnterOrigin().Should().BeFalse();
        breaker.ExitOrigin();

        breaker.TryEnterOrigin().Should().BeTrue();
        breaker.TryEnterOrigin().Should().BeFalse();
    }

    [Fact]
    public void The_defaults_follow_the_design()
    {
        var options = new InstanceSourceBreakerOptions();

        options.SrcDownBreaker.Should().Be(20);
        options.SrcDownWindow.Should().Be(TimeSpan.FromSeconds(10));
        options.SrcDownOpenFor.Should().Be(TimeSpan.FromSeconds(10));
        options.SrcDownOriginCap.Should().Be(64);
        FluentActions.Invoking(() => new InstanceSourceBreaker(options with { SrcDownBreaker = 0 }, new ManualTimeProvider(), _ => Task.CompletedTask))
            .Should().Throw<ArgumentOutOfRangeException>();
    }

    private static void Open(InstanceSourceBreaker breaker)
    {
        for (var failure = 0; failure < Small.SrcDownBreaker; failure++)
        {
            breaker.Failed();
        }

        breaker.State.Should().Be(SourceBreakerState.Open);
    }
}
