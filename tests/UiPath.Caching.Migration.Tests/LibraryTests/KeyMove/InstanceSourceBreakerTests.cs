using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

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

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_refused_write_never_takes_the_lock(bool halfOpen)
    {
        var time = new ManualTimeProvider();
        var locks = 0;
        var breaker = new InstanceSourceBreaker(Small, time, _ => new TaskCompletionSource().Task) { GateEntered = () => locks++ };
        Open(breaker);
        if (halfOpen)
        {
            time.Advance(Small.SrcDownOpenFor);
            breaker.Admits().Should().BeFalse();
            breaker.State.Should().Be(SourceBreakerState.HalfOpen);
        }

        var before = locks;
        breaker.Admits().Should().BeFalse();
        breaker.Admits().Should().BeFalse();

        locks.Should().Be(before);
    }

    [Fact]
    public void An_open_breaker_whose_time_is_over_takes_the_lock_once_to_start_its_probe()
    {
        var time = new ManualTimeProvider();
        var locks = 0;
        var breaker = new InstanceSourceBreaker(Small, time, _ => new TaskCompletionSource().Task) { GateEntered = () => locks++ };
        Open(breaker);
        time.Advance(Small.SrcDownOpenFor);
        var before = locks;

        breaker.Admits().Should().BeFalse();

        locks.Should().Be(before + 1);
    }

    [Fact]
    public void The_failure_count_that_opens_the_breaker_has_an_upper_bound()
    {
        FluentActions.Invoking(() => new InstanceSourceBreaker(Small with { SrcDownBreaker = 1000 }, new ManualTimeProvider(), _ => Task.CompletedTask)).Should().NotThrow();
        FluentActions.Invoking(() => new InstanceSourceBreaker(Small with { SrcDownBreaker = 1001 }, new ManualTimeProvider(), _ => Task.CompletedTask))
            .Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public void The_open_period_has_an_upper_bound()
    {
        var day = TimeSpan.FromDays(1);

        FluentActions.Invoking(() => new InstanceSourceBreaker(Small with { SrcDownOpenFor = day }, new ManualTimeProvider(), _ => Task.CompletedTask)).Should().NotThrow();
        FluentActions.Invoking(() => new InstanceSourceBreaker(Small with { SrcDownOpenFor = day + TimeSpan.FromTicks(1) }, new ManualTimeProvider(), _ => Task.CompletedTask))
            .Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public void A_server_that_cannot_serve_counts_as_down_and_a_client_error_or_a_cancellation_does_not()
    {
        InstanceSourceBreaker.CountsAsDown(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "LOADING Redis is loading the dataset in memory")).Should().BeTrue();
        InstanceSourceBreaker.CountsAsDown(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "MASTERDOWN Link with MASTER is down")).Should().BeTrue();
        InstanceSourceBreaker.CountsAsDown(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "CLUSTERDOWN The cluster is down")).Should().BeTrue();
        InstanceSourceBreaker.CountsAsDown(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "OOM command not allowed when used memory > 'maxmemory'.")).Should().BeTrue();
        InstanceSourceBreaker.CountsAsDown(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "BUSY Redis is busy running a script.")).Should().BeTrue();
        InstanceSourceBreaker.CountsAsDown(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOSCRIPT No matching script. Please use EVAL.")).Should().BeTrue();
        InstanceSourceBreaker.CountsAsDown(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR syntax error")).Should().BeFalse();
        InstanceSourceBreaker.CountsAsDown(new RedisCommandException("bad command")).Should().BeFalse();
        InstanceSourceBreaker.CountsAsDown(new OperationCanceledException()).Should().BeFalse();
        InstanceSourceBreaker.CountsAsDown(new TimeoutException()).Should().BeTrue();
        InstanceSourceBreaker.CountsAsDown(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "gone")).Should().BeTrue();
    }

    [Fact]
    public void A_replica_that_replies_readonly_leaves_its_side_unanswered_without_counting_as_down()
    {
        var readOnly = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "READONLY You can't write against a read only replica.");

        InstanceSourceBreaker.CountsAsDown(readOnly).Should().BeFalse();
        InstanceSourceBreaker.LeavesSideUnanswered(readOnly).Should().BeTrue();
        InstanceSourceBreaker.LeavesSideUnanswered(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "LOADING Redis is loading the dataset in memory")).Should().BeTrue();
        InstanceSourceBreaker.LeavesSideUnanswered(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR syntax error")).Should().BeFalse();
        InstanceSourceBreaker.LeavesSideUnanswered(new RedisCommandException("READONLY")).Should().BeFalse();
        InstanceSourceBreaker.LeavesSideUnanswered(new OperationCanceledException()).Should().BeFalse();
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
