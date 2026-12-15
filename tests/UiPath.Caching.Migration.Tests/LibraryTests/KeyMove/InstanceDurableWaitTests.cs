using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The replica wait of a durable write: bounded retries within a time budget, bound to the effect's connection, and a side known to fail.
public sealed class InstanceDurableWaitTests : IDisposable
{
    private static readonly RedisKey Key = "k";

    private readonly ManualTimeProvider _time = new(DateTimeOffset.UnixEpoch);
    private readonly List<long> _timeouts = [];
    private readonly ConnectionChanges _changes = new(Array.Empty<IConnectionMultiplexer>());
    private Func<int, Task<bool>> _answer = _ => Task.FromResult(true);
    private InstanceDurableWaitOptions _options = new();

    // Built on first use, so a test sets its options first; only the source can wait.
    private InstanceDurableWait Wait { get => field ??= new InstanceDurableWait(
        side => side == RecordSide.Src ? (_, timeout) =>
        {
            _timeouts.Add(timeout);
            return _answer(_timeouts.Count);
        }
        : null,
        _changes,
        _options,
        _time); set;
    }

    public void Dispose() => _changes.Dispose();

    [Fact]
    public async Task A_connection_change_after_the_mark_is_no_confirmation_and_sends_no_wait()
    {
        var mark = Wait.Mark(RecordSide.Src);
        _changes.Observe(RecordSide.Src);

        (await Wait.ConfirmAsync(RecordSide.Src, Key, mark, TestContext.Current.CancellationToken)).Should().BeFalse();
        _timeouts.Should().BeEmpty();
    }

    [Fact]
    public async Task A_wait_answered_on_a_replaced_connection_is_no_confirmation_and_is_not_sent_again()
    {
        _answer = _ =>
        {
            _changes.Observe(RecordSide.Src);
            return Task.FromResult(true);
        };

        (await ConfirmAsync(TestContext.Current.CancellationToken)).Should().BeFalse();
        _timeouts.Should().HaveCount(1);
    }

    [Fact]
    public async Task A_change_on_the_other_side_does_not_void_the_wait()
    {
        var mark = Wait.Mark(RecordSide.Src);
        _changes.Observe(RecordSide.Dst);

        (await Wait.ConfirmAsync(RecordSide.Src, Key, mark, TestContext.Current.CancellationToken)).Should().BeTrue();
    }

    [Fact]
    public async Task A_side_stops_taking_durable_writes_after_failed_waits_in_a_row_until_the_recheck_time_passes()
    {
        _options = new InstanceDurableWaitOptions { Retries = 0, FailuresToStop = 2, Recheck = TimeSpan.FromSeconds(5) };
        _answer = _ => Task.FromResult(false);
        await ConfirmAsync(TestContext.Current.CancellationToken);
        Wait.KnownFailing(RecordSide.Src).Should().BeFalse("one failure is not a pattern");

        await ConfirmAsync(TestContext.Current.CancellationToken);
        Wait.KnownFailing(RecordSide.Src).Should().BeTrue();
        Wait.KnownFailing(RecordSide.Dst).Should().BeTrue("the destination has no wait at all");

        _time.Advance(TimeSpan.FromSeconds(5));
        Wait.KnownFailing(RecordSide.Src).Should().BeFalse("one write tries the wait again");
        Wait.KnownFailing(RecordSide.Src).Should().BeTrue("only the first caller after the recheck time tries");

        _time.Advance(TimeSpan.FromSeconds(5));
        Wait.KnownFailing(RecordSide.Src).Should().BeFalse("the next recheck lets one more write try");
    }

    [Fact]
    public async Task A_confirmed_wait_reopens_a_stopped_side()
    {
        _options = new InstanceDurableWaitOptions { Retries = 0, FailuresToStop = 1 };
        _answer = _ => Task.FromResult(false);
        await ConfirmAsync(TestContext.Current.CancellationToken);
        _answer = _ => Task.FromResult(true);

        (await ConfirmAsync(TestContext.Current.CancellationToken)).Should().BeTrue();
        Wait.KnownFailing(RecordSide.Src).Should().BeFalse();
    }

    [Theory]
    [InlineData(InstanceDurabilityProbe.WaitUnconfirmed + ":h:1", false, true)]
    [InlineData(InstanceDurabilityProbe.NoReplica + ":h:1", false, true)]
    [InlineData(InstanceDurabilityProbe.GenerationUnreadable, false, false)]
    [InlineData(InstanceDurabilityProbe.ProbeFailed + ":h:1", false, false)]
    [InlineData(InstanceDurabilityProbe.AppendOnlyOff + ":h:1", false, false)]
    [InlineData(null, true, false)]
    public void The_probe_stops_a_side_only_on_a_reading_that_says_wait_fails(string? reason, bool confirmed, bool stopped)
    {
        Wait.Observe(new InstanceDurabilityReading(RecordSide.Src, _time.GetUtcNow(), confirmed, true, reason, null));

        Wait.KnownFailing(RecordSide.Src).Should().Be(stopped);
    }

    [Fact]
    public void A_confirmed_probe_reading_reopens_a_side_the_probe_stopped()
    {
        Wait.Observe(new InstanceDurabilityReading(RecordSide.Src, _time.GetUtcNow(), false, true, InstanceDurabilityProbe.WaitUnconfirmed, null));

        Wait.Observe(new InstanceDurabilityReading(RecordSide.Src, _time.GetUtcNow(), true, true, null, null));

        Wait.KnownFailing(RecordSide.Src).Should().BeFalse();
    }

    [Fact]
    public async Task A_wait_confirmed_on_the_first_try_returns_true_after_one_call()
    {
        var confirmed = await ConfirmAsync(TestContext.Current.CancellationToken);

        confirmed.Should().BeTrue();
        _timeouts.Should().HaveCount(1);
    }

    [Fact]
    public async Task A_wait_that_answers_false_is_sent_again_up_to_the_retries_then_returns_false()
    {
        _options = new InstanceDurableWaitOptions { Retries = 2, Budget = TimeSpan.FromMinutes(1) };
        _answer = _ => Task.FromResult(false);

        var confirmed = await ConfirmAsync(TestContext.Current.CancellationToken);

        confirmed.Should().BeFalse();
        _timeouts.Should().HaveCount(3);
    }

    [Fact]
    public async Task A_wait_confirmed_on_a_retry_returns_true()
    {
        _answer = call => Task.FromResult(call == 2);

        var confirmed = await ConfirmAsync(TestContext.Current.CancellationToken);

        confirmed.Should().BeTrue();
        _timeouts.Should().HaveCount(2);
    }

    [Fact]
    public async Task The_budget_stops_the_retries()
    {
        _options = new InstanceDurableWaitOptions { Retries = 5, Budget = TimeSpan.FromSeconds(1) };
        _answer = _ =>
        {
            _time.Advance(TimeSpan.FromSeconds(2));
            return Task.FromResult(false);
        };

        var confirmed = await ConfirmAsync(TestContext.Current.CancellationToken);

        confirmed.Should().BeFalse();
        _timeouts.Should().HaveCount(1);
    }

    [Fact]
    public async Task Each_timeout_is_the_smaller_of_the_timeout_and_the_budget_left()
    {
        _options = new InstanceDurableWaitOptions { Retries = 2, Budget = TimeSpan.FromMilliseconds(400), Timeout = TimeSpan.FromMilliseconds(250) };
        _answer = _ =>
        {
            _time.Advance(TimeSpan.FromMilliseconds(200));
            return Task.FromResult(false);
        };

        await ConfirmAsync(TestContext.Current.CancellationToken);

        _timeouts.Should().Equal(250, 200);
    }

    [Fact]
    public async Task A_budget_below_the_timeout_caps_the_first_wait()
    {
        _options = new InstanceDurableWaitOptions { Budget = TimeSpan.FromMilliseconds(100), Timeout = TimeSpan.FromMilliseconds(250) };

        await ConfirmAsync(TestContext.Current.CancellationToken);

        _timeouts.Should().Equal(100);
    }

    [Fact]
    public async Task A_timeout_above_the_server_maximum_is_clamped()
    {
        _options = new InstanceDurableWaitOptions { Budget = TimeSpan.FromMinutes(1), Timeout = TimeSpan.FromSeconds(30) };

        await ConfirmAsync(TestContext.Current.CancellationToken);

        _timeouts.Should().Equal(MoveScripts.MaxReplicaWaitMilliseconds);
    }

    [Fact]
    public async Task A_budget_left_below_one_millisecond_still_waits_one_millisecond()
    {
        _options = new InstanceDurableWaitOptions { Retries = 1, Budget = TimeSpan.FromMilliseconds(100), Timeout = TimeSpan.FromMilliseconds(250) };
        _answer = _ =>
        {
            _time.Advance(TimeSpan.FromMilliseconds(99.5));
            return Task.FromResult(false);
        };

        await ConfirmAsync(TestContext.Current.CancellationToken);

        _timeouts.Should().Equal(100, 1);
    }

    [Fact]
    public async Task A_side_with_no_wait_returns_false_without_a_call()
    {
        var confirmed = await Wait.ConfirmAsync(RecordSide.Dst, Key, Wait.Mark(RecordSide.Dst), TestContext.Current.CancellationToken);

        confirmed.Should().BeFalse();
        _timeouts.Should().BeEmpty();
    }

    [Fact]
    public async Task A_redis_exception_counts_as_unconfirmed_and_is_retried()
    {
        _answer = call => call == 1 ? Task.FromException<bool>(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "READONLY")) : Task.FromResult(true);

        var confirmed = await ConfirmAsync(TestContext.Current.CancellationToken);

        confirmed.Should().BeTrue();
        _timeouts.Should().HaveCount(2);
    }

    [Fact]
    public async Task A_cancelled_caller_throws_before_any_call()
    {
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();

        var act = () => ConfirmAsync(cts.Token);

        await act.Should().ThrowAsync<OperationCanceledException>();
        _timeouts.Should().BeEmpty();
    }

    [Fact]
    public async Task A_caller_that_cancels_during_a_wait_throws()
    {
        using var cts = new CancellationTokenSource();
        _answer = _ =>
        {
            cts.Cancel();
            return new TaskCompletionSource<bool>().Task;
        };

        var act = () => ConfirmAsync(cts.Token);

        await act.Should().ThrowAsync<OperationCanceledException>();
        _timeouts.Should().HaveCount(1);
    }

    private Task<bool> ConfirmAsync(CancellationToken cancellationToken) => Wait.ConfirmAsync(RecordSide.Src, Key, Wait.Mark(RecordSide.Src), cancellationToken);
}
