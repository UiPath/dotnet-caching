
namespace UiPath.Caching.Tests.Broadcast;

public class SignalingFetchWaiterTests
{
    [Fact]
    public async Task WaitAsync_returns_when_timeout_elapses_without_signal()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(50.Milliseconds(), timeProvider: clock);

        var wait = sut.WaitAsync(CancellationToken.None);
        await StillWaitingAsync(wait);
        clock.Advance(49.Milliseconds());
        await StillWaitingAsync(wait);
        clock.Advance(1.Milliseconds());

        await wait.WaitAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task WaitAsync_returns_quickly_when_signaled()
    {
        // The clock never moves, so only the signal can end the wait.
        using var sut = new SignalingFetchWaiter(30.Seconds(), timeProvider: NewClock());

        var wait = sut.WaitAsync(CancellationToken.None);
        wait.IsCompleted.Should().BeFalse();
        sut.Signal();

        await wait.WaitAsync(TestContext.Current.CancellationToken);
        wait.IsCompletedSuccessfully.Should().BeTrue();
    }

    [Fact]
    public async Task Signal_before_wait_is_consumed_by_next_wait()
    {
        using var sut = new SignalingFetchWaiter(30.Seconds(), timeProvider: NewClock());
        sut.Signal();

        var wait = sut.WaitAsync(CancellationToken.None);
        wait.IsCompletedSuccessfully.Should().BeTrue();
        await wait;
    }

    [Fact]
    public async Task Multiple_signals_between_waits_collapse_to_one()
    {
        var interval = 2.Seconds();
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(interval, timeProvider: clock);
        sut.Signal();
        sut.Signal();
        sut.Signal();

        await sut.WaitAsync(CancellationToken.None).WaitAsync(TestContext.Current.CancellationToken);

        var second = sut.WaitAsync(CancellationToken.None);
        await StillWaitingAsync(second);
        clock.Advance(interval - 1.Milliseconds());
        await StillWaitingAsync(second);
        clock.Advance(1.Milliseconds());
        await second.WaitAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task A_signal_while_one_is_pending_throws_nothing()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(30.Seconds(), timeProvider: clock);
        var threadId = Environment.CurrentManagedThreadId;
        var thrown = 0;
        void OnFirstChance(object? sender, System.Runtime.ExceptionServices.FirstChanceExceptionEventArgs e)
        {
            if (Environment.CurrentManagedThreadId == threadId && e.Exception is SemaphoreFullException)
            {
                Interlocked.Increment(ref thrown);
            }
        }

        AppDomain.CurrentDomain.FirstChanceException += OnFirstChance;
        try
        {
            sut.Signal();
            sut.Signal();
        }
        finally
        {
            AppDomain.CurrentDomain.FirstChanceException -= OnFirstChance;
        }

        thrown.Should().Be(0);
        await sut.WaitAsync(CancellationToken.None).WaitAsync(TestContext.Current.CancellationToken);
        var next = sut.WaitAsync(200.Milliseconds(), CancellationToken.None);
        await StillWaitingAsync(next);
        clock.Advance(200.Milliseconds());
        await next.WaitAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task A_zero_timeout_wait_consumes_a_pending_signal_on_the_clock_path()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(30.Seconds(), timeProvider: clock);
        sut.Signal();

        await sut.WaitAsync(TimeSpan.Zero, CancellationToken.None);

        var next = sut.WaitAsync(100.Milliseconds(), CancellationToken.None);
        await StillWaitingAsync(next);
        clock.Advance(100.Milliseconds());
        await next.WaitAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task A_cancelled_wait_on_the_clock_path_throws_with_the_callers_token()
    {
        using var sut = new SignalingFetchWaiter(30.Seconds(), timeProvider: NewClock());
        using var cts = new CancellationTokenSource();
        var task = sut.WaitAsync(cts.Token);
        await cts.CancelAsync();

        var thrown = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => task);

        thrown.CancellationToken.Should().Be(cts.Token);
    }

    [Fact]
    public async Task WaitAsync_throws_when_token_cancelled()
    {
        using var sut = new SignalingFetchWaiter(5.Seconds(), timeProvider: NewClock());
        using var cts = new CancellationTokenSource();
        var task = sut.WaitAsync(cts.Token);
        await cts.CancelAsync();

        Func<Task> act = async () => await task;
        await act.Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task Signal_after_dispose_is_a_noop()
    {
        var sut = new SignalingFetchWaiter(50.Milliseconds(), timeProvider: NewClock());
        sut.Dispose();

        Action act = () => sut.Signal();
        act.Should().NotThrow();

        await Task.CompletedTask;
    }

    [Fact]
    public async Task WaitAsync_after_dispose_does_not_throw()
    {
        var sut = new SignalingFetchWaiter(50.Milliseconds(), timeProvider: NewClock());
        sut.Dispose();

        Func<Task> act = async () => await sut.WaitAsync(CancellationToken.None);
        await act.Should().NotThrowAsync();
    }

    [Fact]
    public void Dispose_is_idempotent()
    {
        var sut = new SignalingFetchWaiter(50.Milliseconds(), timeProvider: NewClock());
        sut.Dispose();

        Action act = () => sut.Dispose();

        act.Should().NotThrow();
    }

    [Fact]
    public async Task A_wait_lasts_the_poll_interval_until_the_notify_is_live()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(100.Milliseconds(), 30.Seconds(), clock);

        await TimeOutAsync(sut, clock, 100.Milliseconds());
    }

    [Fact]
    public async Task A_wait_lasts_the_notified_interval_while_the_notify_is_live()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(100.Milliseconds(), 30.Seconds(), clock);
        sut.SetNotifyLive(true);
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);

        var wait = sut.WaitAsync(cts.Token);

        clock.Advance(600.Milliseconds());
        wait.IsCompleted.Should().BeFalse("the short interval is 100 ms");
        await cts.CancelAsync();
        Func<Task> act = () => wait;
        await act.Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task Losing_the_notify_ends_the_wait_in_progress_and_the_next_one_is_short()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(300.Milliseconds(), 30.Seconds(), clock);
        sut.SetNotifyLive(true);
        var wait = sut.WaitAsync(CancellationToken.None);
        clock.Advance(50.Milliseconds());
        await StillWaitingAsync(wait);

        sut.SetNotifyLive(false);

        await wait.WaitAsync(TestContext.Current.CancellationToken);
        var next = sut.WaitAsync(CancellationToken.None);
        await StillWaitingAsync(next);
        clock.Advance(299.Milliseconds());
        await StillWaitingAsync(next);
        clock.Advance(1.Milliseconds());
        await next.WaitAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Gaining_the_notify_does_not_wake_the_wait_in_progress()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(30.Seconds(), 30.Seconds(), clock);
        var wait = sut.WaitAsync(CancellationToken.None);

        sut.SetNotifyLive(true);

        clock.Advance(300.Milliseconds());
        wait.IsCompleted.Should().BeFalse();
        sut.Signal();
        await wait;
    }

    [Fact]
    public async Task Without_a_notified_interval_a_live_notify_changes_nothing()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(100.Milliseconds(), timeProvider: clock);
        sut.SetNotifyLive(true);

        await TimeOutAsync(sut, clock, 100.Milliseconds());
    }

    [Fact]
    public async Task An_explicit_timeout_ignores_the_notify_state()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(30.Seconds(), 30.Seconds(), clock);
        sut.SetNotifyLive(true);

        var wait = sut.WaitAsync(100.Milliseconds(), CancellationToken.None);
        clock.Advance(99.Milliseconds());
        await StillWaitingAsync(wait);
        clock.Advance(1.Milliseconds());
        await wait;
    }

    [Fact]
    public async Task Two_live_waits_that_time_out_onto_other_nodes_entries_shorten_the_next_wait()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(100.Milliseconds(), 5.Seconds(), clock);
        sut.SetNotifyLive(true);

        await TimeOutAsync(sut, clock, 5.Seconds());
        sut.ObserveRead(fromOthers: true).Should().Be(DoorbellHealth.Unchanged, "one late entry may be a doorbell that raced the poll");
        await TimeOutAsync(sut, clock, 5.Seconds());
        sut.ObserveRead(fromOthers: true).Should().Be(DoorbellHealth.Missed);

        sut.Shortened.Should().BeTrue();
        sut.DoorbellLive.Should().BeFalse("it is subscribed, but does not deliver");
        await TimeOutAsync(sut, clock, 100.Milliseconds());
    }

    [Fact]
    public async Task A_doorbell_that_delivers_between_two_misses_keeps_the_long_wait()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(100.Milliseconds(), 5.Seconds(), clock);
        sut.SetNotifyLive(true);

        await TimeOutAsync(sut, clock, 5.Seconds());
        sut.ObserveRead(fromOthers: true);
        sut.Ring();
        await sut.WaitAsync(CancellationToken.None).WaitAsync(TestContext.Current.CancellationToken);
        sut.ObserveRead(fromOthers: true);
        await TimeOutAsync(sut, clock, 5.Seconds());

        sut.ObserveRead(fromOthers: true).Should().Be(DoorbellHealth.Unchanged, "the misses were not in a row");
        sut.Shortened.Should().BeFalse();
        sut.DoorbellLive.Should().BeTrue();
    }

    [Fact]
    public async Task A_doorbell_whose_read_finds_nothing_still_resets_the_count()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(100.Milliseconds(), 5.Seconds(), clock);
        sut.SetNotifyLive(true);

        // The poll timed out a moment after another node's XADD, before its doorbell arrived.
        await TimeOutAsync(sut, clock, 5.Seconds());
        sut.ObserveRead(fromOthers: true);
        // The late doorbell wakes a read that finds the entry already taken.
        sut.Ring();
        await sut.WaitAsync(CancellationToken.None).WaitAsync(TestContext.Current.CancellationToken);
        sut.ObserveRead(fromOthers: false);
        await TimeOutAsync(sut, clock, 5.Seconds());

        sut.ObserveRead(fromOthers: true).Should().Be(DoorbellHealth.Unchanged, "a doorbell arrived between the two late entries");
        sut.Shortened.Should().BeFalse();
    }

    [Fact]
    public void Reads_are_observed_only_while_a_live_doorbell_lengthens_the_wait()
    {
        using var longer = new SignalingFetchWaiter(100.Milliseconds(), 5.Seconds());
        using var same = new SignalingFetchWaiter(100.Milliseconds(), 100.Milliseconds());
        using var none = new SignalingFetchWaiter(100.Milliseconds());

        longer.ObservesReads.Should().BeFalse("the doorbell is not live yet");
        longer.SetNotifyLive(true);
        same.SetNotifyLive(true);
        none.SetNotifyLive(true);

        longer.ObservesReads.Should().BeTrue();
        same.ObservesReads.Should().BeFalse("the wait is the poll interval anyway");
        none.ObservesReads.Should().BeFalse();
    }

    [Fact]
    public async Task A_doorbell_that_rang_as_the_wait_timed_out_is_not_a_miss()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(100.Milliseconds(), 5.Seconds(), clock);
        sut.SetNotifyLive(true);

        for (var i = 0; i < 3; i++)
        {
            await TimeOutAsync(sut, clock, 5.Seconds());
            sut.Ring();
            sut.ObserveRead(fromOthers: true).Should().Be(DoorbellHealth.Unchanged);
            // The ring left a wake-up pending; the read it causes finds nothing.
            await sut.WaitAsync(CancellationToken.None).WaitAsync(TestContext.Current.CancellationToken);
            sut.ObserveRead(fromOthers: false);
        }

        sut.Shortened.Should().BeFalse();
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public async Task A_timed_out_wait_is_no_miss_without_a_live_doorbell_or_without_other_nodes_entries(bool live, bool fromOthers)
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(100.Milliseconds(), 5.Seconds(), clock);
        sut.SetNotifyLive(live);

        for (var i = 0; i < 3; i++)
        {
            await TimeOutAsync(sut, clock, live ? 5.Seconds() : 100.Milliseconds());
            sut.ObserveRead(fromOthers).Should().Be(DoorbellHealth.Unchanged);
        }

        sut.Shortened.Should().BeFalse();
    }

    [Fact]
    public async Task A_wait_with_an_explicit_timeout_is_not_counted()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(100.Milliseconds(), 5.Seconds(), clock);
        sut.SetNotifyLive(true);

        for (var i = 0; i < 3; i++)
        {
            var wait = sut.WaitAsync(1.Seconds(), CancellationToken.None);
            clock.Advance(1.Seconds());
            await wait.WaitAsync(TestContext.Current.CancellationToken);
            sut.ObserveRead(fromOthers: true).Should().Be(DoorbellHealth.Unchanged, "a retry or a disconnected wait says nothing about the doorbell");
        }
    }

    [Fact]
    public async Task A_shortened_wait_lengthens_again_once_doorbells_deliver_and_no_entry_came_unannounced_for_a_while()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(100.Milliseconds(), 5.Seconds(), clock);
        sut.SetNotifyLive(true);
        await ShortenAsync(sut, clock);

        sut.Ring();
        await sut.WaitAsync(CancellationToken.None).WaitAsync(TestContext.Current.CancellationToken);
        sut.ObserveRead(fromOthers: true).Should().Be(DoorbellHealth.Unchanged, "an unannounced entry is too recent");
        clock.Advance(60.Seconds());
        sut.Ring();
        await sut.WaitAsync(CancellationToken.None).WaitAsync(TestContext.Current.CancellationToken);

        sut.ObserveRead(fromOthers: true).Should().Be(DoorbellHealth.Recovered);
        sut.Shortened.Should().BeFalse();
        await TimeOutAsync(sut, clock, 5.Seconds());
    }

    [Fact]
    public async Task An_unannounced_entry_on_a_shortened_wait_puts_the_long_wait_off()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(100.Milliseconds(), 5.Seconds(), clock);
        sut.SetNotifyLive(true);
        await ShortenAsync(sut, clock);

        clock.Advance(59.Seconds());
        await TimeOutAsync(sut, clock, 100.Milliseconds());
        sut.ObserveRead(fromOthers: true);
        clock.Advance(30.Seconds());
        sut.Ring();
        await sut.WaitAsync(CancellationToken.None).WaitAsync(TestContext.Current.CancellationToken);

        sut.ObserveRead(fromOthers: true).Should().Be(DoorbellHealth.Unchanged, "some writer still does not ring");
        sut.Shortened.Should().BeTrue();
    }

    [Fact]
    public async Task A_subscription_taken_again_starts_from_the_long_wait()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(100.Milliseconds(), 5.Seconds(), clock);
        sut.SetNotifyLive(true);
        await ShortenAsync(sut, clock);

        sut.SetNotifyLive(false);
        sut.SetNotifyLive(true);
        // Losing the subscription left a wake-up pending; the read it causes is the one that reports.
        await sut.WaitAsync(CancellationToken.None).WaitAsync(TestContext.Current.CancellationToken);

        sut.Shortened.Should().BeFalse("the new subscription has missed nothing yet");
        sut.ObserveRead(fromOthers: false).Should().Be(DoorbellHealth.Recovered, "the fallback ended, so it is reported once");
        sut.ObserveRead(fromOthers: false).Should().Be(DoorbellHealth.Unchanged);
        await TimeOutAsync(sut, clock, 5.Seconds());
    }

    [Fact]
    public async Task A_wait_that_ran_under_the_old_subscription_is_not_counted_against_the_new_one()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(100.Milliseconds(), 5.Seconds(), clock);
        sut.SetNotifyLive(true);
        await TimeOutAsync(sut, clock, 5.Seconds());
        sut.ObserveRead(fromOthers: true);
        await TimeOutAsync(sut, clock, 5.Seconds());

        // The subscription is taken again before the read after that wait is observed.
        sut.SetNotifyLive(false);
        sut.SetNotifyLive(true);

        sut.ObserveRead(fromOthers: true).Should().Be(DoorbellHealth.Unchanged);
        sut.Shortened.Should().BeFalse();
    }

    [Fact]
    public async Task A_fallback_lasts_twelve_notified_intervals_after_the_last_unannounced_entry()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(100.Milliseconds(), 5.Seconds(), clock);
        sut.SetNotifyLive(true);
        await ShortenAsync(sut, clock);

        clock.Advance(60.Seconds() - 1.Milliseconds());
        sut.Ring();
        await sut.WaitAsync(CancellationToken.None).WaitAsync(TestContext.Current.CancellationToken);
        sut.ObserveRead(fromOthers: true).Should().Be(DoorbellHealth.Unchanged, "12 notified intervals have not passed yet");

        clock.Advance(1.Milliseconds());
        sut.Ring();
        await sut.WaitAsync(CancellationToken.None).WaitAsync(TestContext.Current.CancellationToken);
        sut.ObserveRead(fromOthers: true).Should().Be(DoorbellHealth.Recovered);
    }

    [Fact]
    public async Task An_idle_stream_doubles_the_live_wait_up_to_the_idle_interval()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(100.Milliseconds(), 1.Seconds(), clock, 5.Seconds());
        sut.SetNotifyLive(true);

        foreach (var expected in new[] { 1, 2, 4, 5, 5 })
        {
            await TimeOutAsync(sut, clock, expected.Seconds());
            sut.ObserveRead(fromOthers: false).Should().Be(DoorbellHealth.Unchanged);
        }

        sut.Shortened.Should().BeFalse("an idle stream misses nothing");
    }

    [Theory]
    [InlineData(null)]
    [InlineData(1000)]
    [InlineData(500)]
    public async Task An_idle_stream_keeps_the_notified_interval_when_no_idle_interval_is_longer(int? idleMilliseconds)
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(100.Milliseconds(), 1.Seconds(), clock, idleMilliseconds?.Milliseconds());
        sut.SetNotifyLive(true);

        for (var i = 0; i < 3; i++)
        {
            await TimeOutAsync(sut, clock, 1.Seconds());
            sut.ObserveRead(fromOthers: false).Should().Be(DoorbellHealth.Unchanged);
        }

        sut.Shortened.Should().BeFalse("an idle stream misses nothing");
    }

    [Fact]
    public async Task An_idle_interval_longer_than_one_cadence_backs_off_and_watches_for_missed_doorbells()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(1.Seconds(), 1.Seconds(), clock, 4.Seconds());
        sut.SetNotifyLive(true);
        sut.ObservesReads.Should().BeTrue("the idle wait grows past the poll interval");

        await IdleAsync(sut, clock, 1, 2);
        await TimeOutAsync(sut, clock, 4.Seconds());
        sut.ObserveRead(fromOthers: true).Should().Be(DoorbellHealth.Unchanged);
        await TimeOutAsync(sut, clock, 1.Seconds());
        sut.ObserveRead(fromOthers: true).Should().Be(DoorbellHealth.Missed, "a broken doorbell must not leave the reader on the idle wait");

        await TimeOutAsync(sut, clock, 1.Seconds());
        sut.Shortened.Should().BeTrue();
    }

    [Fact]
    public async Task A_doorbell_brings_an_idle_stream_back_to_the_notified_interval()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(100.Milliseconds(), 1.Seconds(), clock, 5.Seconds());
        sut.SetNotifyLive(true);
        await IdleAsync(sut, clock, 1, 2);

        sut.Ring();
        await sut.WaitAsync(CancellationToken.None).WaitAsync(TestContext.Current.CancellationToken);
        sut.ObserveRead(fromOthers: true).Should().Be(DoorbellHealth.Unchanged, "the doorbell delivered");

        await TimeOutAsync(sut, clock, 1.Seconds());
        sut.Shortened.Should().BeFalse();
    }

    [Fact]
    public async Task A_signal_of_this_node_brings_an_idle_stream_back_to_the_notified_interval()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(100.Milliseconds(), 1.Seconds(), clock, 5.Seconds());
        sut.SetNotifyLive(true);
        await IdleAsync(sut, clock, 1, 2);

        sut.Signal();
        await sut.WaitAsync(CancellationToken.None).WaitAsync(TestContext.Current.CancellationToken);
        sut.ObserveRead(fromOthers: false).Should().Be(DoorbellHealth.Unchanged);

        await TimeOutAsync(sut, clock, 1.Seconds());
        sut.Shortened.Should().BeFalse();
    }

    [Fact]
    public async Task An_unannounced_entry_after_an_idle_spell_is_a_miss_and_the_next_wait_is_the_notified_interval()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(100.Milliseconds(), 1.Seconds(), clock, 5.Seconds());
        sut.SetNotifyLive(true);
        await IdleAsync(sut, clock, 1, 2, 4);

        await TimeOutAsync(sut, clock, 5.Seconds());
        sut.ObserveRead(fromOthers: true).Should().Be(DoorbellHealth.Unchanged, "one late entry may be a doorbell that raced the poll");
        await TimeOutAsync(sut, clock, 1.Seconds());
        sut.ObserveRead(fromOthers: true).Should().Be(DoorbellHealth.Missed, "the second one is found a notified interval later, not an idle one");

        await TimeOutAsync(sut, clock, 100.Milliseconds());
        sut.Shortened.Should().BeTrue();
    }

    [Fact]
    public async Task A_wait_with_an_explicit_timeout_ends_an_idle_spell()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(100.Milliseconds(), 1.Seconds(), clock, 5.Seconds());
        sut.SetNotifyLive(true);
        await IdleAsync(sut, clock, 1, 2);

        var retry = sut.WaitAsync(100.Milliseconds(), CancellationToken.None);
        clock.Advance(100.Milliseconds());
        await retry.WaitAsync(TestContext.Current.CancellationToken);
        sut.ObserveRead(fromOthers: false).Should().Be(DoorbellHealth.Unchanged);

        await TimeOutAsync(sut, clock, 1.Seconds());
        sut.Shortened.Should().BeFalse();
    }

    [Fact]
    public async Task A_subscription_taken_again_ends_an_idle_spell()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(100.Milliseconds(), 1.Seconds(), clock, 5.Seconds());
        sut.SetNotifyLive(true);
        await IdleAsync(sut, clock, 1, 2, 4);

        sut.SetNotifyLive(false);
        sut.SetNotifyLive(true);
        // Losing the subscription woke the reader.
        await sut.WaitAsync(CancellationToken.None).WaitAsync(TestContext.Current.CancellationToken);
        sut.ObserveRead(fromOthers: false).Should().Be(DoorbellHealth.Unchanged);

        await TimeOutAsync(sut, clock, 1.Seconds());
        sut.Shortened.Should().BeFalse();
    }

    [Fact]
    public async Task Idle_polls_during_a_fallback_do_not_lengthen_the_wait_that_follows_it()
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(100.Milliseconds(), 1.Seconds(), clock, 5.Seconds());
        sut.SetNotifyLive(true);
        for (var i = 0; i < 2; i++)
        {
            await TimeOutAsync(sut, clock, 1.Seconds());
            sut.ObserveRead(fromOthers: true);
        }

        sut.Shortened.Should().BeTrue();
        for (var i = 0; i < 4; i++)
        {
            await TimeOutAsync(sut, clock, 100.Milliseconds());
            sut.ObserveRead(fromOthers: false);
        }

        sut.SetNotifyLive(false);
        sut.SetNotifyLive(true);
        await sut.WaitAsync(CancellationToken.None).WaitAsync(TestContext.Current.CancellationToken);
        sut.ObserveRead(fromOthers: false).Should().Be(DoorbellHealth.Recovered);

        await TimeOutAsync(sut, clock, 1.Seconds());
        sut.Shortened.Should().BeFalse();
    }

    [Fact]
    public async Task A_doorbell_inside_the_least_time_waits_for_its_end_and_leaves_no_second_read()
    {
        var clock = NewClock();
        using var sut = NewSpaced(clock);
        sut.ReadStarting();
        // The read itself took 100 ms: the time counts from its start.
        clock.Advance(100.Milliseconds());
        sut.Ring();

        await TimeOutAsync(sut, clock, 400.Milliseconds());

        sut.ReadStarting();
        sut.ObserveRead(fromOthers: true).Should().Be(DoorbellHealth.Unchanged);
        await TimeOutAsync(sut, clock, 1.Seconds());
    }

    [Fact]
    public async Task Many_doorbells_inside_the_least_time_end_one_wait()
    {
        var clock = NewClock();
        using var sut = NewSpaced(clock);
        sut.ReadStarting();
        sut.Ring();
        var wait = sut.WaitAsync(CancellationToken.None);
        for (var i = 0; i < 10; i++)
        {
            clock.Advance(40.Milliseconds());
            sut.Ring();
            await StillWaitingAsync(wait);
        }

        clock.Advance(99.Milliseconds());
        await StillWaitingAsync(wait);
        clock.Advance(1.Milliseconds());
        await wait.WaitAsync(TestContext.Current.CancellationToken);

        sut.ReadStarting();
        sut.ObserveRead(fromOthers: true);
        await TimeOutAsync(sut, clock, 1.Seconds());
    }

    [Fact]
    public async Task A_doorbell_that_wakes_a_wait_in_progress_inside_the_least_time_is_held()
    {
        var clock = NewClock();
        using var sut = NewSpaced(clock);
        sut.ReadStarting();
        var wait = sut.WaitAsync(CancellationToken.None);
        clock.Advance(200.Milliseconds());

        sut.Ring();

        await clock.WhenTimerAsync(() => clock.HasTimerDueIn(300.Milliseconds()));
        clock.Advance(299.Milliseconds());
        await StillWaitingAsync(wait);
        clock.Advance(1.Milliseconds());
        await wait.WaitAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task A_doorbell_after_the_least_time_ends_the_wait_at_once()
    {
        var clock = NewClock();
        using var sut = NewSpaced(clock);
        sut.ReadStarting();
        var wait = sut.WaitAsync(CancellationToken.None);
        clock.Advance(500.Milliseconds());
        await StillWaitingAsync(wait);

        sut.Ring();

        await wait.WaitAsync(TestContext.Current.CancellationToken);
    }

    [Theory]
    [InlineData(0.0, 500)]
    [InlineData(0.5, 450)]
    [InlineData(1.0, 400)]
    public async Task A_held_wait_lasts_a_random_part_of_the_last_fifth_of_the_least_time(double drawn, int expected)
    {
        var clock = NewClock();
        using var sut = NewSpaced(clock, 500.Milliseconds(), spread: new Drawn(drawn));
        sut.ReadStarting();
        sut.Ring();

        var wait = sut.WaitAsync(CancellationToken.None);

        clock.NextTimerDueIn.Should().Be(expected.Milliseconds());
        clock.Advance(expected.Milliseconds());
        await wait.WaitAsync(TestContext.Current.CancellationToken);
    }

    [Theory]
    [InlineData(false, 0.0, 100)]
    [InlineData(false, 0.5, 90)]
    [InlineData(false, 1.0, 80)]
    [InlineData(true, 0.0, 1000)]
    [InlineData(true, 0.5, 900)]
    [InlineData(true, 1.0, 800)]
    public async Task A_poll_wait_lasts_a_random_part_of_the_last_fifth_of_its_interval(bool live, double drawn, int expected)
    {
        var clock = NewClock();
        using var sut = NewSpaced(clock, minReadInterval: null, live, new Drawn(drawn));

        var wait = sut.WaitAsync(CancellationToken.None);

        clock.NextTimerDueIn.Should().Be(expected.Milliseconds());
        clock.Advance(expected.Milliseconds());
        await wait.WaitAsync(TestContext.Current.CancellationToken);
    }

    [Theory]
    [InlineData(1.0, 1.0)]
    [InlineData(1.2, 1.2)]
    [InlineData(2.5, 2.5)]
    [InlineData(9.0, 9.0)]
    [InlineData(10.0, 9.0)]
    public async Task A_short_poll_wait_rounds_up_and_never_past_its_interval(double interval, double expected)
    {
        var clock = NewClock();
        using var sut = new SignalingFetchWaiter(TimeSpan.FromMilliseconds(interval), timeProvider: clock, spread: new Drawn(0.5));

        var wait = sut.WaitAsync(CancellationToken.None);

        clock.NextTimerDueIn.Should().Be(TimeSpan.FromMilliseconds(expected));
        clock.Advance(TimeSpan.FromMilliseconds(expected));
        await wait.WaitAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task A_doorbell_brings_a_read_no_later_than_the_poll_wait_it_ends()
    {
        var clock = NewClock();
        using var sut = NewSpaced(clock, 1.Seconds(), spread: new Drawn(1.0, 0.0));
        sut.ReadStarting();
        var wait = sut.WaitAsync(CancellationToken.None);
        clock.Advance(700.Milliseconds());
        // The poll wait also ends in 100 ms, so only the count tells the timer of the hold from its own.
        var timers = clock.TimersCreated;

        sut.Ring();

        await clock.WhenTimersCreatedAsync(timers);
        clock.NextTimerDueIn.Should().Be(100.Milliseconds());
        clock.Advance(100.Milliseconds());
        await wait.WaitAsync(TestContext.Current.CancellationToken);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Readers_that_start_together_drift_apart(bool rung)
    {
        const int Readers = 200;
        var reads = new int[10];
        for (var reader = 0; reader < Readers; reader++)
        {
            var clock = NewClock();
            using var sut = NewSpaced(clock, 1.Seconds(), spread: new Random(reader));
            var started = clock.GetTimestamp();
            while (clock.GetElapsedTime(started) is var at && at < 10.Seconds())
            {
                // The reads of the tenth second, in parts of 100 ms.
                if (at >= 9.Seconds())
                {
                    reads[(int)((at - 9.Seconds()) / 100.Milliseconds())]++;
                }

                sut.ReadStarting();
                if (rung)
                {
                    sut.Ring();
                }

                var wait = sut.WaitAsync(CancellationToken.None);
                clock.TryAdvanceToNextTimer().Should().BeTrue();
                await wait.WaitAsync(TestContext.Current.CancellationToken);
            }
        }

        reads.Sum().Should().BeInRange(Readers, Readers * 5 / 4);
        reads.Max().Should().BeLessThan(Readers / 4, "readers that stay together all read in the same tenth of a second");
    }

    [Theory]
    [InlineData(null)]
    [InlineData(0)]
    public async Task Without_a_least_time_a_doorbell_ends_the_wait_at_once(int? milliseconds)
    {
        var clock = NewClock();
        using var sut = NewSpaced(clock, milliseconds?.Milliseconds());
        sut.ReadStarting();
        sut.Ring();

        var wait = sut.WaitAsync(CancellationToken.None);

        wait.IsCompletedSuccessfully.Should().BeTrue();
        await wait;
    }

    [Fact]
    public async Task The_least_time_leaves_the_waits_without_a_doorbell_as_they_are()
    {
        var clock = NewClock();
        using var sut = NewSpaced(clock, live: false);
        sut.ReadStarting();
        await TimeOutAsync(sut, clock, 100.Milliseconds());

        sut.SetNotifyLive(true);
        foreach (var expected in new[] { 1, 2, 4, 5, 5 })
        {
            sut.ReadStarting();
            await TimeOutAsync(sut, clock, expected.Seconds());
            sut.ObserveRead(fromOthers: false).Should().Be(DoorbellHealth.Unchanged);
        }
    }

    [Fact]
    public async Task A_held_doorbell_counts_as_one_that_arrived_and_a_real_miss_still_counts()
    {
        var clock = NewClock();
        using var sut = NewSpaced(clock);
        await MissAsync();

        sut.ReadStarting();
        sut.Ring();
        await TimeOutAsync(sut, clock, 500.Milliseconds());
        sut.ObserveRead(fromOthers: true).Should().Be(DoorbellHealth.Unchanged);

        (await MissAsync()).Should().Be(DoorbellHealth.Unchanged, "the held doorbell arrived between the two misses");
        sut.Shortened.Should().BeFalse();
        (await MissAsync()).Should().Be(DoorbellHealth.Missed, "two entries in a row came unannounced");

        async Task<DoorbellHealth> MissAsync()
        {
            sut.ReadStarting();
            await TimeOutAsync(sut, clock, 1.Seconds());
            return sut.ObserveRead(fromOthers: true);
        }
    }

    [Fact]
    public async Task A_held_doorbell_brings_an_idle_stream_back_to_the_notified_interval()
    {
        var clock = NewClock();
        using var sut = NewSpaced(clock);
        await IdleAsync(sut, clock, 1, 2);

        sut.ReadStarting();
        sut.Ring();
        await TimeOutAsync(sut, clock, 500.Milliseconds());
        sut.ReadStarting();
        sut.ObserveRead(fromOthers: false).Should().Be(DoorbellHealth.Unchanged);

        await TimeOutAsync(sut, clock, 1.Seconds());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_signal_that_is_no_doorbell_ends_a_held_wait_at_once(bool losesTheSubscription)
    {
        var clock = NewClock();
        using var sut = NewSpaced(clock);
        sut.ReadStarting();
        sut.Ring();
        var wait = sut.WaitAsync(CancellationToken.None);
        await StillWaitingAsync(wait);

        if (losesTheSubscription)
        {
            sut.SetNotifyLive(false);
        }
        else
        {
            sut.Signal();
        }

        await wait.WaitAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task A_signal_behind_a_pending_doorbell_is_not_held_and_the_read_it_causes_answers_it()
    {
        var clock = NewClock();
        using var sut = NewSpaced(clock);
        sut.ReadStarting();
        sut.Ring();
        sut.Signal();
        await sut.WaitAsync(CancellationToken.None).WaitAsync(TestContext.Current.CancellationToken);

        sut.ReadStarting();
        sut.Ring();

        await TimeOutAsync(sut, clock, 500.Milliseconds());
    }

    [Fact]
    public async Task A_doorbell_before_the_first_read_or_in_a_retry_wait_is_not_held()
    {
        var clock = NewClock();
        using var sut = NewSpaced(clock);
        sut.Ring();
        await sut.WaitAsync(CancellationToken.None).WaitAsync(TestContext.Current.CancellationToken);

        sut.ReadStarting();
        sut.Ring();
        await sut.WaitAsync(30.Seconds(), CancellationToken.None).WaitAsync(TestContext.Current.CancellationToken);

        clock.TimersCreated.Should().Be(0, "a wait that holds a doorbell sets a timer");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_doorbell_is_held_no_longer_than_the_poll_interval_where_that_is_the_wait(bool shortened)
    {
        var clock = NewClock();
        using var sut = NewSpaced(clock, live: shortened);
        for (var i = 0; shortened && i < 2; i++)
        {
            await TimeOutAsync(sut, clock, 1.Seconds());
            sut.ObserveRead(fromOthers: true);
        }

        sut.Shortened.Should().Be(shortened);
        sut.ReadStarting();
        sut.Ring();

        await TimeOutAsync(sut, clock, 100.Milliseconds());
    }

    [Fact]
    public async Task A_cancelled_held_wait_throws_at_once()
    {
        using var sut = NewSpaced(NewClock());
        using var cts = new CancellationTokenSource();
        sut.ReadStarting();
        sut.Ring();
        var wait = sut.WaitAsync(cts.Token);
        await StillWaitingAsync(wait);

        await cts.CancelAsync();

        var thrown = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => wait);
        thrown.CancellationToken.Should().Be(cts.Token);
    }

    [Fact]
    public async Task A_disposed_waiter_holds_nothing()
    {
        var clock = NewClock();
        var sut = NewSpaced(clock);
        sut.ReadStarting();
        sut.Ring();
        sut.Dispose();

        await sut.WaitAsync(CancellationToken.None).WaitAsync(TestContext.Current.CancellationToken);

        clock.TimersCreated.Should().Be(0, "a wait that holds a doorbell sets a timer");
    }

    private static ManualTimeProvider NewClock() => new(DateTimeOffset.UnixEpoch);

    /// <summary>Polls at 100 ms, 1 s while live and up to 5 s when idle, with 500 ms as the least time between two reads.</summary>
    private static SignalingFetchWaiter NewSpaced(ManualTimeProvider clock, bool live = true) => NewSpaced(clock, 500.Milliseconds(), live);

    private static SignalingFetchWaiter NewSpaced(ManualTimeProvider clock, TimeSpan? minReadInterval, bool live = true, Random? spread = null)
    {
        var sut = new SignalingFetchWaiter(100.Milliseconds(), 1.Seconds(), clock, 5.Seconds(), minReadInterval, spread);
        sut.SetNotifyLive(live);
        return sut;
    }

    /// <summary>Runs one idle wait of each of <paramref name="seconds"/>: the wait times out and its read finds no entry of another node.</summary>
    private static async Task IdleAsync(SignalingFetchWaiter sut, ManualTimeProvider clock, params int[] seconds)
    {
        foreach (var expected in seconds)
        {
            await TimeOutAsync(sut, clock, expected.Seconds());
            sut.ObserveRead(fromOthers: false);
        }
    }

    private static async Task ShortenAsync(SignalingFetchWaiter sut, ManualTimeProvider clock)
    {
        for (var i = 0; i < 2; i++)
        {
            await TimeOutAsync(sut, clock, 5.Seconds());
            sut.ObserveRead(fromOthers: true);
        }

        sut.Shortened.Should().BeTrue();
    }

    /// <summary>Starts the idle wait and moves the clock to its end; a wait shorter or longer than <paramref name="interval"/> fails.</summary>
    private static async Task TimeOutAsync(SignalingFetchWaiter sut, ManualTimeProvider clock, TimeSpan interval)
    {
        var wait = sut.WaitAsync(CancellationToken.None);
        clock.Advance(interval - 1.Milliseconds());
        await StillWaitingAsync(wait);
        clock.Advance(1.Milliseconds());
        await wait.WaitAsync(TestContext.Current.CancellationToken);
    }

    private static Task StillWaitingAsync(Task wait)
    {
        wait.IsCompleted.Should().BeFalse();
        return Task.CompletedTask;
    }
}
