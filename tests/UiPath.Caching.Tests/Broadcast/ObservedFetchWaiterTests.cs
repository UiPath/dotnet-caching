namespace UiPath.Caching.Tests.Broadcast;

public sealed class ObservedFetchWaiterTests
{
    private const string NeverRests = "the reader never came to rest";

    private readonly HandOffWaiter _signals = new();
    private readonly ObservedFetchWaiter _reader;

    public ObservedFetchWaiterTests() => _reader = new ObservedFetchWaiter(_signals);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public void A_wait_that_began_before_the_signal_of_a_read_does_not_answer_it()
    {
        Task? early = null;
        // The reader ends a read of its own and waits after the read was asked for, before its signal is out.
        _signals.BeforeSignal = () => early = _reader.WaitAsync(Ct);

        _ = _reader.ReadAsync();

        early!.IsCompleted.Should().BeTrue("the signal ends the wait that began before it");
        _reader.Unanswered.Should().Be(1, "the reader is about to read, so it is not idle");
        _reader.Idle.Should().BeFalse();
        WaitsAgain().IsCompleted.Should().BeFalse("no signal is left once the reader rests");
        _reader.Unanswered.Should().Be(0, "the reader read after the signal and waits again");
        _reader.Idle.Should().BeTrue();
    }

    [Fact]
    public void A_read_whose_signal_ended_an_earlier_wait_is_answered_by_the_wait_after_it()
    {
        var waiting = _reader.WaitAsync(Ct);
        Task? next = null;
        // The reader, woken by the signal, reads and waits again before the caller that signalled goes on.
        _signals.AfterSignal = () => next = _reader.WaitAsync(Ct);

        _ = _reader.ReadAsync();

        waiting.IsCompleted.Should().BeTrue("the signal ends the wait in progress");
        (next!.IsCompleted ? WaitsAgain() : next).IsCompleted.Should().BeFalse("no signal is left once the reader rests");
        _reader.Unanswered.Should().Be(0, "the reader read after the signal and waits again");
    }

    [Fact]
    public void An_idle_request_whose_step_came_before_the_wait_was_in_place_ends_that_wait()
    {
        Task? idle = null;
        // The reader counted the requests, then the caller asked and took its step, a clock advance, before the reader's
        // timer was in place: the step ended nothing, and nothing else would end the wait.
        _signals.BeforeWait = () =>
        {
            idle = _reader.NextIdleAsync();
            _signals.Step();
        };

        var wait = _reader.WaitAsync(Ct);

        wait.IsCompleted.Should().BeTrue("a request that came while the wait began ends it, since its step may have come too early");
        _reader.Unanswered.Should().Be(1, "the reader is about to read, so it is not idle");
        WaitsAgain().IsCompleted.Should().BeFalse("no signal is left once the reader rests");
        _reader.Unanswered.Should().Be(0, "the reader read after the request and waits again");
        idle!.IsFaulted.Should().BeFalse();
    }

    [Fact]
    public void An_idle_request_made_after_the_wait_was_in_place_leaves_it_to_the_callers_step()
    {
        var wait = _reader.WaitAsync(Ct);
        _ = _reader.NextIdleAsync();

        wait.IsCompleted.Should().BeFalse("nothing was signalled");
        _reader.Unanswered.Should().Be(1, "the wait began before the request");
        _signals.Step();
        wait.IsCompleted.Should().BeTrue("the caller's step ends the wait in progress");
        WaitsAgain().IsCompleted.Should().BeFalse();
        _reader.Unanswered.Should().Be(0, "the reader waits again after the caller's step");
    }

    [Fact]
    public void An_idle_request_after_a_take_over_is_answered_though_the_reader_began_its_wait_on_the_inner_waiter()
    {
        _reader.TakeOver();
        var idle = _reader.NextIdleAsync();
        // The caller's step comes before the timer of the wait the reader began on the inner waiter, before the take-over.
        _signals.Step();

        _signals.WaitAsync(Ct).IsCompleted.Should().BeTrue("the take-over ends the wait the observer cannot see");
        WaitsAgain().IsCompleted.Should().BeFalse("no signal is left once the reader rests");
        _reader.Unanswered.Should().Be(0, "the reader read after the request and waits here");
        idle.IsFaulted.Should().BeFalse();
    }

    /// <summary>The reader's loop: it waits again after each wait that ended, until one stays.</summary>
    private Task WaitsAgain()
    {
        for (var lap = 0; lap < 3; lap++)
        {
            var wait = _reader.WaitAsync(Ct);
            if (!wait.IsCompleted)
            {
                return wait;
            }
        }

        throw new InvalidOperationException(NeverRests);
    }

    /// <summary>Wakes as the topic's waiter does: a signal ends the wait in progress or is kept for the next one, one at most. Each hook runs once.</summary>
    private sealed class HandOffWaiter : IFetchWaiter
    {
        private TaskCompletionSource? _wait;
        private bool _kept;

        public Action? BeforeSignal { get; set; }

        public Action? AfterSignal { get; set; }

        public Action? BeforeWait { get; set; }

        public bool ObservesReads => false;

        public bool DoorbellLive => false;

        public bool PollRanOut => false;

        public void ReadStarting()
        {
        }

        public Task WaitAsync(CancellationToken cancellationToken) => Wait();

        public Task WaitAsync(TimeSpan timeout, CancellationToken cancellationToken) => Wait();

        public void Signal()
        {
            Take(BeforeSignal, () => BeforeSignal = null);
            if (_wait is { } wait)
            {
                _wait = null;
                wait.SetResult();
            }
            else
            {
                _kept = true;
            }

            Take(AfterSignal, () => AfterSignal = null);
        }

        /// <summary>Ends the wait in progress and keeps nothing for the next one, as a clock advance does.</summary>
        public void Step()
        {
            if (_wait is { } wait)
            {
                _wait = null;
                wait.SetResult();
            }
        }

        public DoorbellHealth ObserveRead(bool fromOthers) => DoorbellHealth.Unchanged;

        public void Dispose()
        {
        }

        private static void Take(Action? hook, Action clear)
        {
            clear();
            hook?.Invoke();
        }

        private Task Wait()
        {
            Take(BeforeWait, () => BeforeWait = null);
            if (_kept)
            {
                _kept = false;
                return Task.CompletedTask;
            }

            _wait = new TaskCompletionSource();
            return _wait.Task;
        }
    }
}
