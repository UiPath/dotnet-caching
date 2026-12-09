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
    public void An_idle_request_that_signals_nothing_leaves_a_wait_that_began_before_it_in_place()
    {
        // Asked for once the reader's wait began: the caller's own step, a clock advance or a doorbell, is what ends that wait.
        _signals.AfterWait = () => _ = _reader.NextIdleAsync();

        var wait = _reader.WaitAsync(Ct);

        wait.IsCompleted.Should().BeFalse("nothing was signalled");
        _reader.Unanswered.Should().Be(1, "the wait began before the request");
        _signals.Signal();
        WaitsAgain().IsCompleted.Should().BeFalse();
        _reader.Unanswered.Should().Be(0, "the reader waits again after the caller's step");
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

        public Action? AfterWait { get; set; }

        public bool ObservesReads => false;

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
            if (_kept)
            {
                _kept = false;
                return Task.CompletedTask;
            }

            _wait = new TaskCompletionSource();
            var wait = _wait.Task;
            Take(AfterWait, () => AfterWait = null);
            return wait;
        }
    }
}
