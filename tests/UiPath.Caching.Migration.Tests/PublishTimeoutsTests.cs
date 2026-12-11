namespace UiPath.Caching.Migration.Tests;

public sealed class PublishTimeoutsTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task The_last_completion_disarms_the_timer_before_the_caller_is_released()
    {
        var clock = new ObservedClock();
        using var timeouts = new PublishTimeouts(clock);
        var publish = new TaskCompletionSource<bool>();

        var wait = timeouts.WaitAsync(new ValueTask<bool>(publish.Task), Timeout).AsTask();
        clock.Watch(wait);
        clock.Inner.TimerCount.Should().Be(1);
        publish.SetResult(true);

        (await wait.WaitAsync(TestContext.Current.CancellationToken)).Should().BeTrue();
        clock.Inner.TimerCount.Should().Be(0);
        clock.CompletedAtChange.Should().Equal(false);
    }

    [Fact]
    public async Task A_completion_re_arms_the_timer_for_the_next_deadline_before_the_caller_is_released()
    {
        var clock = new ObservedClock();
        using var timeouts = new PublishTimeouts(clock);
        var first = new TaskCompletionSource<bool>();
        var second = new TaskCompletionSource<bool>();

        var firstWait = timeouts.WaitAsync(new ValueTask<bool>(first.Task), Timeout).AsTask();
        clock.Inner.Advance(TimeSpan.FromSeconds(2));
        var secondWait = timeouts.WaitAsync(new ValueTask<bool>(second.Task), Timeout).AsTask();
        clock.Watch(firstWait);
        first.SetResult(true);

        (await firstWait.WaitAsync(TestContext.Current.CancellationToken)).Should().BeTrue();
        clock.Inner.HasTimerDueIn(Timeout).Should().BeTrue();
        clock.CompletedAtChange.Should().Equal(false);
        secondWait.IsCompleted.Should().BeFalse();
    }

    [Fact]
    public async Task An_expiry_re_arms_the_timer_before_the_caller_is_released()
    {
        var clock = new ObservedClock();
        using var timeouts = new PublishTimeouts(clock);
        var first = new TaskCompletionSource<bool>();
        var second = new TaskCompletionSource<bool>();

        var firstWait = timeouts.WaitAsync(new ValueTask<bool>(first.Task), Timeout).AsTask();
        clock.Inner.Advance(TimeSpan.FromSeconds(2));
        var secondWait = timeouts.WaitAsync(new ValueTask<bool>(second.Task), Timeout).AsTask();
        clock.Watch(firstWait);
        clock.Inner.Advance(Timeout - TimeSpan.FromSeconds(2));

        (await firstWait.WaitAsync(TestContext.Current.CancellationToken)).Should().BeFalse();
        clock.Inner.HasTimerDueIn(TimeSpan.FromSeconds(2)).Should().BeTrue();
        clock.CompletedAtChange.Should().Equal(false);
        secondWait.IsCompleted.Should().BeFalse();
    }

    private sealed class ObservedClock : TimeProvider
    {
        private Task? _watched;

        public ManualTimeProvider Inner { get; } = new(DateTimeOffset.UnixEpoch);

        public List<bool> CompletedAtChange { get; } = [];

        public override long TimestampFrequency => Inner.TimestampFrequency;

        public void Watch(Task watched)
        {
            _watched = watched;
        }

        public override long GetTimestamp() => Inner.GetTimestamp();

        public override DateTimeOffset GetUtcNow() => Inner.GetUtcNow();

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) =>
            new ObservedTimer(this, Inner.CreateTimer(callback, state, dueTime, period));

        private sealed class ObservedTimer(ObservedClock owner, ITimer inner) : ITimer
        {
            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                if (owner._watched is { } watched)
                {
                    owner.CompletedAtChange.Add(watched.IsCompleted);
                }

                return inner.Change(dueTime, period);
            }

            public void Dispose() => inner.Dispose();

            public ValueTask DisposeAsync() => inner.DisposeAsync();
        }
    }
}
