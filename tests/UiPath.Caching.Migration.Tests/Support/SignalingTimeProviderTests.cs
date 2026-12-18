namespace UiPath.Caching.Migration.Tests.Support;

public sealed class SignalingTimeProviderTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_wait_for_a_delay_ignores_the_timer_of_a_cancellation_source_of_the_same_duration()
    {
        var wait = TimeSpan.FromSeconds(5);
        var clock = new SignalingTimeProvider(DateTimeOffset.UnixEpoch);
        using var cap = new CancellationTokenSource(wait, clock);

        using var bound = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        bound.CancelAfter(TimeSpan.FromMilliseconds(200));
        var cancelled = async () => await clock.WaitForDelayAsync(wait, bound.Token);
        await cancelled.Should().ThrowAsync<OperationCanceledException>("the cap is not a delay");

        using var timer = clock.CreateTimer(_ => { }, new object(), wait, Timeout.InfiniteTimeSpan);
        await clock.WaitForDelayAsync(wait, Ct);
        clock.Advance(wait);
        cap.IsCancellationRequested.Should().BeTrue();
    }

    [Fact]
    public async Task A_wait_for_a_timer_still_takes_the_timer_of_a_cancellation_source()
    {
        var wait = TimeSpan.FromSeconds(5);
        var clock = new SignalingTimeProvider(DateTimeOffset.UnixEpoch);
        using var cap = new CancellationTokenSource(wait, clock);

        var waiting = clock.WaitForTimerAsync(wait, Ct);
        await waiting;
        waiting.IsCompletedSuccessfully.Should().BeTrue("the timer of the cap counts as a timer");
    }
}
