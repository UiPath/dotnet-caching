using UiPath.Caching.FeatureFlags;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.FeatureFlags;

public sealed class PolledFlagTests
{
    private static readonly TimeSpan Interval = TimeSpan.FromSeconds(2);

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 12, 2, 0, 0, 0, TimeSpan.Zero));

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Before_the_first_read_the_value_is_false_and_nothing_has_been_read()
    {
        var reads = new Reads { Value = true };
        await using var sut = new PolledFlag(reads.ReadAsync, Interval, _clock);

        sut.Value.Should().BeFalse();
        sut.Read.Should().BeFalse();
        sut.LastReadFailed.Should().BeFalse();
        reads.Count.Should().Be(0);
    }

    [Fact]
    public async Task Start_reads_at_once_without_waiting_for_the_first_interval()
    {
        var reads = new Reads { Value = true };
        await using var sut = new PolledFlag(reads.ReadAsync, Interval, _clock);

        sut.Start(Ct);
        await sut.FirstRefresh.WaitAsync(Ct);

        sut.Value.Should().BeTrue();
        sut.Read.Should().BeTrue();
        reads.Count.Should().Be(1);
    }

    [Fact]
    public async Task The_first_refresh_waits_for_a_read_that_has_not_returned()
    {
        var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var sut = new PolledFlag(_ => new ValueTask<bool>(release.Task), Interval, _clock);

        sut.Start(Ct);

        sut.FirstRefresh.IsCompleted.Should().BeFalse();
        sut.Read.Should().BeFalse();
        release.SetResult(true);
        await sut.FirstRefresh.WaitAsync(Ct);
        sut.Value.Should().BeTrue();
    }

    [Fact]
    public async Task The_value_follows_the_source_one_interval_later_and_each_change_is_announced_once()
    {
        var reads = new Reads { Value = true };
        var signal = new TestSignal();
        var changes = 0;
        await using var sut = new PolledFlag(reads.ReadAsync, Interval, _clock);
        sut.Changed += () =>
        {
            Interlocked.Increment(ref changes);
            signal.Pulse();
        };

        sut.Start(Ct);
        await sut.FirstRefresh.WaitAsync(Ct);
        reads.Value = false;
        sut.Value.Should().BeTrue("the source changed but no poll has run");
        _clock.Advance(Interval);
        await signal.UntilAsync(() => !sut.Value, Ct);

        changes.Should().Be(2);
    }

    [Fact]
    public async Task A_refresh_reports_the_first_read_and_a_change_of_value_or_of_failure_and_nothing_else()
    {
        var reads = new Reads();
        var changes = 0;
        await using var sut = new PolledFlag(reads.ReadAsync, Interval, _clock);
        sut.Changed += () => changes++;

        (await sut.RefreshAsync(Ct)).Should().BeTrue("the first successful read is a change even when it reads false");
        sut.Read.Should().BeTrue();
        (await sut.RefreshAsync(Ct)).Should().BeFalse();
        reads.Value = true;
        (await sut.RefreshAsync(Ct)).Should().BeTrue();
        (await sut.RefreshAsync(Ct)).Should().BeFalse();

        changes.Should().Be(2);
    }

    [Fact]
    public async Task A_read_that_throws_keeps_the_value_and_marks_the_failure_until_a_read_succeeds()
    {
        var reads = new Reads { Value = true };
        var changes = 0;
        await using var sut = new PolledFlag(reads.ReadAsync, Interval, _clock);
        sut.Changed += () => changes++;
        await sut.RefreshAsync(Ct);

        reads.Fails = true;
        (await sut.RefreshAsync(Ct)).Should().BeTrue();
        (await sut.RefreshAsync(Ct)).Should().BeFalse("the streak goes on");

        sut.Value.Should().BeTrue("the last successful read stands");
        sut.LastReadFailed.Should().BeTrue();
        sut.LastFailure.Should().BeOfType<InvalidOperationException>();
        reads.Fails = false;
        reads.Value = false;
        (await sut.RefreshAsync(Ct)).Should().BeTrue();
        sut.LastReadFailed.Should().BeFalse();
        sut.LastFailure.Should().BeNull();
        sut.Value.Should().BeFalse();
        changes.Should().Be(3, "the first value, the start of the failure and its end with a new value");
    }

    [Fact]
    public async Task A_first_read_that_throws_leaves_the_flag_unread_and_failed()
    {
        var reads = new Reads { Fails = true };
        await using var sut = new PolledFlag(reads.ReadAsync, Interval, _clock);

        (await sut.RefreshAsync(Ct)).Should().BeTrue();

        sut.Read.Should().BeFalse();
        sut.LastReadFailed.Should().BeTrue();
        sut.Value.Should().BeFalse();
    }

    [Fact]
    public async Task A_read_cancelled_by_the_given_token_is_not_a_failure()
    {
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();
        await using var sut = new PolledFlag(ValueTask.FromCanceled<bool>, Interval, _clock);

        var refresh = async () => await sut.RefreshAsync(cancelled.Token);

        await refresh.Should().ThrowAsync<OperationCanceledException>();
        sut.LastReadFailed.Should().BeFalse();
    }

    [Fact]
    public async Task Cancelling_the_start_token_stops_the_loop()
    {
        var reads = new Reads();
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var sut = new PolledFlag(reads.ReadAsync, Interval, _clock);
        sut.Start(stop.Token);
        await sut.FirstRefresh.WaitAsync(Ct);

        await stop.CancelAsync();
        await sut.DisposeAsync();
        var seen = reads.Count;
        _clock.Advance(Interval.Multiply(3));

        reads.Count.Should().Be(seen);
    }

    [Fact]
    public async Task Disposing_stops_the_loop_and_a_flag_that_never_started_disposes_too()
    {
        var reads = new Reads();
        var started = new PolledFlag(reads.ReadAsync, Interval, _clock);
        started.Start(Ct);
        await started.FirstRefresh.WaitAsync(Ct);
        await started.DisposeAsync();
        var seen = reads.Count;
        _clock.Advance(Interval.Multiply(3));
        var idle = new PolledFlag(reads.ReadAsync, Interval, _clock);

        await idle.DisposeAsync();

        reads.Count.Should().Be(seen);
    }

    [Fact]
    public async Task A_handler_that_throws_does_not_end_the_polling()
    {
        var reads = new Reads { Value = true };
        var signal = new TestSignal();
        await using var sut = new PolledFlag(reads.ReadAsync, Interval, _clock);
        sut.Changed += signal.Pulse;
        sut.Changed += () => throw new InvalidOperationException("handler");

        sut.Start(Ct);
        await sut.FirstRefresh.WaitAsync(Ct);
        reads.Value = false;
        _clock.Advance(Interval);

        await signal.UntilAsync(() => !sut.Value, Ct);

        sut.Value.Should().BeFalse();
    }

    [Fact]
    public async Task Starting_twice_fails()
    {
        var reads = new Reads();
        await using var sut = new PolledFlag(reads.ReadAsync, Interval, _clock);
        sut.Start(Ct);

        var again = () => sut.Start(Ct);

        again.Should().Throw<InvalidOperationException>();
    }

    private sealed class Reads
    {
        private int _count;

        public bool Value { get; set; }

        public bool Fails { get; set; }

        public int Count => Volatile.Read(ref _count);

        public ValueTask<bool> ReadAsync(CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _count);
            return Fails ? throw new InvalidOperationException("source down") : ValueTask.FromResult(Value);
        }
    }
}
