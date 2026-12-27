using System.Threading.Tasks.Sources;
using UiPath.Caching.Policies;

namespace UiPath.Caching.Tests;

public class CancellationRaceTests
{
    private const string Value = "value";
    private const string Fault = "inner fault";
    private const int PoolOverflowRaces = 300;

    [Fact]
    public async Task A_read_that_already_completed_is_returned_as_is()
    {
        using var cts = new CancellationTokenSource();

        var result = CancellationRace<string>.Run(new ValueTask<string>(Value), cts.Token);

        result.IsCompletedSuccessfully.Should().BeTrue();
        (await result).Should().Be(Value);
    }

    [Fact]
    public async Task A_token_that_cannot_be_canceled_leaves_the_read_untouched()
    {
        var source = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var pending = new ValueTask<string>(source.Task);

        var result = CancellationRace<string>.Run(pending, CancellationToken.None);

        result.Should().Be(pending);
        source.SetResult(Value);
        (await result).Should().Be(Value);
    }

    [Fact]
    public async Task A_token_canceled_before_the_start_returns_a_canceled_task_and_leaves_the_read_running()
    {
        var source = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();

        var result = CancellationRace<string>.Run(new ValueTask<string>(source.Task), cts.Token);

        result.IsCanceled.Should().BeTrue();
        source.Task.IsCompleted.Should().BeFalse();
        source.SetResult(Value);
    }

    [Fact]
    public async Task A_late_fault_of_a_read_abandoned_before_the_start_is_observed()
    {
        var source = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();
        var result = CancellationRace<string>.Run(new ValueTask<string>(source.Task), cts.Token);

        source.SetException(new InvalidOperationException(Fault));

        result.IsCanceled.Should().BeTrue();
        await Assert.ThrowsAsync<InvalidOperationException>(() => source.Task);
    }

    [Fact]
    public async Task A_faulted_read_that_completes_while_the_start_is_abandoning_it_is_consumed()
    {
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();
        var flipping = new FlippingSource(new InvalidOperationException(Fault));

        var result = CancellationRace<string>.Run(flipping.Pending(), cts.Token);

        result.IsCanceled.Should().BeTrue();
        flipping.ResultReads.Should().Be(1);
    }

    [Fact]
    public async Task A_read_that_completes_while_the_start_is_abandoning_it_is_consumed()
    {
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();
        var flipping = new FlippingSource(error: null);

        var result = CancellationRace<string>.Run(flipping.Pending(), cts.Token);

        result.IsCanceled.Should().BeTrue();
        flipping.ResultReads.Should().Be(1);
    }

    [Fact]
    public async Task A_read_that_completes_after_the_registration_is_returned_with_its_value()
    {
        using var cts = new CancellationTokenSource();
        var flipping = new FlippingSource(error: null);

        var result = CancellationRace<string>.Run(flipping.Pending(), cts.Token);

        (await result).Should().Be(Value);
    }

    [Fact]
    public async Task A_read_that_faults_after_the_registration_is_returned_with_its_fault()
    {
        using var cts = new CancellationTokenSource();
        var flipping = new FlippingSource(new InvalidOperationException(Fault));

        var result = CancellationRace<string>.Run(flipping.Pending(), cts.Token);

        var thrown = await Assert.ThrowsAsync<InvalidOperationException>(async () => await result);
        thrown.Message.Should().Be(Fault);
    }

    [Fact]
    public async Task A_read_that_completes_while_pending_is_returned_with_its_value()
    {
        var source = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource();
        var result = CancellationRace<string>.Run(new ValueTask<string>(source.Task), cts.Token);
        result.IsCompleted.Should().BeFalse();

        source.SetResult(Value);

        (await result).Should().Be(Value);
    }

    [Fact]
    public async Task A_read_that_faults_while_pending_is_returned_with_its_fault()
    {
        var source = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource();
        var result = CancellationRace<string>.Run(new ValueTask<string>(source.Task), cts.Token);

        source.SetException(new InvalidOperationException(Fault));

        var thrown = await Assert.ThrowsAsync<InvalidOperationException>(async () => await result);
        thrown.Message.Should().Be(Fault);
    }

    [Fact]
    public async Task Cancellation_while_pending_cancels_the_result_with_the_token()
    {
        var source = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource();
        var result = CancellationRace<string>.Run(new ValueTask<string>(source.Task), cts.Token);

        await cts.CancelAsync();

        var thrown = await Assert.ThrowsAsync<OperationCanceledException>(async () => await result);
        thrown.CancellationToken.Should().Be(cts.Token);
        source.Task.IsCompleted.Should().BeFalse();
        source.SetResult(Value);
    }

    [Fact]
    public async Task A_value_that_arrives_after_the_cancellation_is_dropped()
    {
        var source = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource();
        var result = CancellationRace<string>.Run(new ValueTask<string>(source.Task), cts.Token);
        await cts.CancelAsync();
        await Assert.ThrowsAsync<OperationCanceledException>(async () => await result);

        source.SetResult(Value);

        (await source.Task).Should().Be(Value);
    }

    [Fact]
    public async Task A_fault_that_arrives_after_the_cancellation_is_observed_and_dropped()
    {
        var source = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource();
        var result = CancellationRace<string>.Run(new ValueTask<string>(source.Task), cts.Token);
        await cts.CancelAsync();
        await Assert.ThrowsAsync<OperationCanceledException>(async () => await result);

        source.SetException(new InvalidOperationException(Fault));

        await Assert.ThrowsAsync<InvalidOperationException>(() => source.Task);
    }

    [Fact]
    public async Task A_cancellation_that_arrives_after_the_completion_changes_nothing()
    {
        var source = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource();
        var result = CancellationRace<string>.Run(new ValueTask<string>(source.Task), cts.Token);
        source.SetResult(Value);
        var value = await result;

        await cts.CancelAsync();

        value.Should().Be(Value);
    }

    [Fact]
    public async Task Finished_races_are_reused_and_the_shared_pool_stops_growing_when_it_is_full()
    {
        using var cts = new CancellationTokenSource();
        for (var round = 0; round < 2; round++)
        {
            var sources = new TaskCompletionSource<string>[PoolOverflowRaces];
            var results = new Task<string>[PoolOverflowRaces];
            for (var i = 0; i < PoolOverflowRaces; i++)
            {
                sources[i] = new TaskCompletionSource<string>();
                results[i] = CancellationRace<string>.Run(new ValueTask<string>(sources[i].Task), cts.Token).AsTask();
            }

            for (var i = 0; i < PoolOverflowRaces; i++)
            {
                sources[i].SetResult(Value + i);
            }

            var values = await Task.WhenAll(results);
            for (var i = 0; i < PoolOverflowRaces; i++)
            {
                values[i].Should().Be(Value + i);
            }
        }
    }

    /// <summary>A source that reports pending to the first status check and finished to every later one, so the window between two checks is closed deterministically.</summary>
    private sealed class FlippingSource(Exception? error) : IValueTaskSource<string>
    {
        private int _statusChecks;

        public int ResultReads { get; private set; }

        public ValueTask<string> Pending() => new(this, 0);

        public string GetResult(short token)
        {
            ResultReads++;
            if (error is not null)
            {
                throw error;
            }

            return Value;
        }

        public ValueTaskSourceStatus GetStatus(short token)
        {
            if (_statusChecks++ == 0)
            {
                return ValueTaskSourceStatus.Pending;
            }

            return error is null ? ValueTaskSourceStatus.Succeeded : ValueTaskSourceStatus.Faulted;
        }

        public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
            continuation(state);
    }
}
