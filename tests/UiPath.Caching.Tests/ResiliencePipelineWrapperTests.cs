using System.Threading.Tasks.Sources;
using Microsoft.Extensions.Logging.Abstractions;
using Polly;
using Polly.Timeout;
using UiPath.Caching.Policies;
using UiPath.Caching.Polly;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;
public class ResiliencePipelineWrapperTests(ITestContextAccessor testContextAccessor) : IAsyncLifetime
{
    private static readonly TimeSpan PipelineTimeout = TimeSpan.FromMilliseconds(100);
    private static readonly TimeSpan CallbackDuration = TimeSpan.FromSeconds(1);

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));

    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();
    private ResiliencePipelineFactory _resiliencePipelineFactory = default!;
    private int _boolCallCount = 0;
    private int _intCallCount = 0;

    [Fact]
    public async Task IntPipelineIsCached_same_default()
    {
        var sut = _fixture.Create<ResiliencePipelineWrapper>();
        await sut.ExecuteAsync(_ => new ValueTask<int>(1), 1, testContextAccessor.Current.CancellationToken);
        await sut.ExecuteAsync(_ => new ValueTask<int>(1), 1, testContextAccessor.Current.CancellationToken);
        _intCallCount.Should().Be(1);
    }

    [Fact]
    public async Task IntPipeline_different_default()
    {
        var sut = _fixture.Create<ResiliencePipelineWrapper>();
        await sut.ExecuteAsync(_ => new ValueTask<int>(1), 1, testContextAccessor.Current.CancellationToken);
        await sut.ExecuteAsync(_ => new ValueTask<int>(1), 2, testContextAccessor.Current.CancellationToken);
        _intCallCount.Should().Be(2);
    }

    [Fact]
    public async Task BoolPipeline_different_default()
    {
        var sut = _fixture.Create<ResiliencePipelineWrapper>();
        await sut.ExecuteAsync(_ => new ValueTask<bool>(false), false, testContextAccessor.Current.CancellationToken);
        await sut.ExecuteAsync(_ => new ValueTask<bool>(false), true, testContextAccessor.Current.CancellationToken);
        _boolCallCount.Should().Be(2);
    }

    [Fact]
    public async Task AllCached()
    {
        var sut = _fixture.Create<ResiliencePipelineWrapper>();
        await sut.ExecuteAsync(_ => new ValueTask<int>(1), 1, testContextAccessor.Current.CancellationToken);
        await sut.ExecuteAsync(_ => new ValueTask<int>(1), 1, testContextAccessor.Current.CancellationToken);
        await sut.ExecuteAsync(_ => new ValueTask<bool>(false), false, testContextAccessor.Current.CancellationToken);
        await sut.ExecuteAsync(_ => new ValueTask<bool>(false), false, testContextAccessor.Current.CancellationToken);
        _boolCallCount.Should().Be(1);
        _intCallCount.Should().Be(1);
    }

    [Fact]
    public async Task The_read_pipeline_abandons_a_callback_that_ignores_the_token()
    {
        var sut = CreateTimedSut(ResiliencePipelineNames.Read);
        var callback = new HeldCallback();

        try
        {
            var pending = sut.ExecuteAsync(callback.RunAsync, false, testContextAccessor.Current.CancellationToken).AsTask();

            await callback.Entered.WaitAsync(TestContext.Current.CancellationToken);
            _clock.Advance(PipelineTimeout);
            var act = async () => await pending;
            await act.Should().ThrowAsync<TimeoutRejectedException>();
            callback.Finished.Should().BeFalse("it did not wait for the callback to finish");
        }
        finally
        {
            callback.Release();
        }
    }

    [Theory]
    [InlineData(ResiliencePipelineNames.Write)]
    [InlineData("set-pop")]
    public async Task Other_pipelines_await_a_callback_that_ignores_the_token(string scope)
    {
        var sut = CreateTimedSut(scope);

        var result = await RunCallback(sut);

        result.Should().BeTrue("the pipeline returned only once the callback had finished");
    }

    [Fact]
    public async Task A_callback_that_finishes_inside_the_timeout_is_unaffected()
    {
        var sut = CreateTimedSut(ResiliencePipelineNames.Read);

        var result = await sut.ExecuteAsync(_ => new ValueTask<bool>(true), false, testContextAccessor.Current.CancellationToken);

        result.Should().BeTrue();
    }

    [Fact]
    public async Task An_announced_window_widens_the_timeout()
    {
        var sut = CreateTimedSut(ResiliencePipelineNames.Read, disruptionTimeout: TimeSpan.FromSeconds(3), disruptionInProgress: true, suggestedTimeout: TimeSpan.FromMilliseconds(120));

        var result = await RunCallback(sut);

        result.Should().BeTrue("the call outlived the configured timeout but not the one the disruption allows");
    }

    [Fact]
    public async Task A_disruption_with_no_announced_window_does_not_widen_even_when_configured()
    {
        // The Azure probe route: in progress, with no announced window.
        var sut = CreateTimedSut(ResiliencePipelineNames.Read, disruptionTimeout: TimeSpan.FromSeconds(3), disruptionInProgress: true, suggestedTimeout: null);

        var act = async () => await RunCallback(sut, timesOut: true);

        await act.Should().ThrowAsync<TimeoutRejectedException>();
    }

    [Fact]
    public async Task Outside_a_disruption_the_configured_timeout_still_applies()
    {
        var sut = CreateTimedSut(ResiliencePipelineNames.Read, disruptionTimeout: TimeSpan.FromSeconds(3), disruptionInProgress: false);

        var act = async () => await RunCallback(sut, timesOut: true);

        await act.Should().ThrowAsync<TimeoutRejectedException>();
    }

    [Fact]
    public async Task A_disruption_is_ignored_when_no_disruption_timeout_is_configured()
    {
        var sut = CreateTimedSut(ResiliencePipelineNames.Read, disruptionTimeout: null, disruptionInProgress: true);

        var act = async () => await RunCallback(sut, timesOut: true);

        await act.Should().ThrowAsync<TimeoutRejectedException>();
    }

    [Fact]
    public async Task The_tier_suggestion_stands_in_for_an_unconfigured_disruption_timeout()
    {
        var sut = CreateTimedSut(ResiliencePipelineNames.Read, disruptionInProgress: true, suggestedTimeout: TimeSpan.FromSeconds(3));

        var result = await RunCallback(sut);

        result.Should().BeTrue("the tier is already relaxing its own timeouts by that much");
    }

    [Fact]
    public async Task A_configured_disruption_timeout_wins_over_the_suggestion()
    {
        var sut = CreateTimedSut(
            ResiliencePipelineNames.Read,
            disruptionTimeout: TimeSpan.FromSeconds(3),
            disruptionInProgress: true,
            suggestedTimeout: TimeSpan.FromMilliseconds(120));

        var result = await RunCallback(sut);

        result.Should().BeTrue();
    }

    [Fact]
    public async Task A_suggestion_below_the_normal_timeout_never_shortens_it()
    {
        // The callback outlives the suggestion but not the configured timeout.
        var sut = CreateTimedSut(
            ResiliencePipelineNames.Read,
            disruptionInProgress: true,
            suggestedTimeout: TimeSpan.FromMilliseconds(1),
            requestTimeout: TimeSpan.FromSeconds(3));

        var result = await RunCallback(sut);

        result.Should().BeTrue();
    }

    public ValueTask DisposeAsync()
    {
        GC.SuppressFinalize(this);

        return ValueTask.CompletedTask;
    }

    public ValueTask InitializeAsync()
    {
        _resiliencePipelineFactory = Substitute.For<ResiliencePipelineFactory>(NullLoggerFactory.Instance, null, Substitute.For<IOptionsMonitor<ResiliencePoliciesOptions>>());
        _fixture.Inject(_resiliencePipelineFactory);
        _resiliencePipelineFactory.Create(Arg.Any<string>(), Arg.Any<bool>())
            .Returns(ctx =>
            {
                _boolCallCount++;
                return new ResiliencePipelineBuilder<bool>().Build();
            });
        _resiliencePipelineFactory.Create(Arg.Any<string>(), Arg.Any<int>())
            .Returns(ctx =>
            {
                _intCallCount++;
                return new ResiliencePipelineBuilder<int>().Build();
            });
        return ValueTask.CompletedTask;
    }

    [Fact]
    public async Task Caller_cancellation_also_abandons_the_callback()
    {
        // A long timeout, so only the caller's token can release it.
        var sut = CreateTimedSut(ResiliencePipelineNames.Read, requestTimeout: TimeSpan.FromMinutes(5));
        using var caller = new CancellationTokenSource();
        var callback = new HeldCallback();

        try
        {
            var pending = sut.ExecuteAsync(callback.RunAsync, false, caller.Token).AsTask();
            // Cancelled once running, or Polly would refuse the call up front.
            await callback.Entered.WaitAsync(TestContext.Current.CancellationToken);

            await caller.CancelAsync();

            var act = async () => await pending;
            await act.Should().ThrowAsync<OperationCanceledException>("the caller is released rather than waiting out the callback");
            callback.Finished.Should().BeFalse("it did not wait for the callback to finish");
        }
        finally
        {
            callback.Release();
        }
    }

    [Fact]
    public async Task Caller_cancellation_waits_for_the_callback_on_the_write_pipeline()
    {
        var sut = CreateTimedSut(ResiliencePipelineNames.Write, requestTimeout: TimeSpan.FromSeconds(30));
        using var caller = new CancellationTokenSource();

        var callback = new HeldCallback();
        var pending = sut.ExecuteAsync(callback.RunAsync, false, caller.Token).AsTask();
        await callback.Entered;
        await caller.CancelAsync();
        pending.IsCompleted.Should().BeFalse();
        callback.Release();

        (await pending).Should().BeTrue("the callback ran to its own completion");
    }

    [Fact]
    public async Task A_timed_out_read_is_not_retried()
    {
        var sut = CreateTimedSut(ResiliencePipelineNames.Read, retryCount: 1);
        var attempts = 0;

        var callback = new HeldCallback();
        var pending = sut.ExecuteAsync(
            token =>
            {
                Interlocked.Increment(ref attempts);
                return callback.RunAsync(token);
            },
            false,
            testContextAccessor.Current.CancellationToken).AsTask();
        await callback.Entered;
        _clock.Advance(PipelineTimeout);
        try
        {
            var act = async () => await pending;
            await act.Should().ThrowAsync<TimeoutRejectedException>();
        }
        finally
        {
            callback.Release();
        }
        attempts.Should().Be(1);
    }

    [Fact]
    public async Task Caller_cancellation_does_not_open_the_circuit()
    {
        var sut = CreateTimedSut(ResiliencePipelineNames.Read, requestTimeout: TimeSpan.FromSeconds(30), exceptionsAllowedBeforeBreaking: 2);
        for (var i = 0; i < 5; i++)
        {
            using var caller = new CancellationTokenSource();
            var callback = new HeldCallback();
            var pending = sut.ExecuteAsync(
                callback.RunAsync,
                false,
                caller.Token).AsTask();
            await callback.Entered.WaitAsync(TestContext.Current.CancellationToken);
            await caller.CancelAsync();
            var act = async () => await pending;
            await act.Should().ThrowAsync<OperationCanceledException>();
            callback.Release();
        }

        var result = await sut.ExecuteAsync(_ => new ValueTask<bool>(true), false, testContextAccessor.Current.CancellationToken);

        result.Should().BeTrue("an open circuit would have returned the fallback default instead");
    }

    [Fact]
    public async Task The_state_overload_hands_its_state_to_the_callback()
    {
        var sut = CreateTimedSut(ResiliencePipelineNames.Write);

        var result = await sut.ExecuteAsync(static (state, _) => new ValueTask<int>(state + 1), 41, 0, testContextAccessor.Current.CancellationToken);

        result.Should().Be(42);
    }

    [Fact]
    public async Task The_read_pipeline_abandons_a_state_callback_that_ignores_the_token()
    {
        var sut = CreateTimedSut(ResiliencePipelineNames.Read);
        var callback = new HeldCallback();
        var pending = sut.ExecuteAsync(static (state, token) => state.RunAsync(token), callback, false, testContextAccessor.Current.CancellationToken).AsTask();
        await callback.Entered;
        _clock.Advance(PipelineTimeout);
        try
        {
            var act = async () => await pending;
            await act.Should().ThrowAsync<TimeoutRejectedException>();
            callback.Finished.Should().BeFalse();
        }
        finally
        {
            callback.Release();
        }
    }

    [Fact]
    public async Task The_read_pipeline_races_a_pending_value_task_without_task_wrapping_allocations()
    {
        var readSut = CreateTimedSut(ResiliencePipelineNames.Read, requestTimeout: TimeSpan.FromMinutes(5));
        var writeSut = CreateTimedSut(ResiliencePipelineNames.Write, requestTimeout: TimeSpan.FromMinutes(5));
        var source = new ReusableValueTaskSource<int>();

        var writeBytes = await MeasureMinBytesAsync(writeSut, source);
        var readBytes = await MeasureMinBytesAsync(readSut, source);
        var raceBytes = await MeasureDirectRaceMinBytesAsync(source);

        // Polly's per-call timeout token allocates its registration table (176 B) on first registration; the race itself must allocate 0 B.
        raceBytes.Should().Be(0);
        (readBytes - writeBytes).Should().BeLessThanOrEqualTo(192, "abandonment should pool its cancellation race rather than wrapping every read in AsTask and WaitAsync");
    }

    [Fact]
    public async Task An_abandoned_read_observes_a_late_fault_without_affecting_subsequent_reads()
    {
        var sut = CreateTimedSut(ResiliencePipelineNames.Read);
        var abandoned = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var fault = new InvalidOperationException("late read failure");
        var unobserved = 0;
        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs args)
        {
            if (args.Exception.InnerExceptions.Contains(fault))
            {
                Interlocked.Increment(ref unobserved);
                args.SetObserved();
            }
        }

        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            var timedOut = sut.ExecuteAsync(_ => new ValueTask<int>(abandoned.Task), 0, testContextAccessor.Current.CancellationToken).AsTask();
            _clock.Advance(PipelineTimeout);
            var act = async () => await timedOut;
            await act.Should().ThrowAsync<TimeoutRejectedException>();

            var source = new ReusableValueTaskSource<int>();
            var next = sut.ExecuteAsync(_ => source.Pending(), 0, testContextAccessor.Current.CancellationToken);
            source.Complete(42);
            (await next).Should().Be(42);

            abandoned.SetException(fault);
            ForceFinalizers();

            Volatile.Read(ref unobserved).Should().Be(0);
            var afterFault = sut.ExecuteAsync(_ => source.Pending(), 0, testContextAccessor.Current.CancellationToken);
            source.Complete(99);
            (await afterFault).Should().Be(99);
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }
    }

    private static void ForceFinalizers()
    {
        for (var i = 0; i < 2; i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
        }
    }

    private static async Task<long> MeasureMinBytesAsync(ResiliencePipelineWrapper sut, ReusableValueTaskSource<int> source)
    {
        ValueTask<int> Callback(CancellationToken _) => source.Pending();
        for (var warmup = 0; warmup < 20; warmup++)
        {
            var warm = sut.ExecuteAsync(Callback, 0, CancellationToken.None);
            source.Complete(warmup);
            (await warm).Should().Be(warmup);
        }

        var minBytes = long.MaxValue;
        for (var i = 0; i < 100; i++)
        {
            var before = GC.GetAllocatedBytesForCurrentThread();
            var pending = sut.ExecuteAsync(Callback, 0, CancellationToken.None);
            var wasPending = !pending.IsCompleted;
            source.Complete(i);
            var value = await pending;
            var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
            wasPending.Should().BeTrue();
            value.Should().Be(i);
            source.Reset();
            minBytes = Math.Min(minBytes, allocated);
        }

        return minBytes;
    }

    private static async Task<long> MeasureDirectRaceMinBytesAsync(ReusableValueTaskSource<int> source)
    {
        using var cts = new CancellationTokenSource();
        using var anchor = cts.Token.Register(static () => { });
        for (var warmup = 0; warmup < 20; warmup++)
        {
            var warm = CancellationRace<int>.Run(source.Pending(), cts.Token);
            source.Complete(warmup);
            (await warm).Should().Be(warmup);
            source.Reset();
        }

        var minBytes = long.MaxValue;
        for (var i = 0; i < 100; i++)
        {
            var before = GC.GetAllocatedBytesForCurrentThread();
            var raced = CancellationRace<int>.Run(source.Pending(), cts.Token);
            var wasPending = !raced.IsCompleted;
            source.Complete(i);
            var value = await raced;
            var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
            wasPending.Should().BeTrue();
            value.Should().Be(i);
            source.Reset();
            minBytes = Math.Min(minBytes, allocated);
        }

        return minBytes;
    }

    private async Task<bool> RunCallback(ResiliencePipelineWrapper sut, bool timesOut = false)
    {
        var callback = new HeldCallback();
        var pending = sut.ExecuteAsync(callback.RunAsync, false, testContextAccessor.Current.CancellationToken).AsTask();
        await callback.Entered;
        _clock.Advance(CallbackDuration);
        try
        {
            if (!timesOut)
            {
                pending.IsCompleted.Should().BeFalse();
                callback.Release();
            }
            return await pending;
        }
        finally
        {
            callback.Release();
        }
    }

    private ResiliencePipelineWrapper CreateTimedSut(string scope, TimeSpan? disruptionTimeout = null, bool disruptionInProgress = false, TimeSpan? suggestedTimeout = null, TimeSpan? requestTimeout = null, int retryCount = 0, int exceptionsAllowedBeforeBreaking = 500)
    {
        var options = new ResiliencePoliciesOptions
        {
            RequestTimeout = requestTimeout ?? PipelineTimeout,
            RetryCount = retryCount,
            ExceptionsAllowedBeforeBreaking = exceptionsAllowedBeforeBreaking,
            TelemetryEnabled = false,
            DisruptionRequestTimeout = disruptionTimeout,
        };
        var monitor = Substitute.For<IOptionsMonitor<ResiliencePoliciesOptions>>();
        monitor.CurrentValue.Returns(_ => options);
        monitor.Get(Arg.Any<string>()).Returns(_ => options);
        var state = Substitute.For<IDisruptionState>();
        state.InProgress.Returns(disruptionInProgress);
        state.SuggestedTimeout.Returns(suggestedTimeout);

        return new(new ClockedResiliencePipelineFactory(NullLoggerFactory.Instance, null, monitor, _clock, state), scope);
    }

    /// <summary>A callback that ignores its token and runs until the test releases it, so "the caller did not wait for it" is checked by state, not by a clock a busy machine can stretch.</summary>
    private sealed class HeldCallback
    {
        private readonly TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private volatile bool _finished;

        public Task Entered => _entered.Task;

        public bool Finished => _finished;

#pragma warning disable S1172 // RunAsync is passed as a method group, so its signature is fixed.
        public async ValueTask<bool> RunAsync(CancellationToken _)
        {
            _entered.TrySetResult();
            await _release.Task.ConfigureAwait(false);
            _finished = true;
            return true;
        }
#pragma warning restore S1172

        public void Release() => _release.TrySetResult();
    }

    private sealed class ReusableValueTaskSource<T> : IValueTaskSource<T>
    {
        private ManualResetValueTaskSourceCore<T> _core;
        private bool _active;

        public ValueTask<T> Pending()
        {
            if (_active)
            {
                _core.Reset();
            }

            _active = true;
            return new ValueTask<T>(this, _core.Version);
        }

        public void Complete(T value) => _core.SetResult(value);

        public void Reset()
        {
            if (_active)
            {
                _core.Reset();
                _active = false;
            }
        }

        public T GetResult(short token) => _core.GetResult(token);

        public ValueTaskSourceStatus GetStatus(short token) => _core.GetStatus(token);

        public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
            _core.OnCompleted(continuation, state, token, flags);
    }
}
