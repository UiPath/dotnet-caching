using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Policies;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Policies;

/// <summary>What only the built-in pipeline does: its exceptions, its telemetry, its pooling and its cost.</summary>
public class DefaultResiliencePipelineTests
{
    private static readonly TimeSpan RequestTimeout = TimeSpan.FromSeconds(1);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("READ")]
    [InlineData("set-pop")]
    public void Only_read_and_write_get_a_pipeline(string? name)
    {
        var sut = Provider(RealClock.Instance);

        sut.Get(name).Should().BeSameAs(EmptyResiliencePipeline.Instance);
        sut.Get(ResiliencePipelineNames.Read).Should().BeOfType<DefaultResiliencePipeline>().And.BeSameAs(sut.Get(ResiliencePipelineNames.Read));
        sut.Get(ResiliencePipelineNames.Write).Should().BeOfType<DefaultResiliencePipeline>().And.NotBeSameAs(sut.Get(ResiliencePipelineNames.Read));
    }

    [Fact]
    public async Task Its_own_timeout_is_a_TimeoutException_and_not_the_clients()
    {
        var rig = new ResiliencePipelineRig(PipelineKind.BuiltIn);

        var pending = rig.Start(new HeldCall().RunAsync);
        rig.Clock.Advance(RequestTimeout);

        var thrown = (await pending.Invoking(p => p).Should().ThrowAsync<TimeoutException>()).Which;
        thrown.Should().BeOfType<TimeoutException>().And.NotBeAssignableTo<RedisTimeoutException>();
        thrown.InnerException.Should().BeAssignableTo<OperationCanceledException>();
    }

    [Fact]
    public async Task A_failure_reaches_the_caller_as_thrown()
    {
        var rig = new ResiliencePipelineRig(PipelineKind.BuiltIn, o => o.RetryCount = 0);
        var failure = new RedisTimeoutException(CommandFlags.None, "client timeout", CommandStatus.WaitingToBeSent);

        var thrown = (await rig.Start(_ => ThrowFromHere(failure)).Invoking(p => p).Should().ThrowAsync<RedisTimeoutException>()).Which;

        thrown.Should().BeSameAs(failure);
        thrown.StackTrace.Should().Contain(nameof(ThrowFromHere));
    }

    [Fact]
    public async Task A_callback_that_completes_at_once_starts_no_timer_and_registers_nothing()
    {
        var rig = new ResiliencePipelineRig(PipelineKind.BuiltIn);
        using var caller = new CancellationTokenSource();
        await rig.RunAsync(_ => new ValueTask<int>(1), token: caller.Token);
        var armed = false;
        rig.Clock.TimerScheduled += () => armed |= rig.Clock.HasTimers;

        await rig.RunAsync(_ => new ValueTask<int>(1), token: caller.Token);

        armed.Should().BeFalse();
    }

    [Fact]
    public async Task The_time_a_callback_blocks_before_it_returns_counts_towards_the_timeout()
    {
        var rig = new ResiliencePipelineRig(PipelineKind.BuiltIn);

        var pending = rig.Start(_ =>
        {
            rig.Clock.Advance(TimeSpan.FromMilliseconds(600));
            return new ValueTask<int>(new TaskCompletionSource<int>().Task);
        });
        rig.Clock.Advance(TimeSpan.FromMilliseconds(399));
        pending.IsCompleted.Should().BeFalse();
        rig.Clock.Advance(TimeSpan.FromMilliseconds(1));

        (await ResiliencePipelineRig.NameAsync(pending)).Should().Be(ResiliencePipelineRig.TimedOut);
    }

    [Fact]
    public async Task A_callback_that_blocks_past_the_timeout_times_out_when_it_goes_pending()
    {
        var rig = new ResiliencePipelineRig(PipelineKind.BuiltIn);

        var outcome = await rig.RunAsync(_ =>
        {
            rig.Clock.Advance(RequestTimeout * 2);
            return new ValueTask<int>(new TaskCompletionSource<int>().Task);
        });

        outcome.Should().Be(ResiliencePipelineRig.TimedOut);
        rig.Clock.HasTimers.Should().BeFalse();
    }

    [Fact]
    public async Task A_timeout_longer_than_a_timer_can_hold_is_accepted()
    {
        var rig = new ResiliencePipelineRig(PipelineKind.BuiltIn, o => o.RequestTimeout = TimeSpan.MaxValue);
        var held = new HeldCall();

        var pending = rig.Start(held.RunAsync);
        rig.Clock.Advance(TimeSpan.FromDays(1));
        held.Succeed(2);

        (await ResiliencePipelineRig.NameAsync(pending)).Should().Be("value 2");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_abandoned_read_that_ends_late_leaves_the_next_reads_alone(bool fails)
    {
        // The timeout sources and the races come from pools every pipeline shares; the second one never times out here.
        var sut = Provider(RealClock.Instance, o => o.RequestTimeout = TimeSpan.FromMilliseconds(30)).Get(ResiliencePipelineNames.Read);
        var patient = Provider(RealClock.Instance, o => o.RequestTimeout = TimeSpan.FromMinutes(5)).Get(ResiliencePipelineNames.Read);
        var unobserved = 0;
        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs args)
        {
            if (args.Exception.InnerExceptions.Any(e => e is LateFaultException))
            {
                Interlocked.Increment(ref unobserved);
                args.SetObserved();
            }
        }

        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            for (var round = 0; round < 20; round++)
            {
                var abandoned = new HeldCall();
                (await ResiliencePipelineRig.NameAsync(sut.ExecuteAsync(abandoned.RunAsync, -1, Ct).AsTask())).Should().Be(ResiliencePipelineRig.TimedOut);

                var next = new HeldCall();
                var pending = patient.ExecuteAsync(next.RunAsync, -1, Ct).AsTask();
                if (fails)
                {
                    abandoned.Fail(new LateFaultException());
                }
                else
                {
                    abandoned.Succeed(1000 + round);
                }

                next.Token.IsCancellationRequested.Should().BeFalse("the token of a call that timed out is never handed out again");
                next.Succeed(round);
                (await ResiliencePipelineRig.NameAsync(pending)).Should().Be($"value {round}");
            }

            for (var i = 0; i < 2; i++)
            {
                GC.Collect();
                GC.WaitForPendingFinalizers();
            }

            Volatile.Read(ref unobserved).Should().Be(0);
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }
    }

    [Fact]
    public async Task A_caller_that_cancels_after_its_call_ended_does_not_reach_the_next_call()
    {
        var sut = Provider(RealClock.Instance, o => o.RequestTimeout = TimeSpan.FromMinutes(1)).Get(ResiliencePipelineNames.Read);
        for (var round = 0; round < 20; round++)
        {
            using var caller = new CancellationTokenSource();
            var first = new HeldCall();
            var pending = sut.ExecuteAsync(first.RunAsync, -1, caller.Token).AsTask();
            first.Succeed(round);
            (await pending).Should().Be(round);

            var next = new HeldCall();
            var following = sut.ExecuteAsync(next.RunAsync, -1, Ct).AsTask();
            await caller.CancelAsync();
            next.Token.IsCancellationRequested.Should().BeFalse();
            next.Succeed(-round);
            (await following).Should().Be(-round);
        }
    }

    [Fact]
    public async Task Events_are_reported_and_a_call_that_succeeds_reports_nothing()
    {
        var rig = new ResiliencePipelineRig(PipelineKind.BuiltIn, o => o.ExceptionsAllowedBeforeBreaking = 2);

        await rig.RunAsync(_ => new ValueTask<int>(1));
        rig.Telemetry.Events.Should().BeEmpty();
        await rig.RunAsync(_ => throw new InvalidOperationException());
        await rig.RunAsync(_ => new ValueTask<int>(1));
        rig.Clock.Advance(TimeSpan.FromSeconds(10));
        await rig.RunAsync(_ => new ValueTask<int>(1));
        await rig.RunOnClockAsync(new HeldCall().RunAsync);

        rig.Telemetry.Events.Select(e => e.Name).Should().Equal(
            "uipath.caching.resilience.retried",
            "uipath.caching.resilience.circuit_opened",
            "uipath.caching.resilience.fallback",
            "uipath.caching.resilience.circuit_half_opened",
            "uipath.caching.resilience.circuit_closed",
            "uipath.caching.resilience.timed_out");
        rig.Telemetry.Events.Single(e => e.Name.EndsWith("fallback", StringComparison.Ordinal)).Metrics.Should().Equal(new Dictionary<string, double> { ["count"] = 1 });
        rig.Telemetry.Events.Should().AllSatisfy(e => e.Properties.Should().Equal(new Dictionary<string, string> { ["pipeline"] = ResiliencePipelineNames.Read }));
        rig.Telemetry.Metrics.Should().BeEmpty();
        rig.Telemetry.Dependencies.Should().BeEmpty();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_calls_an_open_circuit_refuses_are_reported_at_its_start_and_once_at_its_end(bool probeSucceeds)
    {
        var rig = new ResiliencePipelineRig(PipelineKind.BuiltIn, o => { o.ExceptionsAllowedBeforeBreaking = 2; o.RetryCount = 0; });
        await rig.RunAsync(_ => throw new InvalidOperationException());
        await rig.RunAsync(_ => throw new InvalidOperationException());

        for (var i = 0; i < 1000; i++)
        {
            (await rig.RunAsync(_ => new ValueTask<int>(1))).Should().Be("value -1");
        }

        Fallbacks().Should().Equal(1);
        rig.Logs.Count(l => l.Contains("OnFallback")).Should().Be(1);
        rig.Clock.Advance(TimeSpan.FromSeconds(10));
        await rig.RunAsync(_ => probeSucceeds ? new ValueTask<int>(1) : throw new InvalidOperationException());

        Fallbacks().Should().Equal(1, 999);
        rig.Logs.Count(l => l.Contains("OnFallback")).Should().Be(2);

        IEnumerable<double> Fallbacks() => rig.Telemetry.Events.Where(e => e.Name == "uipath.caching.resilience.fallback").Select(e => e.Metrics!["count"]);
    }

    [Fact]
    public async Task With_telemetry_off_the_warnings_stay()
    {
        var rig = new ResiliencePipelineRig(PipelineKind.BuiltIn, o => o.TelemetryEnabled = false);

        await rig.RunAsync(_ => throw new InvalidOperationException());

        rig.Telemetry.Events.Should().BeEmpty();
        rig.Logs.Should().Equal("Warning: OnRetry, Attempt: 0");
    }

    [Theory]
    [InlineData(ResiliencePipelineNames.Read)]
    [InlineData(ResiliencePipelineNames.Write)]
    public void A_warm_call_that_completes_at_once_allocates_nothing(string name)
    {
#if DEBUG
        Assert.Skip("Allocation pins are measured in Release.");
#endif
        var sut = Provider(RealClock.Instance).Get(name);

#pragma warning disable CA2012 // the call has completed, and an await would add the test's own allocations
        LowestBytes(() => sut.ExecuteAsync(static (state, _) => new ValueTask<int>(state), 5, -1, CancellationToken.None).GetAwaiter().GetResult())
            .Should().Be(0);
#pragma warning restore CA2012
    }

    [Theory]
    [InlineData(ResiliencePipelineNames.Read)]
    [InlineData(ResiliencePipelineNames.Write)]
    public void A_warm_call_that_waits_allocates_nothing(string name)
    {
#if DEBUG
        Assert.Skip("Allocation pins are measured in Release.");
#endif
        var sut = Provider(RealClock.Instance, o => o.RequestTimeout = TimeSpan.FromMinutes(5)).Get(name);
        var source = new ManualSource();
        using var caller = new CancellationTokenSource();
        using var anchor = caller.Token.Register(static () => { });

        LowestBytes(() =>
        {
            var pending = sut.ExecuteAsync(static (state, _) => state.Pending(), source, -1, caller.Token);
            source.Complete(3);
            return pending.GetAwaiter().GetResult();
        }).Should().Be(0);
    }

    [Fact]
    public void A_warm_call_with_the_default_of_an_anchored_read_allocates_nothing()
    {
#if DEBUG
        Assert.Skip("Allocation pins are measured in Release.");
#endif
        var sut = Provider(RealClock.Instance).Get(ResiliencePipelineNames.Read);

#pragma warning disable CA2012 // the call has completed, and an await would add the test's own allocations
        LowestBytes(() => sut.ExecuteAsync(static (state, _) => new ValueTask<(RedisValue Value, KeyLife Life)>((RedisValue.Null, state)), KeyLife.Judged, (RedisValue.Null, KeyLife.Unknown), CancellationToken.None).GetAwaiter().GetResult().Item1.IsNull ? 1 : 0)
            .Should().Be(0);
#pragma warning restore CA2012
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_call_admitted_before_the_circuit_opened_does_not_settle_the_probe(bool succeeds)
    {
        var rig = new ResiliencePipelineRig(
            PipelineKind.BuiltIn,
            o =>
            {
                o.ExceptionsAllowedBeforeBreaking = 2;
                o.RetryCount = 0;
                o.RequestTimeout = null;
            },
            ResiliencePipelineNames.Write);
        var early = new HeldCall();
        var earlyCall = rig.Start(early.RunAsync);
        for (var i = 0; i < 2; i++)
        {
            (await rig.RunAsync(_ => throw new InvalidOperationException("boom"))).Should().Be("InvalidOperationException boom");
        }

        rig.Clock.Advance(TimeSpan.FromSeconds(10));
        var probe = new HeldCall();
        var probeCall = rig.Start(probe.RunAsync);
        await probe.Entered.WaitAsync(Ct);

        if (succeeds)
        {
            early.Succeed(7);
        }
        else
        {
            early.Fail(new InvalidOperationException("late"));
        }

        (await ResiliencePipelineRig.NameAsync(earlyCall)).Should().Be(succeeds ? "value 7" : "InvalidOperationException late");
        (await rig.RunAsync(_ => new ValueTask<int>(1))).Should().Be("value -1", "the circuit still waits on its probe");
        probe.Succeed(9);

        (await ResiliencePipelineRig.NameAsync(probeCall)).Should().Be("value 9");
        (await rig.RunAsync(_ => new ValueTask<int>(1))).Should().Be("value 1");
        rig.Logs.Should().Equal("Warning: CircuitBreaker OnOpened", "Warning: CircuitBreaker OnHalfOpened", "Warning: OnFallback", "Warning: CircuitBreaker OnClosed");
    }

    [Theory]
    [InlineData(ResiliencePipelineNames.Read)]
    [InlineData(ResiliencePipelineNames.Write)]
    public async Task A_callback_whose_cancellation_handler_throws_is_awaited_and_not_sent_again(string name)
    {
        var rig = new ResiliencePipelineRig(PipelineKind.BuiltIn, o => o.RetryCount = 2, name);
        var calls = 0;

        var outcome = await rig.RunAsync(token =>
        {
            calls++;
            var pending = new TaskCompletionSource<int>();
            token.Register(() => pending.TrySetCanceled(token));
            token.Register(static () => throw new InvalidOperationException("handler"));

            // Past the timeout before the call returns, so its source is cancelled while the pipeline ties the timer to it.
            rig.Clock.Advance(TimeSpan.FromSeconds(2));
            return new ValueTask<int>(pending.Task);
        });

        outcome.Should().Be(ResiliencePipelineRig.TimedOut);
        calls.Should().Be(1);
    }

    [Fact]
    public void A_new_default_on_every_call_stops_adding_circuits()
    {
        var sut = new CircuitBreakers(() => new CircuitBreaker(2, TimeSpan.FromSeconds(10), RealClock.Instance));

        var circuits = Enumerable.Range(0, 500).Select(_ => sut.Get(new object())).Distinct().Count();

        circuits.Should().Be(CircuitBreakers.DefaultsPerType + 1, "the defaults past the limit share one circuit");
        sut.Get(5).Should().BeSameAs(sut.Get(5)).And.NotBeSameAs(sut.Get(6));
    }

    [Fact]
    public void Defaults_asked_for_while_another_circuit_is_being_created_stay_under_the_limit()
    {
        CircuitBreakers? sut = null;
        var nested = 0;
        var circuits = new HashSet<CircuitBreaker>();
        sut = new CircuitBreakers(() =>
        {
            // Asks for another default before this circuit is added, as a call on another thread does.
            if (++nested < 100)
            {
                circuits.Add(sut!.Get(new object()));
            }

            return new CircuitBreaker(2, TimeSpan.FromSeconds(10), RealClock.Instance);
        });

        circuits.Add(sut.Get(new object()));

        circuits.Should().HaveCount(CircuitBreakers.DefaultsPerType + 1);
    }

    [Fact]
    public void A_default_asked_for_while_its_own_circuit_takes_the_last_place_gets_that_circuit()
    {
        CircuitBreakers? sut = null;
        CircuitBreaker? beside = null;
        var last = new object();
        var asks = false;
        sut = new CircuitBreakers(() =>
        {
            // Asks for the same default before this circuit is added, as a call on another thread does.
            if (asks)
            {
                asks = false;
                beside = sut!.Get(last);
            }

            return new CircuitBreaker(2, TimeSpan.FromSeconds(10), RealClock.Instance);
        });
        for (var i = 1; i < CircuitBreakers.DefaultsPerType; i++)
        {
            sut.Get(new object());
        }

        asks = true;

        sut.Get(last).Should().BeSameAs(beside).And.BeSameAs(sut.Get(last));
    }

    [Fact]
    public async Task A_caller_that_cancels_during_an_attempt_that_fails_gets_the_failure_and_no_retry()
    {
        var rig = new ResiliencePipelineRig(PipelineKind.BuiltIn, o => o.ExceptionsAllowedBeforeBreaking = 2);
        var calls = 0;
        for (var i = 0; i < 2; i++)
        {
            using var caller = new CancellationTokenSource();

            var call = rig.Start(
                _ =>
                {
                    calls++;
                    caller.Cancel();
                    throw new InvalidOperationException("boom");
                },
                token: caller.Token);

            await call.Invoking(c => c).Should().ThrowAsync<InvalidOperationException>();
        }

        calls.Should().Be(2);
        rig.Telemetry.Events.Select(e => e.Name).Should().Equal(["uipath.caching.resilience.circuit_opened"], "the failures count, and no retry was reported");
    }

    private static async ValueTask<int> ThrowFromHere(Exception failure)
    {
        await Task.CompletedTask;
        throw failure;
    }

    private static long LowestBytes(Func<int> call)
    {
        var lowest = long.MaxValue;
        for (var i = 0; i < 200; i++)
        {
            var before = GC.GetAllocatedBytesForCurrentThread();
            call();
            lowest = Math.Min(lowest, GC.GetAllocatedBytesForCurrentThread() - before);
        }

        return lowest;
    }

    private static DefaultResiliencePipelineProvider Provider(TimeProvider clock, Action<ResilienceOptions>? configure = null)
    {
        var options = new ResilienceOptions();
        configure?.Invoke(options);
        return new DefaultResiliencePipelineProvider(options, clock, NullLoggerFactory.Instance, new RecordingTelemetryProvider(), null);
    }

    private sealed class LateFaultException : Exception;

    private sealed class ManualSource : System.Threading.Tasks.Sources.IValueTaskSource<int>
    {
        private System.Threading.Tasks.Sources.ManualResetValueTaskSourceCore<int> _core;

        public ValueTask<int> Pending()
        {
            _core.Reset();
            return new ValueTask<int>(this, _core.Version);
        }

        public void Complete(int value) => _core.SetResult(value);

        public int GetResult(short token) => _core.GetResult(token);

        public System.Threading.Tasks.Sources.ValueTaskSourceStatus GetStatus(short token) => _core.GetStatus(token);

        public void OnCompleted(Action<object?> continuation, object? state, short token, System.Threading.Tasks.Sources.ValueTaskSourceOnCompletedFlags flags) =>
            _core.OnCompleted(continuation, state, token, flags);
    }
}
