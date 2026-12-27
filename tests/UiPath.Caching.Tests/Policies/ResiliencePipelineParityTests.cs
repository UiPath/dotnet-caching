using StackExchange.Redis;
using UiPath.Caching.Policies;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Policies;

/// <summary>What a pipeline does, asserted for the built-in one and for the Polly package's, so both keep the same behaviour. They differ in what a write repeats, so a write fails here with a command that was never sent; <see cref="WriteRetryTests"/> has the rest.</summary>
public class ResiliencePipelineParityTests
{
    private const string Read = ResiliencePipelineNames.Read;
    private const string Write = ResiliencePipelineNames.Write;
    private const string Failure = "RedisTimeoutException boom";

    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan Break = TimeSpan.FromSeconds(10);

    public static TheoryData<PipelineKind> Kinds() => [PipelineKind.BuiltIn, PipelineKind.Polly];

    public static TheoryData<PipelineKind, string> KindsAndNames() => new()
    {
        { PipelineKind.BuiltIn, Read },
        { PipelineKind.BuiltIn, Write },
        { PipelineKind.Polly, Read },
        { PipelineKind.Polly, Write },
    };

    [Theory]
    [MemberData(nameof(KindsAndNames))]
    public async Task A_call_that_succeeds_returns_its_value(PipelineKind kind, string name)
    {
        var rig = new ResiliencePipelineRig(kind, name: name);
        var held = new HeldCall();

        (await rig.RunAsync(_ => new ValueTask<int>(7))).Should().Be("value 7");
        var pending = rig.Start(held.RunAsync);
        pending.IsCompleted.Should().BeFalse();
        held.Succeed(8);

        (await ResiliencePipelineRig.NameAsync(pending)).Should().Be("value 8");
        rig.Logs.Should().BeEmpty();
    }

    [Theory]
    [MemberData(nameof(KindsAndNames))]
    public async Task A_failure_is_retried_and_the_retry_can_succeed(PipelineKind kind, string name)
    {
        var rig = new ResiliencePipelineRig(kind, name: name);
        var calls = 0;

        var outcome = await rig.RunAsync(_ => ++calls == 1 ? throw Boom() : new ValueTask<int>(calls));

        outcome.Should().Be("value 2");
        rig.Logs.Should().Equal("Warning: OnRetry, Attempt: 0");
    }

    [Theory]
    [MemberData(nameof(KindsAndNames))]
    public async Task The_last_failure_reaches_the_caller_once_the_retries_are_spent(PipelineKind kind, string name)
    {
        var rig = new ResiliencePipelineRig(kind, o => o.RetryCount = 2, name);
        var calls = 0;

        var outcome = await rig.RunOnClockAsync(async _ =>
        {
            await rig.AfterAsync(TimeSpan.FromMilliseconds(1)).ConfigureAwait(false);
            throw Boom($"failure {++calls}");
        });

        outcome.Should().Be("RedisTimeoutException failure 3");
        calls.Should().Be(3);
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public async Task Each_retry_waits_100_ms_longer_and_the_first_does_not_wait(PipelineKind kind)
    {
        var rig = new ResiliencePipelineRig(kind, o => o.RetryCount = 5);
        List<TimeSpan> at = [];

        await rig.RunOnClockAsync(_ =>
        {
            at.Add(rig.Clock.GetElapsedTime(0));
            throw Boom();
        });

        at.Select(t => t.TotalMilliseconds).Should().Equal(0, 0, 100, 300, 600, 1000);
    }

    [Theory]
    [InlineData(PipelineKind.BuiltIn, null)]
    [InlineData(PipelineKind.BuiltIn, 0)]
    [InlineData(PipelineKind.BuiltIn, -1)]
    [InlineData(PipelineKind.Polly, null)]
    [InlineData(PipelineKind.Polly, 0)]
    [InlineData(PipelineKind.Polly, -1)]
    public async Task No_retry_count_makes_one_attempt(PipelineKind kind, int? retries)
    {
        var rig = new ResiliencePipelineRig(kind, o => o.RetryCount = retries);
        var calls = 0;

        (await rig.RunAsync(_ => { calls++; throw Boom(); })).Should().Be(Failure);

        calls.Should().Be(1);
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public async Task A_timeout_the_Redis_client_reports_is_retried_for_a_read(PipelineKind kind)
    {
        var rig = new ResiliencePipelineRig(kind);
        var calls = 0;

        var outcome = await rig.RunAsync(_ => ++calls == 1
            ? ValueTask.FromException<int>(new RedisTimeoutException(CommandFlags.None, "client timeout", CommandStatus.Sent))
            : new ValueTask<int>(5));

        outcome.Should().Be("value 5");
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public async Task A_timeout_the_callback_throws_is_retried(PipelineKind kind)
    {
        var rig = new ResiliencePipelineRig(kind);
        var calls = 0;

        (await rig.RunAsync(_ => ++calls == 1 ? throw new TimeoutException("its own") : new ValueTask<int>(5))).Should().Be("value 5");
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public async Task A_read_is_abandoned_at_the_timeout_and_not_retried(PipelineKind kind)
    {
        var rig = new ResiliencePipelineRig(kind);
        var held = new HeldCall();

        var pending = rig.Start(held.RunAsync);
        rig.Clock.Advance(Timeout - TimeSpan.FromMilliseconds(1));
        pending.IsCompleted.Should().BeFalse();
        rig.Clock.Advance(TimeSpan.FromMilliseconds(1));

        (await ResiliencePipelineRig.NameAsync(pending)).Should().Be(ResiliencePipelineRig.TimedOut);
        held.Calls.Should().Be(1);
        held.Token.IsCancellationRequested.Should().BeTrue();
        rig.Logs.Should().Equal("Warning: Execution timed out after 1000 ms");
        held.Succeed(1);
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public async Task A_write_that_ignores_its_token_is_waited_for_past_the_timeout(PipelineKind kind)
    {
        var rig = new ResiliencePipelineRig(kind, name: Write);
        var held = new HeldCall();

        var pending = rig.Start(held.RunAsync);
        rig.Clock.Advance(Timeout * 5);
        held.Token.IsCancellationRequested.Should().BeTrue();
        pending.IsCompleted.Should().BeFalse();
        held.Succeed(3);

        (await ResiliencePipelineRig.NameAsync(pending)).Should().Be("value 3");
    }

    [Theory]
    [MemberData(nameof(KindsAndNames))]
    public async Task A_callback_that_honours_its_token_times_out_and_is_not_retried(PipelineKind kind, string name)
    {
        var rig = new ResiliencePipelineRig(kind, name: name);
        var calls = 0;

        var pending = rig.Start(async token => { calls++; return await new TaskCompletionSource<int>().Task.WaitAsync(token); });
        rig.Clock.Advance(Timeout);

        (await ResiliencePipelineRig.NameAsync(pending)).Should().Be(ResiliencePipelineRig.TimedOut);
        calls.Should().Be(1);
    }

    [Theory]
    [MemberData(nameof(KindsAndNames))]
    public async Task A_canceled_token_stops_the_call_before_the_callback(PipelineKind kind, string name)
    {
        var rig = new ResiliencePipelineRig(kind, name: name);
        using var caller = new CancellationTokenSource();
        await caller.CancelAsync();
        var calls = 0;

        (await rig.RunAsync(_ => new ValueTask<int>(++calls), token: caller.Token)).Should().Be(ResiliencePipelineRig.Canceled);

        calls.Should().Be(0);
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public async Task A_caller_that_cancels_a_pending_read_is_released(PipelineKind kind)
    {
        var rig = new ResiliencePipelineRig(kind);
        using var caller = new CancellationTokenSource();
        var held = new HeldCall();

        var pending = rig.Start(held.RunAsync, token: caller.Token);
        await caller.CancelAsync();

        (await ResiliencePipelineRig.NameAsync(pending, caller.Token)).Should().Be(ResiliencePipelineRig.Canceled);
        held.Calls.Should().Be(1);
        rig.Logs.Should().BeEmpty();
        held.Succeed(1);
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public async Task A_caller_that_cancels_a_pending_write_gets_its_result(PipelineKind kind)
    {
        var rig = new ResiliencePipelineRig(kind, name: Write);
        using var caller = new CancellationTokenSource();
        var held = new HeldCall();

        var pending = rig.Start(held.RunAsync, token: caller.Token);
        await caller.CancelAsync();
        held.Token.IsCancellationRequested.Should().BeTrue();
        pending.IsCompleted.Should().BeFalse();
        held.Succeed(4);

        (await ResiliencePipelineRig.NameAsync(pending, caller.Token)).Should().Be("value 4");
    }

    [Theory]
    [MemberData(nameof(KindsAndNames))]
    public async Task A_caller_can_cancel_during_the_delay_of_a_retry(PipelineKind kind, string name)
    {
        var rig = new ResiliencePipelineRig(kind, o => o.RetryCount = 2, name);
        using var caller = new CancellationTokenSource();
        var calls = 0;

        var pending = rig.Start(_ => { calls++; throw Boom(); }, token: caller.Token);
        pending.IsCompleted.Should().BeFalse("the second retry waits 100 ms");
        await caller.CancelAsync();

        (await ResiliencePipelineRig.NameAsync(pending, caller.Token)).Should().Be(ResiliencePipelineRig.Canceled);
        calls.Should().Be(2);
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public async Task A_cancellation_the_caller_did_not_ask_for_is_a_failure(PipelineKind kind)
    {
        var rig = new ResiliencePipelineRig(kind);
        var calls = 0;

        (await rig.RunAsync(_ => { calls++; throw new OperationCanceledException("not yours"); })).Should().Be("OperationCanceledException not yours");

        calls.Should().Be(2);
    }

    [Theory]
    [InlineData(PipelineKind.BuiltIn, 18, 2, true)]
    [InlineData(PipelineKind.BuiltIn, 19, 1, false)]
    [InlineData(PipelineKind.BuiltIn, 17, 2, false)]
    [InlineData(PipelineKind.BuiltIn, 0, 19, false)]
    [InlineData(PipelineKind.Polly, 18, 2, true)]
    [InlineData(PipelineKind.Polly, 19, 1, false)]
    [InlineData(PipelineKind.Polly, 17, 2, false)]
    [InlineData(PipelineKind.Polly, 0, 19, false)]
    public async Task The_circuit_opens_at_the_minimum_calls_and_a_tenth_of_them_failed(PipelineKind kind, int successes, int failures, bool opens)
    {
        var rig = Breaking(kind, 20);
        await SucceedAsync(rig, successes);
        await FailAsync(rig, failures);

        (await rig.RunAsync(_ => new ValueTask<int>(1))).Should().Be(opens ? "value -1" : "value 1");
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public async Task A_retried_call_counts_once_with_its_final_outcome(PipelineKind kind)
    {
        var rig = Breaking(kind, 4, o => o.RetryCount = 1);
        for (var i = 0; i < 10; i++)
        {
            var calls = 0;
            (await rig.RunAsync(_ => ++calls == 1 ? throw Boom() : new ValueTask<int>(1))).Should().Be("value 1");
        }

        rig.Logs.Should().NotContain(l => l.Contains("OnOpened"));
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public async Task Failures_older_than_the_window_are_forgotten(PipelineKind kind)
    {
        var rig = Breaking(kind, 4);
        await FailAsync(rig, 3);
        rig.Clock.Advance(TimeSpan.FromSeconds(30));
        await FailAsync(rig, 3);

        (await rig.RunAsync(_ => new ValueTask<int>(1))).Should().Be("value 1");
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public async Task Failures_inside_the_window_add_up_across_its_buckets(PipelineKind kind)
    {
        var rig = Breaking(kind, 4);
        await FailAsync(rig, 3);
        rig.Clock.Advance(TimeSpan.FromSeconds(30) - TimeSpan.FromMilliseconds(1));
        await FailAsync(rig, 1);

        (await rig.RunAsync(_ => new ValueTask<int>(1))).Should().Be("value -1");
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public async Task An_open_circuit_answers_the_default_without_calling(PipelineKind kind)
    {
        var rig = Breaking(kind, 2);
        await FailAsync(rig, 2);
        var calls = 0;

        rig.Clock.Advance(Break - TimeSpan.FromMilliseconds(1));
        (await rig.RunAsync(_ => new ValueTask<int>(++calls))).Should().Be("value -1");

        calls.Should().Be(0);
        rig.Logs.Should().Equal("Warning: CircuitBreaker OnOpened", "Warning: OnFallback");
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public async Task An_open_circuit_throws_when_asked_to(PipelineKind kind)
    {
        var rig = Breaking(kind, 2, o => o.RethrowCircuitBreakerExceptions = true);
        await FailAsync(rig, 2);

        (await rig.RunAsync(_ => new ValueTask<int>(1))).Should().Be($"{ResiliencePipelineRig.Open} after RedisTimeoutException");
        rig.Logs.Should().Equal("Warning: CircuitBreaker OnOpened");
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public async Task One_probe_runs_after_the_break_and_its_success_closes_the_circuit(PipelineKind kind)
    {
        var rig = Breaking(kind, 3);
        await FailAsync(rig, 3);
        rig.Clock.Advance(Break);
        var probe = new HeldCall();

        var pending = rig.Start(probe.RunAsync);
        await probe.Entered.WaitAsync(TestContext.Current.CancellationToken);
        (await rig.RunAsync(_ => new ValueTask<int>(1))).Should().Be("value -1", "only the probe goes through");
        probe.Succeed(9);

        (await ResiliencePipelineRig.NameAsync(pending)).Should().Be("value 9");
        (await rig.RunAsync(_ => new ValueTask<int>(1))).Should().Be("value 1");
        (await rig.RunAsync(_ => throw Boom())).Should().Be(Failure);
        (await rig.RunAsync(_ => new ValueTask<int>(1))).Should().Be("value 1", "a closed circuit starts counting again");
        rig.Logs.Should().Equal("Warning: CircuitBreaker OnOpened", "Warning: CircuitBreaker OnHalfOpened", "Warning: OnFallback", "Warning: CircuitBreaker OnClosed");
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public async Task A_probe_that_fails_opens_the_circuit_for_another_break(PipelineKind kind)
    {
        var rig = Breaking(kind, 2);
        await FailAsync(rig, 2);
        rig.Clock.Advance(Break);

        (await rig.RunAsync(_ => throw Boom())).Should().Be(Failure);
        rig.Clock.Advance(Break - TimeSpan.FromMilliseconds(1));
        (await rig.RunAsync(_ => new ValueTask<int>(1))).Should().Be("value -1");
        rig.Clock.Advance(TimeSpan.FromMilliseconds(1));
        (await rig.RunAsync(_ => new ValueTask<int>(1))).Should().Be("value 1");
    }

    [Theory]
    [MemberData(nameof(KindsAndNames))]
    public async Task A_probe_its_caller_cancels_closes_the_circuit(PipelineKind kind, string name)
    {
        var rig = Breaking(kind, 2, name: name);
        await FailAsync(rig, 2);
        rig.Clock.Advance(Break);
        using var caller = new CancellationTokenSource();

        var pending = rig.Start(async token => await new TaskCompletionSource<int>().Task.WaitAsync(token), token: caller.Token);
        await caller.CancelAsync();

        (await ResiliencePipelineRig.NameAsync(pending, caller.Token)).Should().Be(ResiliencePipelineRig.Canceled);
        (await rig.RunAsync(_ => new ValueTask<int>(1))).Should().Be("value 1");
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public async Task Timeouts_open_the_circuit(PipelineKind kind)
    {
        var rig = Breaking(kind, 2);
        for (var i = 0; i < 2; i++)
        {
            (await rig.RunOnClockAsync(new HeldCall().RunAsync)).Should().Be(ResiliencePipelineRig.TimedOut);
        }

        (await rig.RunAsync(_ => new ValueTask<int>(1))).Should().Be("value -1");
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public async Task Canceled_calls_do_not_open_the_circuit(PipelineKind kind)
    {
        var rig = Breaking(kind, 2);
        for (var i = 0; i < 5; i++)
        {
            using var caller = new CancellationTokenSource();
            var pending = rig.Start(new HeldCall().RunAsync, token: caller.Token);
            await caller.CancelAsync();
            (await ResiliencePipelineRig.NameAsync(pending, caller.Token)).Should().Be(ResiliencePipelineRig.Canceled);
        }

        (await rig.RunAsync(_ => new ValueTask<int>(1))).Should().Be("value 1");
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public async Task Each_result_type_and_default_has_a_circuit_of_its_own(PipelineKind kind)
    {
        var rig = Breaking(kind, 2);
        await FailAsync(rig, 2);

        (await rig.RunAsync(_ => new ValueTask<int>(1))).Should().Be("value -1");
        (await rig.RunAsync(_ => new ValueTask<int>(1), defaultValue: -2)).Should().Be("value 1");
        (await rig.Pipeline.ExecuteAsync(_ => new ValueTask<string?>("read"), null, TestContext.Current.CancellationToken)).Should().Be("read");
        (await rig.RunAsync(_ => new ValueTask<int>(1))).Should().Be("value -1", "the first circuit is still open");
    }

    [Theory]
    [InlineData(PipelineKind.BuiltIn, 10, 1)]
    [InlineData(PipelineKind.BuiltIn, 0, 2)]
    [InlineData(PipelineKind.Polly, 10, 1)]
    [InlineData(PipelineKind.Polly, 0, 2)]
    public async Task No_break_or_a_minimum_of_one_call_turns_the_breaker_off(PipelineKind kind, int breakSeconds, int minimum)
    {
        var rig = Breaking(kind, minimum, o => o.DurationOfBreak = TimeSpan.FromSeconds(breakSeconds));
        await FailAsync(rig, 20);

        (await rig.RunAsync(_ => new ValueTask<int>(1))).Should().Be("value 1");
    }

    [Theory]
    [InlineData(PipelineKind.BuiltIn, 3000, null, 3000)]
    [InlineData(PipelineKind.BuiltIn, 3000, 2000, 2000)]
    [InlineData(PipelineKind.BuiltIn, 500, null, 1000)]
    [InlineData(PipelineKind.BuiltIn, 3000, 500, 1000)]
    [InlineData(PipelineKind.BuiltIn, null, 3000, 1000)]
    [InlineData(PipelineKind.Polly, 3000, null, 3000)]
    [InlineData(PipelineKind.Polly, 3000, 2000, 2000)]
    [InlineData(PipelineKind.Polly, 500, null, 1000)]
    [InlineData(PipelineKind.Polly, 3000, 500, 1000)]
    [InlineData(PipelineKind.Polly, null, 3000, 1000)]
    public async Task An_announced_window_widens_the_timeout_and_never_shortens_it(PipelineKind kind, int? suggested, int? configured, int expected)
    {
        var rig = new ResiliencePipelineRig(kind, o => o.DisruptionRequestTimeout = Milliseconds(configured));
        await rig.RunAsync(_ => new ValueTask<int>(1));

        // Announced after the pipeline ran, so it is asked for each call.
        rig.SuggestedTimeout = Milliseconds(suggested);
        var pending = rig.Start(new HeldCall().RunAsync);
        rig.Clock.Advance(TimeSpan.FromMilliseconds(expected - 1));
        pending.IsCompleted.Should().BeFalse();
        rig.Clock.Advance(TimeSpan.FromMilliseconds(1));

        (await ResiliencePipelineRig.NameAsync(pending)).Should().Be(ResiliencePipelineRig.TimedOut);
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public async Task With_no_timeout_only_the_caller_releases_a_read(PipelineKind kind)
    {
        var rig = new ResiliencePipelineRig(kind, o => o.RequestTimeout = null);
        using var caller = new CancellationTokenSource();

        var pending = rig.Start(new HeldCall().RunAsync, token: caller.Token);
        rig.Clock.Advance(TimeSpan.FromHours(1));
        pending.IsCompleted.Should().BeFalse();
        await caller.CancelAsync();

        (await ResiliencePipelineRig.NameAsync(pending, caller.Token)).Should().Be(ResiliencePipelineRig.Canceled);
    }

    /// <summary>The same random calls, one after another, on both pipelines: every outcome and every warning has to match, but for the refused calls, which Polly logs one by one.</summary>
    [Theory]
    [InlineData(1, Read)]
    [InlineData(2, Write)]
    [InlineData(3, Read)]
    [InlineData(4, Write)]
    [InlineData(5, Read)]
    [InlineData(6, Read)]
    public async Task Random_calls_end_the_same_on_both_pipelines(int seed, string name)
    {
        var (builtInOutcomes, builtInLogs) = await Task.Run(() => ReplayAsync(PipelineKind.BuiltIn, seed, name), TestContext.Current.CancellationToken);
        var (pollyOutcomes, pollyLogs) = await Task.Run(() => ReplayAsync(PipelineKind.Polly, seed, name), TestContext.Current.CancellationToken);

        builtInOutcomes.Should().Equal(pollyOutcomes);
        builtInLogs.Where(NotRefused).Should().Equal(pollyLogs.Where(NotRefused));
        builtInLogs.Should().Contain(l => l.Contains("OnClosed"), "the calls have to reach every state to compare anything");
        builtInLogs.Should().Contain(l => l.Contains("timed out"));

        static bool NotRefused(string log) => !log.Contains("OnFallback");
    }

    [Theory]
    [InlineData(10, 500, true)]
    [InlineData(9, 500, false)]
    [InlineData(10, 499, false)]
    [InlineData(86_400_000, 86_400_000, true)]
    [InlineData(86_400_001, 500, false)]
    [InlineData(10, 86_400_001, false)]
    public async Task Both_accept_the_same_timeouts_and_breaks(int timeoutMs, int breakMs, bool valid)
    {
        var options = new ResilienceOptions();
        Configure(options);

        var polly = () => new ResiliencePipelineRig(PipelineKind.Polly, Configure).RunAsync(_ => new ValueTask<int>(1));

        if (valid)
        {
            (await polly()).Should().Be("value 1");
        }
        else
        {
            await polly.Should().ThrowAsync<System.ComponentModel.DataAnnotations.ValidationException>();
        }

        new ResilienceOptionsValidator().Validate(null, options).Succeeded.Should().Be(valid);

        void Configure(ResilienceOptions o)
        {
            o.RequestTimeout = TimeSpan.FromMilliseconds(timeoutMs);
            o.DurationOfBreak = TimeSpan.FromMilliseconds(breakMs);
        }
    }

    private static async Task<(List<string> Outcomes, IReadOnlyList<string> Logs)> ReplayAsync(PipelineKind kind, int seed, string name)
    {
        // Seeded, so both pipelines get the same calls.
        var random = new Random(seed);
        var rig = Breaking(kind, 6, o => o.RetryCount = 2, name);
        List<string> outcomes = [];
        for (var i = 0; i < 600; i++)
        {
            rig.Clock.Advance(TimeSpan.FromMilliseconds(random.Next(0, 1500)));
            using var caller = new CancellationTokenSource();
            var call = new RandomCall(rig, i, random);
            var pending = rig.Start(call.RunAsync, token: caller.Token);
            await call.ParkAsync(pending);
            if (call.IsCanceled)
            {
                await caller.CancelAsync();
            }
            else
            {
                while (!pending.IsCompleted)
                {
                    rig.Clock.Advance(call.TakeDue());
                    await call.ParkAsync(pending);
                }
            }

            outcomes.Add($"{i}: {await ResiliencePipelineRig.NameAsync(pending, caller.Token)} in {call.Attempts}");
        }

        return (outcomes, rig.Logs);
    }

    private static ResiliencePipelineRig Breaking(PipelineKind kind, int minimum, Action<ResilienceOptions>? configure = null, string name = Read) =>
        new(
            kind,
            o =>
            {
                o.ExceptionsAllowedBeforeBreaking = minimum;
                o.RetryCount = 0;
                configure?.Invoke(o);
            },
            name);

    private static async Task SucceedAsync(ResiliencePipelineRig rig, int count)
    {
        for (var i = 0; i < count; i++)
        {
            (await rig.RunAsync(_ => new ValueTask<int>(1))).Should().Be("value 1");
        }
    }

    private static async Task FailAsync(ResiliencePipelineRig rig, int count)
    {
        for (var i = 0; i < count; i++)
        {
            (await rig.RunAsync(_ => throw Boom())).Should().Be(Failure);
        }
    }

    private static TimeSpan? Milliseconds(int? value) => value is { } ms ? TimeSpan.FromMilliseconds(ms) : null;

    private static RedisTimeoutException Boom(string message = "boom") => new(CommandFlags.None, message, CommandStatus.WaitingToBeSent);

    /// <summary>A call that fails some times and then succeeds, hangs until its token ends it, or is cancelled. It says which timer it waits on, so the clock moves only once it does, on whichever thread it runs.</summary>
    private sealed class RandomCall(ResiliencePipelineRig rig, int id, Random random)
    {
        private const long NotWaiting = -1;

        private readonly int _failures = random.Next(0, 100) < 80 ? 0 : random.Next(1, 4);
        private readonly bool _yields = random.Next(2) == 0;
        private readonly int _ending = random.Next(0, 100);
        private long _due = NotWaiting;
        private int _attempts;

        public bool IsCanceled => _ending < 4;

        public int Attempts => Volatile.Read(ref _attempts);

        public async ValueTask<int> RunAsync(CancellationToken token)
        {
            var attempt = Interlocked.Increment(ref _attempts);
            var left = Timeout;
            // A write waits for its callback, so a cancelled one must not depend on the clock.
            if (_yields && !IsCanceled)
            {
                var step = TimeSpan.FromMilliseconds(10);
                var done = rig.AfterAsync(step);
                left -= step;
                WaitFor(step);
                await done.ConfigureAwait(false);
            }

            if (attempt <= _failures)
            {
                if (attempt == 2)
                {
                    // The wait before the third attempt; the second one starts at once.
                    WaitFor(TimeSpan.FromMilliseconds(100));
                }

                throw Boom($"failure {attempt}");
            }

            if (_ending < 10)
            {
                WaitFor(left);
                return await new TaskCompletionSource<int>().Task.WaitAsync(token).ConfigureAwait(false);
            }

            return id;
        }

        /// <summary>Ends when the call has ended or its timer runs.</summary>
        public async Task ParkAsync(Task call)
        {
            var start = RealClock.Instance.GetTimestamp();
            while (!call.IsCompleted && !(Volatile.Read(ref _due) is var due and not NotWaiting && rig.Clock.HasTimerDueIn(TimeSpan.FromTicks(due))))
            {
                if (RealClock.Instance.GetElapsedTime(start) > TimeSpan.FromSeconds(30))
                {
                    throw new TimeoutException($"Call {id} neither ended nor waits: attempt {Attempts} of {_failures} failures, ending {_ending}, due in {Volatile.Read(ref _due)}, {rig.Clock.TimerCount} timers.");
                }

                await Task.Yield();
            }
        }

        public TimeSpan TakeDue() => TimeSpan.FromTicks(Interlocked.Exchange(ref _due, NotWaiting));

        private void WaitFor(TimeSpan due) => Volatile.Write(ref _due, due.Ticks);
    }
}
