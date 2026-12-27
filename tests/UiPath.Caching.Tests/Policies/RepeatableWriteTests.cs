using StackExchange.Redis;
using UiPath.Caching.Policies;

namespace UiPath.Caching.Tests.Policies;

/// <summary>The two forms of the write pipeline a cache uses: one for commands that leave the same value when they run twice, one for commands that must not run twice.</summary>
public class RepeatableWriteTests
{
    private const string Write = ResiliencePipelineNames.Write;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task It_repeats_a_command_after_a_lost_connection_and_not_after_a_client_timeout()
    {
        (await WriteRetryTests.AttemptsAsync(Write, WriteRetryTests.Lost(CommandStatus.Sent), DefaultResiliencePipeline.ForRepeatableWrites)).Should().Be(2);
        (await WriteRetryTests.AttemptsAsync(Write, new RedisTimeoutException(CommandFlags.None, "client timeout", CommandStatus.Sent), DefaultResiliencePipeline.ForRepeatableWrites)).Should().Be(1);
        (await WriteRetryTests.AttemptsAsync(Write, new RedisTimeoutException(CommandFlags.None, "client timeout", CommandStatus.WaitingToBeSent), DefaultResiliencePipeline.ForRepeatableWrites)).Should().Be(2);
    }

    [Fact]
    public async Task The_at_most_once_form_repeats_only_a_command_that_never_ran()
    {
        (await WriteRetryTests.AttemptsAsync(Write, WriteRetryTests.Lost(CommandStatus.Sent), DefaultResiliencePipeline.ForAtMostOnceWrites)).Should().Be(1);
        (await WriteRetryTests.AttemptsAsync(Write, new RedisTimeoutException(CommandFlags.None, "client timeout", CommandStatus.Sent), DefaultResiliencePipeline.ForAtMostOnceWrites)).Should().Be(1);
        (await WriteRetryTests.AttemptsAsync(Write, WriteRetryTests.Lost(CommandStatus.WaitingToBeSent), DefaultResiliencePipeline.ForAtMostOnceWrites)).Should().Be(2);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Neither_form_starts_a_timer_so_the_command_sees_the_callers_token_alone(bool repeatable)
    {
        var rig = new ResiliencePipelineRig(PipelineKind.BuiltIn, name: Write);
        var sut = Form(rig.Pipeline, repeatable);
        var held = new HeldCall();

        var pending = sut.ExecuteAsync(held.RunAsync, -1, Ct).AsTask();
        rig.Clock.Advance(TimeSpan.FromSeconds(5));

        held.Token.Should().Be(Ct);
        held.Token.IsCancellationRequested.Should().BeFalse();
        held.Succeed(3);
        (await pending).Should().Be(3);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Each_form_shares_the_circuits_of_the_write_pipeline(bool repeatable)
    {
        var rig = new ResiliencePipelineRig(PipelineKind.BuiltIn, o => { o.ExceptionsAllowedBeforeBreaking = 2; o.RetryCount = 0; }, Write);
        var form = Form(rig.Pipeline, repeatable);
        for (var i = 0; i < 2; i++)
        {
            await FluentActions.Awaiting(() => form.ExecuteAsync<int>(_ => throw new InvalidOperationException(), -1, Ct).AsTask()).Should().ThrowAsync<InvalidOperationException>();
        }

        (await rig.RunAsync(_ => new ValueTask<int>(1))).Should().Be("value -1");
    }

    [Theory]
    [InlineData(true, 2)]
    [InlineData(false, 1)]
    public async Task A_removal_is_repeated_after_a_lost_connection_only_when_its_call_site_says_so(bool repeatable, int attempts) =>
        (await WriteRetryTests.AttemptsAsync(Write, WriteRetryTests.Lost(CommandStatus.Sent), write => DefaultResiliencePipeline.ForRemovals(write, repeatable))).Should().Be(attempts);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_open_circuit_lets_a_removal_through_and_does_not_count_it_as_refused(bool repeatable)
    {
        var rig = new ResiliencePipelineRig(PipelineKind.BuiltIn, o => { o.ExceptionsAllowedBeforeBreaking = 2; o.RetryCount = 0; }, Write);
        var removal = DefaultResiliencePipeline.ForRemovals(rig.Pipeline, repeatable);
        await FailAsync(removal, times: 2);

        (await removal.ExecuteAsync(_ => new ValueTask<int>(1), -1, Ct)).Should().Be(1);
        rig.Telemetry.Events.Should().NotContain(e => e.Name == "uipath.caching.resilience.fallback");
        (await rig.RunAsync(_ => new ValueTask<int>(1))).Should().Be("value -1", "a removal that got through does not close the circuit before its break ends");
    }

    [Fact]
    public async Task A_removal_after_the_break_is_the_test_call_that_closes_the_circuit()
    {
        var rig = new ResiliencePipelineRig(PipelineKind.BuiltIn, o => { o.ExceptionsAllowedBeforeBreaking = 2; o.RetryCount = 0; }, Write);
        var removal = DefaultResiliencePipeline.ForRemovals(rig.Pipeline, repeatable: true);
        await FailAsync(removal, times: 2);
        rig.Clock.Advance(new ResilienceOptions().DurationOfBreak);

        (await removal.ExecuteAsync(_ => new ValueTask<int>(1), -1, Ct)).Should().Be(1);

        (await rig.RunAsync(_ => new ValueTask<int>(1))).Should().Be("value 1");
    }

    [Fact]
    public async Task A_removal_beside_the_test_call_is_sent_and_leaves_the_circuit_to_that_call()
    {
        var rig = new ResiliencePipelineRig(PipelineKind.BuiltIn, o => { o.ExceptionsAllowedBeforeBreaking = 2; o.RetryCount = 0; }, Write);
        var removal = DefaultResiliencePipeline.ForRemovals(rig.Pipeline, repeatable: true);
        await FailAsync(removal, times: 2);
        rig.Clock.Advance(new ResilienceOptions().DurationOfBreak);
        var test = new HeldCall();
        var pending = rig.Start(test.RunAsync);

        (await removal.ExecuteAsync(_ => new ValueTask<int>(1), -1, Ct)).Should().Be(1);

        (await rig.RunAsync(_ => new ValueTask<int>(1))).Should().Be("value -1", "the circuit still waits on its test call");
        test.Succeed(2);
        (await pending).Should().Be(2);
        (await rig.RunAsync(_ => new ValueTask<int>(1))).Should().Be("value 1");
    }

    [Fact]
    public async Task A_removal_never_meets_the_exception_of_an_open_circuit()
    {
        var rig = new ResiliencePipelineRig(PipelineKind.BuiltIn, o => { o.ExceptionsAllowedBeforeBreaking = 2; o.RetryCount = 0; o.RethrowCircuitBreakerExceptions = true; }, Write);
        var removal = DefaultResiliencePipeline.ForRemovals(rig.Pipeline, repeatable: true);
        await FailAsync(removal, times: 2);

        (await removal.ExecuteAsync(_ => new ValueTask<int>(1), -1, Ct)).Should().Be(1);
    }

    [Theory]
    [InlineData(PipelineKind.BuiltIn, ResiliencePipelineNames.Read)]
    [InlineData(PipelineKind.Polly, Write)]
    public void Any_other_pipeline_is_its_own(PipelineKind kind, string name)
    {
        var pipeline = new ResiliencePipelineRig(kind, name: name).Pipeline;

        DefaultResiliencePipeline.ForRepeatableWrites(pipeline).Should().BeSameAs(pipeline);
        DefaultResiliencePipeline.ForAtMostOnceWrites(pipeline).Should().BeSameAs(pipeline);
        DefaultResiliencePipeline.ForRemovals(pipeline, repeatable: true).Should().BeSameAs(pipeline);
    }

    private static async Task FailAsync(IResiliencePipeline pipeline, int times)
    {
        for (var i = 0; i < times; i++)
        {
            await FluentActions.Awaiting(() => pipeline.ExecuteAsync<int>(_ => throw new InvalidOperationException(), -1, Ct).AsTask()).Should().ThrowAsync<InvalidOperationException>();
        }
    }

    private static IResiliencePipeline Form(IResiliencePipeline write, bool repeatable) =>
        repeatable ? DefaultResiliencePipeline.ForRepeatableWrites(write) : DefaultResiliencePipeline.ForAtMostOnceWrites(write);
}
