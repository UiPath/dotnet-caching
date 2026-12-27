using StackExchange.Redis;

namespace UiPath.Caching.Tests.Redis;

/// <summary>A send the client provably never wrote leaves nothing unknown; an ambiguous one stays a send.</summary>
public sealed class SendTraceTests
{
    [Theory]
    [InlineData(CommandStatus.WaitingToBeSent, "SocketFailure on 127.0.0.1:1", StoreOutcome.NotSent)]
    [InlineData(CommandStatus.Unknown, "No connection is active/available to service this operation: SET k", StoreOutcome.NotSent)]
    [InlineData(CommandStatus.Unknown, "SocketFailure on 127.0.0.1:1", StoreOutcome.Unknown)]
    [InlineData(CommandStatus.Sent, "SocketClosed on 127.0.0.1:1", StoreOutcome.Unknown)]
    public async Task A_connection_failure_counts_as_sent_unless_the_command_was_never_written(CommandStatus status, string message, StoreOutcome expected)
    {
        var trace = new SendTrace();
        trace.MarkSent();

        var act = async () => await trace.AcknowledgeAsync(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, message, null, status), static failure => Task.FromException<bool>(failure));

        await act.Should().ThrowAsync<RedisConnectionException>();
        trace.Outcome().Should().Be(expected);
    }

    [Fact]
    public async Task An_unsent_retry_after_an_ambiguous_attempt_keeps_the_outcome_unknown()
    {
        var trace = new SendTrace();
        trace.MarkSent();
        var first = async () => await trace.AcknowledgeAsync(new RedisConnectionException(ConnectionFailureType.SocketClosed, CommandFlags.None, "SocketClosed", null, CommandStatus.Sent), static failure => Task.FromException<bool>(failure));
        await first.Should().ThrowAsync<RedisConnectionException>();
        trace.MarkSent();
        var retry = async () => await trace.AcknowledgeAsync(new RedisConnectionException(ConnectionFailureType.UnableToConnect, CommandFlags.None, "No connection is active/available to service this operation", null, CommandStatus.WaitingToBeSent), static failure => Task.FromException<bool>(failure));
        await retry.Should().ThrowAsync<RedisConnectionException>();

        trace.Outcome().Should().Be(StoreOutcome.Unknown, "the first attempt may still land");
    }

    [Fact]
    public void Only_one_caller_claims_the_send_while_it_stands()
    {
        var trace = new SendTrace();

        trace.TryClaimSend().Should().BeTrue();
        trace.TryClaimSend().Should().BeFalse("the first send stands and the second must not overlap it");
        trace.HasSend.Should().BeTrue();
    }

    [Fact]
    public async Task A_claim_is_released_when_the_command_provably_never_ran_and_kept_when_it_may_have()
    {
        var neverRan = new SendTrace();
        neverRan.TryClaimSend().Should().BeTrue();
        var refused = async () => await neverRan.AcknowledgeScriptAsync(0, _ => Task.FromException<RedisResult>(new RedisServerException(RedisErrorKind.Unknown, CommandFlags.None, "ERR unknown command 'EVAL', with args beginning with: ")), 1);
        await refused.Should().ThrowAsync<RedisServerException>();

        neverRan.TryClaimSend().Should().BeTrue("a refused EVAL ran nothing, so the next attempt may send");

        var mayHaveRun = new SendTrace();
        mayHaveRun.TryClaimSend().Should().BeTrue();
        var lost = async () => await mayHaveRun.AcknowledgeScriptAsync(0, _ => Task.FromException<RedisResult>(new TimeoutException("the answer was lost")), 1);
        await lost.Should().ThrowAsync<TimeoutException>();

        mayHaveRun.TryClaimSend().Should().BeFalse("the first send may still land");
        mayHaveRun.Outcome().Should().Be(StoreOutcome.Unknown);
    }}
