using StackExchange.Redis;
using UiPath.Caching.Policies;

namespace UiPath.Caching.Tests.Policies;

/// <summary>What the built-in pipeline repeats of a write: a command that never ran, and after a lost connection only one that leaves the same value when it runs twice.</summary>
public class WriteRetryTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public static TheoryData<string, Exception> NeverRan() => new()
    {
        { "timed out unsent", new RedisTimeoutException(CommandFlags.None, "client timeout", CommandStatus.WaitingToBeSent) },
        { "connection lost unsent", Lost(CommandStatus.WaitingToBeSent) },
        { "no connection", new RedisConnectionException(ConnectionFailureType.UnableToResolvePhysicalConnection, CommandFlags.None, "No connection is active/available to service this operation: SET k") },
        { "refused by the client", new RedisCommandException("This operation is not available") },
        { "client disposed", new ObjectDisposedException("multiplexer") },
        { "loading", new RedisServerException(RedisErrorKind.None, CommandFlags.None, "LOADING Redis is loading the dataset in memory") },
        { "replica", new RedisServerException(RedisErrorKind.None, CommandFlags.None, "READONLY You can't write against a read only replica.") },
        { "out of memory", new RedisServerException(RedisErrorKind.None, CommandFlags.None, "OOM command not allowed when used memory > 'maxmemory'.") },
        { "transaction discarded", new RedisServerException(RedisErrorKind.None, CommandFlags.None, "EXECABORT Transaction discarded because of previous errors.") },
        { "EVAL refused", new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM this user has no permissions to run the 'eval' command") },
    };

    public static TheoryData<string, Exception> MayHaveRunOnALiveConnection() => new()
    {
        { "timed out sent", new RedisTimeoutException(CommandFlags.None, "client timeout", CommandStatus.Sent) },
        { "timed out unknown", new RedisTimeoutException(CommandFlags.None, "client timeout", CommandStatus.Unknown) },
        { "failed inside a script", new RedisServerException(RedisErrorKind.None, CommandFlags.None, "OOM command not allowed when used memory > 'maxmemory'. script: 5a3f, on @user_script:1.") },
        { "unexpected reply", new RedisException("unexpected reply") },
        { "other", new InvalidOperationException("boom") },
    };

    [Theory]
    [MemberData(nameof(NeverRan), DisableDiscoveryEnumeration = true)]
    public async Task A_write_that_never_ran_is_repeated(string name, Exception failure)
    {
        (await AttemptsAsync(ResiliencePipelineNames.Write, failure)).Should().Be(2, name);
        (await AttemptsAsync(ResiliencePipelineNames.Read, failure)).Should().Be(2, name);
    }

    [Theory]
    [MemberData(nameof(MayHaveRunOnALiveConnection), DisableDiscoveryEnumeration = true)]
    public async Task A_write_that_may_have_run_is_not_repeated(string name, Exception failure)
    {
        (await AttemptsAsync(ResiliencePipelineNames.Write, failure)).Should().Be(1, name);
        (await AttemptsAsync(ResiliencePipelineNames.Read, failure)).Should().Be(2, "a read is always safe to repeat");
    }

    [Theory]
    [InlineData(CommandStatus.Sent)]
    [InlineData(CommandStatus.Unknown)]
    public async Task A_write_is_not_repeated_after_a_lost_connection_unless_its_call_site_says_it_is_repeatable(CommandStatus status) =>
        (await AttemptsAsync(ResiliencePipelineNames.Write, Lost(status))).Should().Be(1);

    internal static RedisConnectionException Lost(CommandStatus status) =>
        new(ConnectionFailureType.SocketFailure, CommandFlags.None, "connection lost", null, status);

    internal static async Task<int> AttemptsAsync(string name, Exception failure, Func<IResiliencePipeline, IResiliencePipeline>? of = null)
    {
        var pipeline = new ResiliencePipelineRig(PipelineKind.BuiltIn, name: name).Pipeline;
        var attempts = 0;
        try
        {
            await (of?.Invoke(pipeline) ?? pipeline).ExecuteAsync(_ => ++attempts == 1 ? ValueTask.FromException<int>(failure) : new ValueTask<int>(1), -1, Ct);
        }
        catch (Exception ex) when (ReferenceEquals(ex, failure))
        {
            // Not repeated.
        }

        return attempts;
    }
}
