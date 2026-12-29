using System.Reflection;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;
using InterceptingProxy = UiPath.Caching.Tests.Redis.InterceptingProxy;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>A side gives the strong evidence only when a plain read, a transaction and a script all show it, and a side that does not answer says nothing.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class EvidenceProbeTests(RedisContainerFixture fixture) : IAsyncLifetime
{
    private const string Unknown = "NOSUCHCOMMAND";
    private readonly RedisKey _key = "evidence-probe:{" + Guid.NewGuid().ToString("N") + "}:mark";
    private readonly ManualTimeProvider _time = new(DateTimeOffset.UnixEpoch);
    private ConnectionMultiplexer? _connection;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private IDatabase Db => _connection!.GetDatabase();

    public async ValueTask InitializeAsync()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        _connection = await ConnectionMultiplexer.ConnectAsync($"{fixture.ConnectionString},allowAdmin=true");
    }

    public async ValueTask DisposeAsync()
    {
        if (_connection is { } connection)
        {
            await connection.DisposeAsync();
        }
    }

    [Fact]
    public async Task A_server_that_shows_both_ids_in_every_form_gives_it_and_nothing_is_written()
    {
        (await AskAsync(Db)).Should().Be(EvidenceAnswer.Given);

        (await Db.KeyExistsAsync(_key)).Should().BeFalse();
    }

    // The simple mode needs scripts too, so a server without them stays with the mode and the refusals it always had.
    [Theory]
    [InlineData("-info", false)]
    [InlineData("-@scripting", true)]
    public async Task A_user_without_the_right_to_read_the_server_info_lacks_it_and_one_without_scripts_does_not(string denied, bool given)
    {
        Assert.SkipUnless(fixture.SupportsAcl, "Needs ACL SETUSER, which this server does not allow.");
        var user = "evidence-" + Guid.NewGuid().ToString("N");
        await RedisTestKeys.OnPrimariesAsync(Db.Multiplexer, "ACL", "SETUSER", user, "on", ">evidence", "~*", "&*", "+@all", denied);
        try
        {
            var options = ConfigurationOptions.Parse(fixture.ConnectionString);
            (options.User, options.Password, options.AllowAdmin) = (user, "evidence", true);
            await using var limited = await ConnectionMultiplexer.ConnectAsync(options);

            var answer = await AskAsync(limited.GetDatabase());

            answer.Answered.Should().BeTrue();
            (answer.Lacks is null).Should().Be(given);
            (answer.Lacks ?? "INFO is refused: ").Should().StartWith("INFO is refused: ");
        }
        finally
        {
            await RedisTestKeys.OnPrimariesAsync(Db.Multiplexer, "ACL", "DELUSER", user);
        }
    }

    [Theory]
    [InlineData("INFO")]
    [InlineData("CLIENT")]
    public async Task A_server_that_refuses_to_queue_a_command_lacks_it(string refused)
    {
        var database = Wrapped(transaction: (inner, command, args) => inner.ExecuteAsync(command == refused ? Unknown : command, args));

        Lacks(await AskAsync(database), "a transaction with CLIENT ID and INFO is refused: EXECABORT *");
    }

    [Theory]
    [InlineData("INFO", "a transaction refuses INFO: ERR not here")]
    [InlineData("CLIENT", "a transaction refuses CLIENT ID: ERR not here")]
    public async Task A_command_that_fails_inside_the_transaction_is_named(string refused, string reason)
    {
        var database = Wrapped(transaction: (inner, command, args) =>
            command == refused ? inner.ExecuteAsync("EVAL", "return redis.error_reply('ERR not here')", 0) : inner.ExecuteAsync(command, args));

        Lacks(await AskAsync(database), reason);
    }

    [Fact]
    public async Task A_transaction_that_shows_no_replication_id_lacks_it()
    {
        var database = Wrapped(transaction: (inner, command, args) => command == "INFO" ? inner.ExecuteAsync("INFO", "server") : inner.ExecuteAsync(command, args));

        Lacks(await AskAsync(database), "INFO in a transaction has no master_replid");
    }

    [Theory]
    [InlineData("'INFO'", "'" + Unknown + "'", "a script is refused: *")]
    [InlineData("master_replid:", "no_such_field:", "INFO in a script has no run_id or no master_replid")]
    public async Task A_script_that_cannot_read_the_ids_lacks_it(string text, string replacement, string reason)
    {
        var database = Wrapped(script: script => script.Replace(text, replacement, StringComparison.Ordinal));

        Lacks(await AskAsync(database), reason);
    }

    [Theory]
    [InlineData("LOADING Redis is loading the dataset in memory")]
    [InlineData("BUSY Redis is busy running a script.")]
    [InlineData("MOVED 1 other:6379")]
    [InlineData("READONLY You can't write against a read only replica.")]
    public async Task A_server_that_is_not_ready_or_has_moved_gave_no_answer(string message)
    {
        var database = Wrapped(script: _ => throw new RedisServerException(RedisErrorKind.None, CommandFlags.None, message));

        (await AskAsync(database)).Should().Be(EvidenceAnswer.None);
    }

    [Fact]
    public async Task A_lost_connection_gave_no_answer()
    {
        var database = Wrapped(script: _ => throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "lost"));

        (await AskAsync(database)).Should().Be(EvidenceAnswer.None);
    }

    [Fact]
    public async Task A_server_that_stays_silent_gave_no_answer_after_five_seconds()
    {
        var silent = InterceptingProxy.Wrap(Db, (method, _) => method.Name == nameof(IDatabase.ScriptEvaluateAsync) ? new TaskCompletionSource<RedisResult>().Task : InterceptingProxy.Proceed);
        var asked = AskAsync(silent);
        await _time.WhenTimersCreatedAsync(0);
        _time.Advance(TimeSpan.FromSeconds(5));

        (await asked).Should().Be(EvidenceAnswer.None);
    }

    private static void Lacks(EvidenceAnswer answer, string reason)
    {
        answer.Answered.Should().BeTrue();
        answer.Lacks.Should().Match(reason);
    }

    private static (string Command, object[] Args)? Queued(MethodInfo method, object?[] args) =>
        method.Name == nameof(ITransaction.ExecuteAsync) && args is [string command, object[] values, ..] ? (command, values) : null;

    private Task<EvidenceAnswer> AskAsync(IDatabase database) => EvidenceProbe.AskAsync(database, _key, _time, Ct);

    // The real server with another command or script in place of the one a form sends.
    private IDatabase Wrapped(Func<ITransaction, string, object[], Task<RedisResult>>? transaction = null, Func<string, string>? script = null) =>
        InterceptingProxy.Wrap(Db, (method, args) =>
        {
            if (transaction is not null && method.Name == nameof(IDatabase.CreateTransaction))
            {
                var inner = (ITransaction)method.Invoke(Db, args)!;
                return InterceptingProxy.Wrap(inner, (queued, values) => Queued(queued, values) is { } call ? transaction(inner, call.Command, call.Args) : InterceptingProxy.Proceed);
            }

            if (script is not null && method.Name == nameof(IDatabase.ScriptEvaluateAsync))
            {
                args[0] = script((string)args[0]!);
            }

            return InterceptingProxy.Proceed;
        });
}
