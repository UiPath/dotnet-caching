using System.Text;
using NSubstitute.ExceptionExtensions;
using StackExchange.Redis;

namespace UiPath.Caching.Migration.Tests;

public sealed class StoredKeyPrefixTests
{
    // A decorated database: its type tells no prefix, so the server is asked.
    private readonly IDatabase _database = Substitute.For<IDatabase>();
    private readonly IRedisConnector _connector = Substitute.For<IRedisConnector>();

    public StoredKeyPrefixTests() => _connector.Database.Returns(_ => _database);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_probe_that_fails_fails_the_listing_and_the_configured_prefix_is_not_used_in_its_place()
    {
        Fail(_database);
        var prefix = new StoredKeyPrefix(() => _connector, "configured:");

        var asked = () => prefix.GetAsync(Ct).AsTask();

        await asked.Should().ThrowAsync<InvalidOperationException>().WithMessage("*did not answer the key prefix probe*");
    }

    [Fact]
    public async Task A_probe_that_is_answered_with_something_else_tells_no_prefix()
    {
        Answer(_database, "PONG");
        var prefix = new StoredKeyPrefix(() => _connector, string.Empty);

        var asked = () => prefix.GetAsync(Ct).AsTask();

        await asked.Should().ThrowAsync<InvalidOperationException>().WithMessage("*did not answer the key prefix probe*");
    }

    [Fact]
    public async Task A_prefix_is_kept_only_once_its_database_told_it_and_another_database_is_asked_again()
    {
        var prefix = new StoredKeyPrefix(() => _connector, string.Empty);
        Fail(_database);
        var failed = () => prefix.GetAsync(Ct).AsTask();
        await failed.Should().ThrowAsync<InvalidOperationException>();

        Answer(_database, "svc:" + ConnectorKeyPrefix.ProbeMarker);
        (await prefix.GetAsync(Ct)).Should().Be("svc:", "a probe that failed left nothing to use");
        (await prefix.GetAsync(Ct)).Should().Be("svc:");
        _ = _database.Received(2).ExecuteAsync("ECHO", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>());

        var other = Substitute.For<IDatabase>();
        Answer(other, "other:" + ConnectorKeyPrefix.ProbeMarker);
        _connector.Database.Returns(other);
        (await prefix.GetAsync(Ct)).Should().Be("other:");
    }

    [Fact]
    public async Task A_connector_that_hands_out_a_new_database_on_every_access_is_asked_once_for_its_connection()
    {
        var multiplexer = Substitute.For<IConnectionMultiplexer>();
        var databases = new List<IDatabase>();
        _connector.Database.Returns(_ =>
        {
            var database = Substitute.For<IDatabase>();
            database.Multiplexer.Returns(multiplexer);
            Answer(database, "svc:" + ConnectorKeyPrefix.ProbeMarker);
            databases.Add(database);
            return database;
        });
        var prefix = new StoredKeyPrefix(() => _connector, "svc:");

        (await prefix.GetAsync(Ct)).Should().Be("svc:");
        (await prefix.GetAsync(Ct)).Should().Be("svc:");
        (await prefix.GetAsync(Ct)).Should().Be("svc:");

        databases.Should().HaveCount(3);
        databases.Sum(database => database.ReceivedCalls().Count(call => call.GetMethodInfo().Name == nameof(IDatabase.ExecuteAsync))).Should().Be(1, "the wrapper is new on every access, the connection it wraps is not");

        // Another connection is another server to ask.
        multiplexer = Substitute.For<IConnectionMultiplexer>();
        (await prefix.GetAsync(Ct)).Should().Be("svc:");
        databases.Sum(database => database.ReceivedCalls().Count(call => call.GetMethodInfo().Name == nameof(IDatabase.ExecuteAsync))).Should().Be(2);
    }

    [Fact]
    public async Task A_probe_answered_with_no_prefix_is_taken_at_its_word_only_when_none_is_configured()
    {
        Answer(_database, ConnectorKeyPrefix.ProbeMarker);

        (await new StoredKeyPrefix(() => _connector, string.Empty).GetAsync(Ct)).Should().BeEmpty();
        var conflicting = () => new StoredKeyPrefix(() => _connector, "configured:").GetAsync(Ct).AsTask();
        await conflicting.Should().ThrowAsync<InvalidOperationException>("a decorator may send the probe past its own prefixing").WithMessage("*no prefix while KeyPrefix is 'configured:'*");
    }

    [Fact]
    public async Task With_no_connector_nothing_prepends_but_the_setting() =>
        (await new StoredKeyPrefix(() => null, "configured:").GetAsync(Ct)).Should().Be("configured:");

    private static void Fail(IDatabase database) =>
        database.ExecuteAsync("ECHO", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>()).ThrowsAsync(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "down"));

    private static void Answer(IDatabase database, string echoed) =>
        database.ExecuteAsync("ECHO", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>()).Returns(RedisResult.Create((RedisValue)Encoding.UTF8.GetBytes(echoed)));
}
