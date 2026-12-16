using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace UiPath.Caching.Migration.Tests;

// The source timeout a router with a source connection takes when UseSourceTimeout is not set.
public sealed class SourceClientTimeoutTests
{
    private readonly RecordingLogger _logger = new();

    [Fact]
    public void Without_a_source_connection_the_timeout_is_30_seconds() =>
        SourceClientTimeout.Of(null, _logger).Should().Be(TimeSpan.FromSeconds(30));

    [Theory]
    [InlineData("localhost:6379,syncTimeout=1500,asyncTimeout=4000", 1500, 4000)]
    [InlineData("localhost:6379,syncTimeout=6000,asyncTimeout=2000", 6000, 6000)]
    [InlineData("localhost:6379,syncTimeout=60000,asyncTimeout=60000", 60000, 30000)]
    public void The_timeout_is_the_larger_of_the_client_sync_and_async_timeouts_and_at_most_30_seconds(string configuration, int syncMilliseconds, int expectedMilliseconds)
    {
        var database = Database(configuration, syncMilliseconds);

        SourceClientTimeout.Of(() => database, _logger).Should().Be(TimeSpan.FromMilliseconds(expectedMilliseconds));
        _logger.Entries.Should().BeEmpty();
    }

    [Theory]
    [InlineData("localhost:6379,syncTimeout=1200,asyncTimeout=2000", 1200, 2000)]
    [InlineData("localhost:6379,syncTimeout=1200", 1200, 1200)]
    [InlineData("localhost:6379", 1200, 1200)]
    public void A_client_below_the_stock_5_seconds_gets_its_own_timeout(string configuration, int syncMilliseconds, int expectedMilliseconds)
    {
        var database = Database(configuration, syncMilliseconds);

        SourceClientTimeout.Of(() => database, _logger).Should().Be(TimeSpan.FromMilliseconds(expectedMilliseconds));
    }

    [Fact]
    public void A_source_connection_that_cannot_be_read_gives_30_seconds_and_a_warning()
    {
        Func<IDatabase> broken = () => throw new InvalidOperationException("not connected yet");

        SourceClientTimeout.Of(broken, _logger).Should().Be(TimeSpan.FromSeconds(30));
        _logger.Entries.Should().ContainSingle(entry => entry.Level == LogLevel.Warning);
    }

    private static IDatabase Database(string configuration, int syncMilliseconds)
    {
        var multiplexer = Substitute.For<IConnectionMultiplexer>();
        multiplexer.Configuration.Returns(configuration);
        multiplexer.TimeoutMilliseconds.Returns(syncMilliseconds);
        var database = Substitute.For<IDatabase>();
        database.Multiplexer.Returns(multiplexer);
        return database;
    }
}
