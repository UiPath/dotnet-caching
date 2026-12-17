using System.Text;
using NSubstitute.ExceptionExtensions;
using StackExchange.Redis;

namespace UiPath.Caching.Migration.Tests;

public sealed class StreamKeyScanTests
{
    private const string Pattern = "orders:st:*";

    private readonly IDatabase _database = Substitute.For<IDatabase>();
    private readonly IConnectionMultiplexer _multiplexer = Substitute.For<IConnectionMultiplexer>();

    public StreamKeyScanTests() => _database.Multiplexer.Returns(_multiplexer);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task On_a_cluster_with_no_primary_to_ask_the_scan_fails_since_a_routed_scan_is_answered_by_one_shard()
    {
        var replica = Server(ServerType.Cluster, replica: true);
        _multiplexer.GetServers().Returns([replica]);
        _database.ExecuteAsync("SCAN", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>()).Returns(Page("orders:st:a"));

        var scan = () => Scan().ScanAsync(Ct);

        await scan.Should().ThrowAsync<InvalidOperationException>().WithMessage("No primary of the cluster is known*");
    }

    [Fact]
    public async Task With_no_primary_known_and_no_cluster_the_scan_is_the_one_the_client_routes()
    {
        var replica = Server(ServerType.Standalone, replica: true);
        _multiplexer.GetServers().Returns([replica]);
        _database.ExecuteAsync("SCAN", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>()).Returns(Page("orders:st:a"));

        (await Scan().ScanAsync(Ct)).Select(key => key.Key.ToString()).Should().Equal("orders:st:a");
    }

    [Fact]
    public async Task A_key_that_is_not_text_comes_back_with_the_bytes_it_is_stored_with()
    {
        byte[] stored = [.. "orders:st:"u8, 0xC3, 0x28];
        var replica = Server(ServerType.Standalone, replica: true);
        _multiplexer.GetServers().Returns([replica]);
        _database.ExecuteAsync("SCAN", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>())
            .Returns(RedisResult.Create([RedisResult.Create((RedisValue)"0"), RedisResult.Create([(RedisValue)stored])]));

        var keys = await Scan().ScanAsync(Ct);

        ((byte[]?)keys.Should().ContainSingle().Subject.Key).Should().Equal(stored, "a key read as text and written back is another key, whose groups are nobody's");
    }

    [Fact]
    public async Task The_streams_the_pattern_names_are_the_applications_own_when_it_says_so_and_a_topics_stream_is_what_the_topic_says()
    {
        var replica = Server(ServerType.Standalone, replica: true);
        _multiplexer.GetServers().Returns([replica]);
        _database.ExecuteAsync("SCAN", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>()).Returns(Page("orders:st:audit", "orders:st:mail"));
        _database.KeyTypeAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(RedisType.Stream);
        var scan = new StreamKeyScan(_ => ValueTask.FromResult(_database), Pattern, _ => ValueTask.FromResult(string.Empty))
        {
            OwnPattern = true,
            TopicKeys = [new("custom:orders", Own: false), new("orders:st:mail", Own: false)],
        };

        var keys = await scan.ScanAsync(Ct);

        keys.Select(key => (Key: key.Key.ToString(), key.Own)).Should().BeEquivalentTo(
            [("orders:st:audit", true), ("orders:st:mail", true), ("custom:orders", false)],
            "one topic with a key strategy of its own takes nothing from the streams the pattern names");
    }

    [Fact]
    public async Task A_topics_stream_that_the_pattern_names_too_is_the_applications_own_when_either_says_so()
    {
        var replica = Server(ServerType.Standalone, replica: true);
        _multiplexer.GetServers().Returns([replica]);
        _database.ExecuteAsync("SCAN", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>()).Returns(Page("orders:st:audit", "orders:st:mail"));
        var scan = new StreamKeyScan(_ => ValueTask.FromResult(_database), Pattern, _ => ValueTask.FromResult(string.Empty)) { TopicKeys = [new("orders:st:mail", Own: true)] };

        var keys = await scan.ScanAsync(Ct);

        keys.Select(key => (Key: key.Key.ToString(), key.Own)).Should().BeEquivalentTo([("orders:st:audit", false), ("orders:st:mail", true)]);
        _ = _database.DidNotReceive().KeyTypeAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task A_given_pattern_with_no_topic_stream_to_look_up_asks_for_no_prefix()
    {
        var replica = Server(ServerType.Standalone, replica: true);
        _multiplexer.GetServers().Returns([replica]);
        _database.ExecuteAsync("SCAN", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>()).Returns(Page("orders:st:a"));
        var scan = new StreamKeyScan(_ => ValueTask.FromResult(_database), Pattern, _ => throw new InvalidOperationException("The prefix was asked for."));

        (await scan.ScanAsync(Ct)).Select(key => key.Key.ToString()).Should().Equal("orders:st:a");
    }

    [Theory]
    [InlineData("orders:st:*", "orders:st:?", "orders:st:*")]
    [InlineData("tenant[1]:*:events", "tenant[1]:?:events", @"tenant\[1\]:*:events")]
    [InlineData(@"a*b?\:*:c*", @"a*b?\:?:c*", @"a\*b\?\\:*:c\*")]
    [InlineData("*:x:*", "?:x:?", "*:x:*")]
    [InlineData("events[1]", "events[1]", @"events\[1\]")]
    public void The_derived_pattern_matches_what_lies_on_either_side_of_the_stream_name_as_it_is_written(string any, string other, string expected) =>
        StreamKeyScan.NamePattern(any, other).Should().Equal(Encoding.UTF8.GetBytes(expected));

    [Fact]
    public void The_derived_pattern_keeps_the_bytes_of_a_key_that_is_not_text()
    {
        byte[] any = [0xC3, 0x28, (byte)'[', (byte)':', (byte)'*'];
        byte[] other = [0xC3, 0x28, (byte)'[', (byte)':', (byte)'?'];

        StreamKeyScan.NamePattern(any, other).Should().Equal([0xC3, 0x28, (byte)'\\', (byte)'[', (byte)':', (byte)'*'], "a pattern read as text names other keys");
    }

    [Theory]
    [InlineData("orders:2a", "orders:3f")]
    [InlineData("orders:*", "orders:??")]
    [InlineData("orders:%2a", "orders:?")]
    public void A_key_that_does_not_carry_the_stream_name_as_it_is_written_has_no_pattern(string any, string other) =>
        StreamKeyScan.NamePattern(any, other).Should().BeNull();

    [Fact]
    public async Task A_key_strategy_that_no_pattern_names_fails_the_listing_before_anything_is_scanned()
    {
        var scan = new StreamKeyScan(_ => ValueTask.FromResult(_database), RedisValue.Null, _ => ValueTask.FromResult(string.Empty)) { Derived = true, Unnamed = true };

        var listing = () => scan.ScanAsync(Ct);

        await listing.Should().ThrowAsync<InvalidOperationException>().WithMessage("*MaintainerSearchPattern*");
        _ = _database.DidNotReceive().ExecuteAsync(Arg.Any<string>(), Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task The_derived_pattern_is_sent_with_its_bytes_under_the_stored_prefix_matched_as_it_is_written()
    {
        var replica = Server(ServerType.Standalone, replica: true);
        _multiplexer.GetServers().Returns([replica]);
        _database.ExecuteAsync("SCAN", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>()).Returns(Page());
        byte[] pattern = [0xC3, 0x28, (byte)':', (byte)'*'];
        var scan = new StreamKeyScan(_ => ValueTask.FromResult(_database), pattern, _ => ValueTask.FromResult("svc[1]:")) { Derived = true };

        await scan.ScanAsync(Ct);

        RedisValue sent = (byte[])[.. @"svc\[1\]:"u8, .. pattern];
        _ = _database.Received(1).ExecuteAsync("SCAN", Arg.Is<ICollection<object>>(arguments => arguments.OfType<RedisValue>().Contains(sent)), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task The_primaries_are_scanned_at_once_a_thousand_keys_a_page()
    {
        var slow = Server(ServerType.Cluster, replica: false);
        var fast = Server(ServerType.Cluster, replica: false);
        var first = new TaskCompletionSource<RedisResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        slow.ExecuteAsync(Arg.Any<int>(), "SCAN", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>()).Returns(first.Task);
        fast.ExecuteAsync(Arg.Any<int>(), "SCAN", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>()).Returns(Page("orders:st:b"));
        _multiplexer.GetServers().Returns([slow, fast]);

        var scan = Scan().ScanAsync(Ct);

        _ = fast.Received(1).ExecuteAsync(Arg.Any<int>(), "SCAN", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>());
        scan.IsCompleted.Should().BeFalse("the first primary has not answered yet, and the second was asked all the same");
        first.SetResult(Page("orders:st:a"));
        (await scan).Select(key => key.Key.ToString()).Should().BeEquivalentTo("orders:st:a", "orders:st:b");
        _ = fast.Received(1).ExecuteAsync(Arg.Any<int>(), "SCAN", Arg.Is<ICollection<object>>(arguments => arguments.Contains(1000)), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task A_primary_whose_scan_fails_stops_the_scans_of_the_others_and_its_failure_is_the_one_thrown()
    {
        var slow = Server(ServerType.Cluster, replica: false);
        var failing = Server(ServerType.Cluster, replica: false);
        var never = new TaskCompletionSource<RedisResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        slow.ExecuteAsync(Arg.Any<int>(), "SCAN", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>()).Returns(never.Task);
        failing.ExecuteAsync(Arg.Any<int>(), "SCAN", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>())
            .ThrowsAsync(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "down"));
        _multiplexer.GetServers().Returns([slow, failing]);

        // Bounded, so a scan that is left to run to its end fails the test and does not hang it.
        var scan = () => Scan().ScanAsync(Ct).WaitAsync(TimeSpan.FromSeconds(30), Ct);

        await scan.Should().ThrowAsync<RedisConnectionException>("the listing has failed, so the other primary is not scanned to its end");
    }

    private static RedisResult Page(params string[] keys) =>
        RedisResult.Create([RedisResult.Create((RedisValue)"0"), RedisResult.Create([.. keys.Select(key => (RedisValue)key)])]);

    private static IServer Server(ServerType type, bool replica)
    {
        var server = Substitute.For<IServer>();
        server.ServerType.Returns(type);
        server.IsReplica.Returns(replica);
        server.IsConnected.Returns(true);
        return server;
    }

    private StreamKeyScan Scan() =>
        new(_ => ValueTask.FromResult(_database), Pattern, _ => ValueTask.FromResult(string.Empty));
}
