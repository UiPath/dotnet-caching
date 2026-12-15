using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public class ConnectionHandshakeTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Each_connected_server_gets_one_ping_and_a_disconnected_one_none()
    {
        var connected = new Node(true);
        var disconnected = new Node(false);
        connected.Reply.SetResult(TimeSpan.Zero);

        await ConnectionHandshake.WaitAsync(Multiplexer(connected, disconnected), null, Ct);

        connected.Pings.Should().Be(1);
        disconnected.Pings.Should().Be(0);
    }

    [Fact]
    public async Task A_multiplexer_without_a_connected_server_is_not_waited_for()
    {
        var node = new Node(false);

        await ConnectionHandshake.WaitAsync(Multiplexer(node), null, Ct);

        node.Pings.Should().Be(0);
    }

    [Fact]
    public async Task A_ping_that_fails_ends_the_wait_and_is_reported()
    {
        var node = new Node(true);
        node.Reply.SetException(new TimeoutException("no reply"));
        Exception? reported = null;

        await ConnectionHandshake.WaitAsync(Multiplexer(node), error => reported = error, Ct);

        reported.Should().BeOfType<TimeoutException>();
    }

    [Fact]
    public async Task The_dedicated_state_connection_is_returned_only_after_the_first_reply()
    {
        var node = new Node(true);

        var opened = SideConnections.AwaitAsync(Task.FromResult(Multiplexer(node)), Ct);

        opened.IsCompleted.Should().BeFalse();
        node.Pings.Should().Be(1);
        node.Reply.SetResult(TimeSpan.Zero);
        (await opened).Should().NotBeNull();
    }

    [Fact]
    public async Task The_master_channel_connection_waits_for_the_first_reply_too()
    {
        var node = new Node(true);
        var topology = new MultiplexerTopology(
            Multiplexer(node), string.Empty, true, new Version(7, 4), connect: _ => Task.FromResult(Multiplexer(node)));

        var opening = topology.OpenAsync(new DnsEndPoint("primary", 6379), Ct);

        opening.IsCompleted.Should().BeFalse();
        node.Pings.Should().Be(1);
        node.Reply.SetResult(TimeSpan.Zero);
        await using var channel = await opening;
    }

    private static IConnectionMultiplexer Multiplexer(params Node[] nodes) =>
        InterceptingProxy.Wrap<IConnectionMultiplexer>(null!, (method, args) => method.Name switch
        {
            nameof(IConnectionMultiplexer.GetEndPoints) => nodes.Select(node => node.EndPoint).ToArray(),
            nameof(IConnectionMultiplexer.GetServer) when args[0] is EndPoint endpoint => nodes.Single(node => node.EndPoint.Equals(endpoint)).Server,
            nameof(IConnectionMultiplexer.GetDatabase) => Substitute.For<IDatabase>(),
            nameof(IAsyncDisposable.DisposeAsync) => default(ValueTask),
            "get_Configuration" => "primary:6379",
            _ => throw new NotSupportedException(method.Name),
        });

    private sealed class Node
    {
        private static int Ports;
        private int _pings;

        public Node(bool connected)
        {
            EndPoint = new DnsEndPoint("primary", Interlocked.Increment(ref Ports));
            Server = InterceptingProxy.Wrap<IServer>(null!, (method, _) => method.Name switch
            {
                "get_IsConnected" => connected,
                nameof(IServer.PingAsync) => Ping(),
                _ => throw new NotSupportedException(method.Name),
            });
        }

        public EndPoint EndPoint { get; }

        public IServer Server { get; }

        public TaskCompletionSource<TimeSpan> Reply { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int Pings => Volatile.Read(ref _pings);

        private Task<TimeSpan> Ping()
        {
            Interlocked.Increment(ref _pings);
            return Reply.Task;
        }
    }
}
