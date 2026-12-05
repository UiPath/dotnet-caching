using System.Net;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute.ExceptionExtensions;
using StackExchange.Redis;
using UiPath.Caching.Redis;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Redis;

public class RedisConnectorHandshakeTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Connect_waits_for_a_reply_from_a_connected_server()
    {
        var server = new Server();
        using var connector = server.NewConnector();

        var connect = connector.ConnectAsync(Ct).AsTask();
        await server.PingSent.Task.WaitAsync(Bound, Ct);

        connect.IsCompleted.Should().BeFalse("the connection is handed out once the server has answered");
        server.Reply.SetResult(TimeSpan.Zero);
        await connect.WaitAsync(Bound, Ct);
        server.Log.Records.Should().BeEmpty();
    }

    [Fact]
    public async Task Connect_does_not_ask_a_server_that_is_not_connected()
    {
        var server = new Server(connected: false);
        using var connector = server.NewConnector();

        await connector.ConnectAsync(Ct).AsTask().WaitAsync(Bound, Ct);

        server.Pings.Should().Be(0);
        server.Log.Records.Should().BeEmpty();
    }

    [Fact]
    public async Task Connect_succeeds_when_the_reply_is_a_failure()
    {
        var server = new Server();
        server.Reply.SetException(new TimeoutException("timeout"));
        using var connector = server.NewConnector();

        await connector.ConnectAsync(Ct).AsTask().WaitAsync(Bound, Ct);

        server.Log.Records.Should().ContainSingle().Which.Level.Should().Be(LogLevel.Debug);
    }

    [Fact]
    public async Task Connect_succeeds_when_the_servers_cannot_be_read()
    {
        var server = new Server(serverFault: new NotSupportedException("no server API"));
        using var connector = server.NewConnector();

        await connector.ConnectAsync(Ct).AsTask().WaitAsync(Bound, Ct);

        server.Pings.Should().Be(0);
        server.Log.Records.Should().ContainSingle().Which.Level.Should().Be(LogLevel.Debug);
    }

    [Fact]
    public async Task Dispose_ends_the_wait_for_the_reply()
    {
        var server = new Server();
        var connector = server.NewConnector();
        var connect = connector.ConnectAsync(Ct).AsTask();
        await server.PingSent.Task.WaitAsync(Bound, Ct);

        connector.Dispose();

        var ended = async () => await connect.WaitAsync(Bound, Ct);
        await ended.Should().ThrowAsync<ObjectDisposedException>("the reply never comes, and the connection is not handed out after Dispose");
    }

    [Fact]
    public async Task A_forced_reconnect_waits_for_a_reply_too()
    {
        var server = new Server();
        server.Reply.SetResult(TimeSpan.Zero);
        using var connector = server.NewConnector();
        await connector.ConnectAsync(Ct).AsTask().WaitAsync(Bound, Ct);
        var reconnected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        connector.OnReconnected += (_, _) => reconnected.TrySetResult();

        connector.ForceReconnect();
        await reconnected.Task.WaitAsync(Bound, Ct);

        server.Pings.Should().Be(2);
    }

    private sealed class Server
    {
        private readonly IConnectionMultiplexer _multiplexer = Substitute.For<IConnectionMultiplexer>();
        private int _pings;

        public Server(bool connected = true, Exception? serverFault = null)
        {
            var redisServer = Substitute.For<IServer>();
            redisServer.IsConnected.Returns(connected);
            redisServer.PingAsync(Arg.Any<CommandFlags>()).Returns(_ =>
            {
                Interlocked.Increment(ref _pings);
                PingSent.TrySetResult();
                return Reply.Task;
            });
            _multiplexer.GetEndPoints(Arg.Any<bool>()).Returns([new DnsEndPoint("localhost", 6379)]);
            if (serverFault is null)
            {
                _multiplexer.GetServer(Arg.Any<EndPoint>(), Arg.Any<object>()).Returns(redisServer);
            }
            else
            {
                _multiplexer.GetServer(Arg.Any<EndPoint>(), Arg.Any<object>()).Throws(serverFault);
            }
        }

        public RecordedLogger Log { get; } = new();

        public TaskCompletionSource PingSent { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource<TimeSpan> Reply { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int Pings => Volatile.Read(ref _pings);

        public RedisConnector NewConnector()
        {
            var options = Options.Create(new RedisConnectionOptions { ConnectionString = "localhost:6379", EnableHangDetection = false });
            var optionsProvider = new RedisConfigurationOptionsProvider(NullLoggerFactory.Instance, options);
            return new RedisConnector(NullTelemetryProvider.Instance, optionsProvider, new Factory(_multiplexer), options, null, null, null, Log);
        }
    }

    private sealed class Factory(IConnectionMultiplexer multiplexer) : IConnectionMultiplexerFactory
    {
        public ValueTask<IConnectionMultiplexer> CreateAsync(ConfigurationOptions configuration, CancellationToken cancellationToken = default) => new(multiplexer);
    }
}
