namespace UiPath.Caching.Tests.Broadcast;

public class ConnectionStateMonitorTests : IAsyncLifetime
{
    private readonly ManualTimeProvider _clock = new(DateTimeOffset.UnixEpoch);
    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();
    private IConnectionState[] _connectionStates = default!;

    private ConnectionStateMonitor? _sut = null;

    private ConnectionStateMonitor Sut => _sut ??= new ConnectionStateMonitor(_fixture.Create<UiPath.Caching.Telemetry.ICachingTelemetryProvider>(), TimeSpan.FromMilliseconds(100), _clock, _connectionStates);

    [Fact]
    public void Works_as_expected()
    {
        var _isConnected0 = true;
        var _isConnected1 = true;
        _connectionStates[0].IsConnected.Returns(_ => _isConnected0);
        _connectionStates[1].IsConnected.Returns(_ => _isConnected1);
        Sut.IsConnected.Should().BeTrue();
        _isConnected0 = false;
        _connectionStates[0].OnConnectionFailed += Raise.Event();
        Sut.IsConnected.Should().BeFalse();
        _connectionStates[0].OnConnectionRestored += Raise.Event();
        _isConnected0 = true;
        Sut.IsConnected.Should().BeTrue();
        _isConnected0 = false;
        _connectionStates[0].OnReconnected += Raise.Event();
        Sut.IsConnected.Should().BeFalse();
    }

    [Fact]
    public void Works_as_expected_when_no_events()
    {
        var _isConnected0 = false;
        var _isConnected1 = true;
        _connectionStates[0].IsConnected.Returns(_ => _isConnected0);
        _connectionStates[1].IsConnected.Returns(_ => _isConnected1);
        Sut.IsConnected.Should().BeFalse();
        _isConnected0 = true;

        _clock.Advance(TimeSpan.FromMilliseconds(100));
        Sut.IsConnected.Should().BeTrue();
    }

    [Fact]
    public void A_state_that_throws_reads_as_not_connected_and_the_poll_keeps_running()
    {
        var throws = true;
        _connectionStates[0].IsConnected.Returns(_ => throws ? throw new InvalidOperationException("The connection is not created yet.") : true);
        _connectionStates[1].IsConnected.Returns(true);
        _ = Sut;

        // The timer's poll is the first read
        var poll = () => _clock.Advance(TimeSpan.FromMilliseconds(100));
        poll.Should().NotThrow("the poll runs on a timer, where an exception crashes the process");
        poll.Should().NotThrow();
        Sut.IsConnected.Should().BeFalse();

        throws = false;
        _clock.Advance(TimeSpan.FromMilliseconds(100));
        Sut.IsConnected.Should().BeTrue();
    }

    [Fact]
    public void Dispose_works_as_expected()
    {
        Action act = () => Sut.Dispose();
        act.Should().NotThrow();
    }

    public ValueTask DisposeAsync()
    {
        _sut?.Dispose();
        GC.SuppressFinalize(this);
        return ValueTask.CompletedTask;
    }

    public ValueTask InitializeAsync()
    {
        _connectionStates = [.. _fixture.CreateMany<IConnectionState>(2)];
        _fixture.Inject(_connectionStates);
        _fixture.Inject(TimeSpan.FromMilliseconds(100));
        return ValueTask.CompletedTask;
    }

}
