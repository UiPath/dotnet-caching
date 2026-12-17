using System.Reflection;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Broadcast;

public class ConnectionStateMonitorTests : IAsyncLifetime
{
    private const string StateReadFailedEvent = "Redis.StateReadFailed";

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
    public void A_state_that_keeps_throwing_is_tracked_once_even_when_a_healthy_state_is_read_first()
    {
        var telemetry = new RecordingTelemetryProvider();
        _connectionStates[0].IsConnected.Returns(true);
        _connectionStates[1].IsConnected.Returns(_ => throw new InvalidOperationException("The connection is not created yet."));
        _sut = new ConnectionStateMonitor(telemetry, TimeSpan.FromMilliseconds(100), _clock, _connectionStates);

        _clock.Advance(TimeSpan.FromMilliseconds(100));
        _clock.Advance(TimeSpan.FromMilliseconds(100));
        _sut.IsConnected.Should().BeFalse();

        var tracked = telemetry.Events.Where(e => e.Name == StateReadFailedEvent).ToList();
        tracked.Should().ContainSingle().Which.Properties.Should().Contain("ExceptionType", typeof(InvalidOperationException).ToString());
    }

    [Fact]
    public void A_state_that_throws_again_after_a_good_read_is_tracked_again()
    {
        var telemetry = new RecordingTelemetryProvider();
        var throws = true;
        _connectionStates[0].IsConnected.Returns(true);
        _connectionStates[1].IsConnected.Returns(_ => throws ? throw new InvalidOperationException("The connection is not created yet.") : true);
        _sut = new ConnectionStateMonitor(telemetry, TimeSpan.FromMilliseconds(100), _clock, _connectionStates);
        _clock.Advance(TimeSpan.FromMilliseconds(100));
        telemetry.Events.Count(e => e.Name == StateReadFailedEvent).Should().Be(1);

        throws = false;
        _clock.Advance(TimeSpan.FromMilliseconds(100));
        throws = true;
        _sut.IsConnected.Should().BeFalse();

        telemetry.Events.Count(e => e.Name == StateReadFailedEvent).Should().Be(2);
    }

    [Fact]
    public void A_failed_read_found_under_the_gate_is_tracked_once_the_gate_is_released()
    {
        var telemetry = new RecordingTelemetryProvider();
        var reads = 0;
        _connectionStates[0].IsConnected.Returns(true);
        _connectionStates[1].IsConnected.Returns(_ => Interlocked.Increment(ref reads) == 1 ? true : throw new InvalidOperationException("The connection is not created yet."));
        _sut = new ConnectionStateMonitor(telemetry, TimeSpan.FromMilliseconds(100), _clock, _connectionStates);
        var gate = (Lock)typeof(ConnectionStateMonitor).GetField("_gate", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(_sut)!;
        var gateFreeWhenTracked = new List<bool>();
        telemetry.EventRecorded += record =>
        {
            if (record.Name == StateReadFailedEvent)
            {
                gateFreeWhenTracked.Add(IsFreeForAnotherThread(gate));
            }
        };

        // The poll's first read passes; its confirmation read, under the gate, is the one that throws
        _clock.Advance(TimeSpan.FromMilliseconds(100));

        gateFreeWhenTracked.Should().Equal([true], "a telemetry provider that reads IsConnected would wait for the gate");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_read_that_finds_a_state_down_after_the_poll_stopped_starts_the_poll_again(bool throws)
    {
        var down = false;
        _connectionStates[0].IsConnected.Returns(true);
        _connectionStates[1].IsConnected.Returns(_ => ReadSecond(down, throws));
        var recovered = 0;
        Sut.Recovered += (_, _) => recovered++;
        _clock.Advance(TimeSpan.FromMilliseconds(100));
        _clock.HasTimers.Should().BeFalse("the healthy poll stopped");

        down = true;
        Sut.IsConnected.Should().BeFalse();
        _clock.HasTimers.Should().BeTrue("no event is coming, so the read starts the poll");

        down = false;
        _clock.Advance(TimeSpan.FromMilliseconds(100));
        Sut.IsConnected.Should().BeTrue();
        recovered.Should().Be(1);
        _clock.HasTimers.Should().BeFalse();
    }

    [Fact]
    public void A_read_that_finds_a_state_down_after_dispose_starts_no_poll()
    {
        var down = false;
        _connectionStates[0].IsConnected.Returns(true);
        _connectionStates[1].IsConnected.Returns(_ => ReadSecond(down, false));
        _ = Sut;
        _clock.Advance(TimeSpan.FromMilliseconds(100));
        down = true;
        Sut.Dispose();

        Sut.IsConnected.Should().BeFalse();

        _clock.HasTimers.Should().BeFalse();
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

    private static bool IsFreeForAnotherThread(Lock gate)
    {
        var free = false;
        var probe = new Thread(() =>
        {
            free = gate.TryEnter();
            if (free)
            {
                gate.Exit();
            }
        });
        probe.Start();
        probe.Join();
        return free;
    }

    private static bool ReadSecond(bool down, bool throws)
    {
        if (!down)
        {
            return true;
        }

        if (throws)
        {
            throw new InvalidOperationException("The connection is not created yet.");
        }

        return false;
    }
}
