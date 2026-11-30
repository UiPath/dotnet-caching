using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis.Profiling;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Tests;

public class RedisProfilerTests : IAsyncLifetime
{
    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
    private RedisProfiler? _sut = null;
    private IProfiledCommandProcessor _profiledCommandProcessor = default!;
    private ILogger<RedisProfiler> _logger = default!;
    private RedisConnectionOptions _redisConnectionOptions = default!;

    private RedisProfiler Sut => _sut ??= _fixture.Create<RedisProfiler>();


    [Fact]
    public void Profiler_with_default_session()
    {
        _redisConnectionOptions.ProfilerHasDefaultSession = true;
        var sessionId = _fixture.Create<string>();
        var disposableAction = Sut.CreateSession(sessionId);
        Sut.Count.Should().Be(1);
        var session = Sut.GetSession();
        sessionId.Should().Be(session?.UserToken?.ToString());
        disposableAction.Dispose();
        session = Sut.GetSession();
        "default".Should().Be(session?.UserToken?.ToString());
        Sut.Count.Should().Be(0);
    }

    [Fact]
    public void Profiler_with_no_default_session()
    {
        _redisConnectionOptions.ProfilerHasDefaultSession = false;
        var sessionId = _fixture.Create<string>();
        var disposableAction = Sut.CreateSession(sessionId);
        Sut.Count.Should().Be(1);
        var session = Sut.GetSession();
        sessionId.Should().Be(session?.UserToken?.ToString());
        disposableAction.Dispose();
         session = Sut.GetSession();
        session.Should().BeNull();
        Sut.Count.Should().Be(0);
    }

    [Fact]
    public void Dispose_works_as_expected()
    {
        var sessionId = _fixture.Create<string>();
        using (Sut.CreateSession(sessionId))
        {
            Sut.Dispose();
            Sut.GetSession().Should().BeNull();
        }
    }

    [Fact]
    public void Remove_old_sessions_Lifespan()
    {
        _redisConnectionOptions.ProfilerSessionMaxLifespan = _redisConnectionOptions.ProfilerFlushInterval.Multiply(2);
        _redisConnectionOptions.ProfilerSessionMaxChecks = null;
        _redisConnectionOptions.ProfilerHasDefaultSession = false;
        var sessionId = _fixture.Create<string>();
        using (Sut.CreateSession(sessionId))
        {
            _clock.Advance(_redisConnectionOptions.ProfilerFlushInterval.Multiply(3));
            Sut.GetSession().Should().BeNull();
        }
    }

    [Fact]
    public void Remove_old_sessions_MaxChecks()
    {
        _redisConnectionOptions.ProfilerSessionMaxLifespan = null;
        _redisConnectionOptions.ProfilerSessionMaxChecks = 2;
        _redisConnectionOptions.ProfilerHasDefaultSession = false;
        var sessionId = _fixture.Create<string>();
        using (Sut.CreateSession(sessionId))
        {
            for (var i = 0; i < 3; i++)
            {
                _clock.Advance(_redisConnectionOptions.ProfilerFlushInterval);
            }
            Sut.GetSession().Should().BeNull();
        }
    }

    [Fact]
    public void NoMaxSettings()
    {
        _redisConnectionOptions.ProfilerSessionMaxLifespan = null;
        _redisConnectionOptions.ProfilerSessionMaxChecks = null;
        var act = () => Sut.GetSession();
        act.Should().Throw<Exception>();
    }

    [Fact]
    public void Dispose_twice()
    {
        Sut.Dispose();

        Action act = () => Sut.Dispose();

        act.Should().NotThrow("a second Dispose must be a no-op");
    }

    [Fact]
    public void Processor_throws()
    {
        _profiledCommandProcessor.WhenForAnyArgs(x => x.Process(Arg.Any<IProfiledCommand>(), Arg.Any<string>())).Throw<Exception>();
        using var sut = Profiler(_profiledCommandProcessor, OneCommandPerSession);
        var sessionId = _fixture.Create<string>();
        var disposableAction = sut.CreateSession(sessionId);
        disposableAction.Dispose();
        sut.Count.Should().Be(0);
        _profiledCommandProcessor.Received().Process(Arg.Any<IProfiledCommand>(), Arg.Any<string>());
    }

    [Fact]
    public void Create_Session_when_disposed()
    {
        var sut = Sut;
        sut.Dispose();
        Disposable.Empty.Should().Be(sut.CreateSession(_fixture.Create<string>()));
    }

    [Theory]
    [InlineData("")]
    [InlineData(null)]
    [InlineData(" ")]
    public void Create_session_when_no_sessionId(string? sessionId)
    {
        _redisConnectionOptions.ProfilerEnabled = true;
        Sut.CreateSession(sessionId);
        Sut.Count.Should().Be(0);
    }

    [Fact]
    public void A_session_opened_on_the_leader_is_opened_and_processed_on_its_follower()
    {
        // Only the session's close processes its commands; no flush runs meanwhile.
        _redisConnectionOptions.ProfilerFlushInterval = TimeSpan.FromHours(1);
        var followerProcessor = Substitute.For<IProfiledCommandProcessor>();
        using var follower = Profiler(followerProcessor, OneCommandPerSession);
        Sut.Lead(follower);
        var sessionId = _fixture.Create<string>();

        using (Sut.CreateSession(sessionId))
        {
            follower.Count.Should().Be(1);
            follower.GetSession()!.UserToken.Should().Be(sessionId);
            followerProcessor.DidNotReceiveWithAnyArgs().Process(default!, default);
        }

        follower.Count.Should().Be(0);
        followerProcessor.ReceivedWithAnyArgs().Process(default!, default);
    }

    [Fact]
    public void A_disposed_follower_opens_no_session()
    {
        using var follower = Profiler(Substitute.For<IProfiledCommandProcessor>());
        Sut.Lead(follower);
        follower.Dispose();

        using (Sut.CreateSession(_fixture.Create<string>()))
        {
            follower.Count.Should().Be(0);
            Sut.Count.Should().Be(1);
        }
    }

    [Fact]
    public void A_profiler_leading_itself_opens_and_processes_a_session_once()
    {
        _redisConnectionOptions.ProfilerFlushInterval = TimeSpan.FromHours(1);
        var reads = 0;
        using var sut = Profiler(_profiledCommandProcessor, session =>
        {
            reads++;
            return OneCommandPerSession(session);
        });
        sut.Lead(sut);

        sut.CreateSession(_fixture.Create<string>()).Dispose();

        reads.Should().Be(1);
    }

    [Fact]
    public void A_closed_session_without_commands_is_reported_under_its_id_and_processes_nothing()
    {
        _redisConnectionOptions.ProfilerFlushInterval = TimeSpan.FromHours(1);
        var logger = new CapturingLogger();
        using var sut = new RedisProfiler(
            _profiledCommandProcessor,
            Substitute.For<ICachingTelemetryProvider>(),
            logger,
            Options.Create(_redisConnectionOptions),
            _clock);

        sut.CreateSession("test").Dispose();

        logger.Messages.Should().Contain("Disposing profiling session test. Count:0");
        _profiledCommandProcessor.DidNotReceiveWithAnyArgs().Process(default!, default);
    }

    [Fact]
    public void A_flush_tick_signalled_during_construction_does_not_fault_the_worker()
    {
        _redisConnectionOptions.ProfilerHasDefaultSession = false;

        var act = () => new RedisProfiler(
            _profiledCommandProcessor,
            Substitute.For<ICachingTelemetryProvider>(),
            _logger,
            Options.Create(_redisConnectionOptions),
            new ImmediateTickTimeProvider()).Dispose();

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
        _fixture.Inject<TimeProvider>(_clock);
        _profiledCommandProcessor = _fixture.Freeze<IProfiledCommandProcessor>();
        _logger = NullLogger<RedisProfiler>.Instance;
        _fixture.Inject(_logger);
        _redisConnectionOptions = new RedisConnectionOptions
        {
            ProfilerEnabled = true,
            ProfilerFlushInterval = TimeSpan.FromMilliseconds(100),
            ProfilerHasDefaultSession = true,
        };
        _fixture.Inject(Options.Create(_redisConnectionOptions));
        return ValueTask.CompletedTask;
    }

    private static ProfileInfo OneCommandPerSession(ProfilingSession? session) =>
        new(1, session?.UserToken?.ToString(), [Substitute.For<IProfiledCommand>()]);

    private RedisProfiler Profiler(IProfiledCommandProcessor processor, Func<ProfilingSession?, ProfileInfo>? readSession = null) =>
        new(
            processor,
            Substitute.For<ICachingTelemetryProvider>(),
            _logger,
            Options.Create(_redisConnectionOptions),
            _clock,
            readSession ?? (session => new ProfileInfo(0, session?.UserToken?.ToString(), [])));

    private sealed class CapturingLogger : ILogger<RedisProfiler>
    {
        public List<string> Messages { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Messages.Add(formatter(state, exception));
    }

    private sealed class ImmediateTickTimeProvider : TimeProvider
    {
        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            callback(state);
            return new NoopTimer();
        }

        private sealed class NoopTimer : ITimer
        {
            public bool Change(TimeSpan dueTime, TimeSpan period) => true;

            public void Dispose()
            {
            }

            public ValueTask DisposeAsync()
            {
                return ValueTask.CompletedTask;
            }
        }
    }
}
