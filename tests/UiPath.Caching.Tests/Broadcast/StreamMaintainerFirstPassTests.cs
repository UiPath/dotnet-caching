using System.Net;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Broadcast;

public class StreamMaintainerFirstPassTests
{
    private static readonly TimeSpan LongInterval = TimeSpan.FromMinutes(30);
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan Tick = TimeSpan.FromSeconds(1);

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
    private readonly SemaphoreSlim _passes = new(0);
    private int _lockCalls;

    [Theory]
    [InlineData(0.0, 1)]
    [InlineData(0.5, 3)]
    [InlineData(1.0, 5)]
    public async Task The_first_pass_runs_after_the_drawn_delay_and_not_before(double fraction, int minutes)
    {
        var delay = TimeSpan.FromMinutes(minutes);
        var maintainer = Create(LongInterval, fraction);
        await maintainer.StartAsync(CancellationToken.None);
        await _clock.WhenTimerAsync(() => _clock.HasTimerDueIn(delay));

        _clock.Advance(delay - Tick);
        Volatile.Read(ref _lockCalls).Should().Be(0);

        _clock.Advance(Tick);
        await _passes.WaitAsync(HangGuard, TestContext.Current.CancellationToken);
        Volatile.Read(ref _lockCalls).Should().Be(1);

        await maintainer.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task A_check_interval_shorter_than_the_drawn_delay_caps_it()
    {
        var interval = TimeSpan.FromSeconds(30);
        var random = new SequenceRandom(1.0);
        var maintainer = Create(interval, random);
        await maintainer.StartAsync(CancellationToken.None);
        await _clock.WhenTimerAsync(() => _clock.HasTimerDueIn(interval));
        random.Draws.Should().Be(1, "the delay is drawn first and the interval then caps it");

        _clock.Advance(interval - Tick);
        Volatile.Read(ref _lockCalls).Should().Be(0);

        _clock.Advance(Tick);
        await _passes.WaitAsync(HangGuard, TestContext.Current.CancellationToken);
        await _clock.WhenTimerAsync(() => _clock.HasTimerDueIn(interval));

        _clock.Advance(interval);
        await _passes.WaitAsync(HangGuard, TestContext.Current.CancellationToken);
        Volatile.Read(ref _lockCalls).Should().Be(2);

        await maintainer.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task A_first_pass_that_finds_stream_work_refused_is_followed_by_another_one_interval_later()
    {
        var maintainer = Create(LongInterval, new SequenceRandom(0.0), streamsRefused: true);
        await maintainer.StartAsync(CancellationToken.None);
        await _clock.WhenTimerAsync(() => _clock.HasTimerDueIn(TimeSpan.FromMinutes(1)));

        _clock.Advance(TimeSpan.FromMinutes(1));
        await RunsOnAsync(maintainer);

        // The loop used to end here, since the pass kept the semaphore, so no tick reached a second pass.
        _clock.Advance(LongInterval);
        await RunsOnAsync(maintainer);
        _clock.Advance(LongInterval);
        await RunsOnAsync(maintainer);

        await maintainer.StopAsync(CancellationToken.None);
        maintainer.Task.IsCompletedSuccessfully.Should().BeTrue();
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-5)]
    public void A_check_interval_of_zero_or_less_is_refused_at_initialize(int seconds)
    {
        var maintainer = Create(TimeSpan.FromSeconds(seconds), 0.0);

        var initialize = maintainer.Initialize;

        initialize.Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public void An_infinite_check_interval_is_refused_at_initialize()
    {
        var maintainer = Create(Timeout.InfiniteTimeSpan, 0.0);

        var initialize = maintainer.Initialize;

        initialize.Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public async Task A_check_interval_of_zero_fails_start_async()
    {
        var maintainer = Create(TimeSpan.Zero, 0.0);

        var start = () => maintainer.StartAsync(CancellationToken.None);

        await start.Should().ThrowAsync<ArgumentOutOfRangeException>();
    }

    [Fact]
    public async Task The_second_pass_comes_one_check_interval_after_the_first()
    {
        var maintainer = Create(LongInterval, 0.0);
        await maintainer.StartAsync(CancellationToken.None);
        await _clock.WhenTimerAsync(() => _clock.HasTimerDueIn(TimeSpan.FromMinutes(1)));
        _clock.Advance(TimeSpan.FromMinutes(1));
        await _passes.WaitAsync(HangGuard, TestContext.Current.CancellationToken);
        await _clock.WhenTimerAsync(() => _clock.HasTimerDueIn(LongInterval));

        _clock.Advance(LongInterval - Tick);
        Volatile.Read(ref _lockCalls).Should().Be(1);

        _clock.Advance(Tick);
        await _passes.WaitAsync(HangGuard, TestContext.Current.CancellationToken);
        Volatile.Read(ref _lockCalls).Should().Be(2);

        await maintainer.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task Stop_during_the_initial_delay_runs_no_pass()
    {
        var maintainer = Create(LongInterval, 1.0);
        await maintainer.StartAsync(CancellationToken.None);
        await _clock.WhenTimerAsync(() => _clock.HasTimerDueIn(TimeSpan.FromMinutes(5)));

        await maintainer.StopAsync(CancellationToken.None);
        _clock.Advance(LongInterval);

        await maintainer.Task.WaitAsync(HangGuard, TestContext.Current.CancellationToken);
        maintainer.Task.IsCompletedSuccessfully.Should().BeTrue();
        Volatile.Read(ref _lockCalls).Should().Be(0);
    }

    // Gives a loop that wrongly ended time to do so; it ends within microseconds.
    private static async Task RunsOnAsync(RedisStreamHealthMaintainer maintainer)
    {
        var wait = () => maintainer.Task.WaitAsync(TimeSpan.FromMilliseconds(300), TestContext.Current.CancellationToken);
        await wait.Should().ThrowAsync<TimeoutException>("the maintainer's loop is still running");
    }

    private RedisStreamHealthMaintainer Create(TimeSpan interval, double fraction) => Create(interval, new SequenceRandom(fraction));

    private RedisStreamHealthMaintainer Create(TimeSpan interval, SequenceRandom random, bool streamsRefused = false)
    {
        var connector = Connector();
        if (streamsRefused)
        {
            BroadcastCapability.For(connector).Refused(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR unknown command 'XGROUP'"));
        }

        return new RedisStreamHealthMaintainer(
            connector,
            Substitute.For<ICachingTelemetryProvider>(),
            Options.Create(new RedisStreamsTopicOptions { MaintainerEnabled = true, MaintainerCheckInterval = interval }),
            Options.Create(new RedisCacheOptions { Enabled = true }),
            Options.Create(new CacheOptions { Enabled = true, KeyNamespace = "tst" }),
            NullLogger<RedisStreamHealthMaintainer>.Instance,
            _clock)
        {
            FirstPassRandom = random,
        };
    }

    private IRedisConnector Connector()
    {
        var database = Substitute.For<IDatabase>();
        database.LockTakeAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan>(), Arg.Any<CommandFlags>()).Returns(_ =>
        {
            Interlocked.Increment(ref _lockCalls);
            _passes.Release();
            return Task.FromResult(false);
        });

        var primary = Substitute.For<IServer>();
        primary.EndPoint.Returns(new DnsEndPoint("primary", 6379));

        var connector = Substitute.For<IRedisConnector>();
        connector.Database.Returns(database);
        connector.GetPrimaries().Returns(_ => [primary]);
        return connector;
    }
}
