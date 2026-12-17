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
        var maintainer = Create(interval, 1.0);
        await maintainer.StartAsync(CancellationToken.None);
        await _clock.WhenTimerAsync(() => _clock.HasTimerDueIn(interval));

        _clock.Advance(interval - Tick);
        Volatile.Read(ref _lockCalls).Should().Be(0);

        _clock.Advance(Tick);
        await _passes.WaitAsync(HangGuard, TestContext.Current.CancellationToken);

        await maintainer.StopAsync(CancellationToken.None);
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

    private RedisStreamHealthMaintainer Create(TimeSpan interval, double fraction) =>
        new(
            Connector(),
            Substitute.For<ICachingTelemetryProvider>(),
            Options.Create(new RedisStreamsTopicOptions { MaintainerEnabled = true, MaintainerCheckInterval = interval }),
            Options.Create(new RedisCacheOptions { Enabled = true }),
            Options.Create(new CacheOptions { Enabled = true, KeyNamespace = "tst" }),
            NullLogger<RedisStreamHealthMaintainer>.Instance,
            _clock)
        {
            FirstPassRandom = new SequenceRandom(fraction),
        };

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
