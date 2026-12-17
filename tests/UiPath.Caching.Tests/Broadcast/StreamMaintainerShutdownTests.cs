using System.Net;
using System.Reflection;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Tests.Broadcast;

public class StreamMaintainerShutdownTests
{
    private const string StreamName = "stream1";
    private const int StreamGauges = 4;
    private const int FirstLength = 1;
    private const int BlockedLength = 99;

    private static readonly TimeSpan Interval = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
    private readonly List<IDisposable> _handles = [];
    private readonly TaskCompletionSource _published = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _blocked = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource<StreamInfo> _release = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly ICachingTelemetryProvider _telemetry = Substitute.For<ICachingTelemetryProvider, IObservableTelemetryProvider>();
    private readonly List<Func<double?>> _readers = [];
    private int _registrations;
    private int _streamInfoCalls;

    [Fact]
    public async Task Stop_waits_for_a_blocked_pass_and_then_drops_the_statistics()
    {
        var maintainer = await StartWithBlockedPassAsync();

        var stop = maintainer.StopAsync(CancellationToken.None);

        stop.IsCompleted.Should().BeFalse();
        maintainer.Task.IsCompleted.Should().BeFalse();
        _readers.Select(read => read()).Should().NotContain(BlockedLength);
        foreach (var handle in _handles)
        {
            handle.DidNotReceive().Dispose();
        }

        _release.SetResult(StreamInfoNow(BlockedLength));
        await stop.WaitAsync(HangGuard, TestContext.Current.CancellationToken);

        maintainer.Task.IsCompleted.Should().BeTrue();
        _readers.Select(read => read()).Should().OnlyContain(value => value == null);
        _handles.Should().HaveCount(StreamGauges);
        foreach (var handle in _handles)
        {
            handle.Received(1).Dispose();
        }

        _registrations.Should().Be(StreamGauges);
    }

    [Fact]
    public async Task Stop_with_a_cancelled_host_token_still_disposes_the_registrations()
    {
        var maintainer = await StartWithBlockedPassAsync();
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();

        await maintainer.StopAsync(cancelled.Token);

        _handles.Should().HaveCount(StreamGauges);
        foreach (var handle in _handles)
        {
            handle.Received(1).Dispose();
        }

        _release.SetResult(StreamInfoNow(BlockedLength));
        await maintainer.Task.WaitAsync(HangGuard, TestContext.Current.CancellationToken);
        _registrations.Should().Be(StreamGauges);
    }

    [Fact]
    public async Task A_pass_that_was_blocked_during_stop_pushes_nothing_afterwards()
    {
        var pushed = new List<double>();
        var pushOnly = Substitute.For<ICachingTelemetryProvider>();
        pushOnly.When(provider => provider.TrackMetric(Metrics.StreamLength, Arg.Any<double>(), Arg.Any<TelemetryTags<string>>()))
            .Do(call =>
            {
                lock (pushed)
                {
                    pushed.Add(call.ArgAt<double>(1));
                }

                _published.TrySetResult();
            });
        var maintainer = await StartWithBlockedPassAsync(pushOnly);

        var stop = maintainer.StopAsync(CancellationToken.None);
        _release.SetResult(StreamInfoNow(BlockedLength));
        await stop.WaitAsync(HangGuard, TestContext.Current.CancellationToken);

        lock (pushed)
        {
            pushed.Should().Equal(FirstLength);
        }
    }

    // Pass 1 publishes the stream; pass 2 blocks in StreamInfo and would publish again once it returns.
    private async Task<RedisStreamHealthMaintainer> StartWithBlockedPassAsync(ICachingTelemetryProvider? telemetry = null)
    {
        var instruments = (IObservableTelemetryProvider)_telemetry;
        instruments.RegisterObservableGauge(Arg.Any<string>(), Arg.Any<Func<double?>>(), Arg.Any<TelemetryTags<string>>())
            .Returns(call =>
            {
                _readers.Add(call.ArgAt<Func<double?>>(1));
                var handle = Substitute.For<IDisposable>();
                _handles.Add(handle);
                Interlocked.Increment(ref _registrations);
                _published.TrySetResult();
                return handle;
            });

        var maintainer = new RedisStreamHealthMaintainer(
            Connector(),
            telemetry ?? _telemetry,
            Options.Create(new RedisStreamsTopicOptions { TrackStatistics = true, MaintainerEnabled = true, MaintainerCheckInterval = Interval }),
            Options.Create(new RedisCacheOptions { Enabled = true }),
            Options.Create(new CacheOptions { Enabled = true, KeyNamespace = "tst" }),
            NullLogger<RedisStreamHealthMaintainer>.Instance,
            _clock);
        await maintainer.StartAsync(CancellationToken.None);

        // The first pass waits a delay capped at the interval, which the test's clock has to see armed before it moves.
        await _clock.WhenTimerAsync(() => _clock.HasTimerDueIn(Interval));
        _clock.Advance(Interval);
        await _published.Task.WaitAsync(HangGuard, TestContext.Current.CancellationToken);
        _clock.Advance(Interval);
        await _blocked.Task.WaitAsync(HangGuard, TestContext.Current.CancellationToken);
        return maintainer;
    }

    private IRedisConnector Connector()
    {
        var database = Substitute.For<IDatabase>();
        database.LockTakeAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan>(), Arg.Any<CommandFlags>()).Returns(true);
        database.KeyExistsAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);
        database.StreamInfoAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(_ =>
        {
            if (Interlocked.Increment(ref _streamInfoCalls) == 1)
            {
                return Task.FromResult(StreamInfoNow(FirstLength));
            }

            _blocked.TrySetResult();
            return _release.Task;
        });

        var primary = Substitute.For<IServer>();
        primary.EndPoint.Returns(new DnsEndPoint("primary", 6379));
        primary.ExecuteAsync(Arg.Any<int?>(), Arg.Is<string>(command => command == "SCAN"), Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>())
            .Returns(_ => RedisResult.Create([RedisResult.Create((RedisValue)0), RedisResult.Create([(RedisValue)StreamName])]));

        var connector = Substitute.For<IRedisConnector>();
        connector.Database.Returns(database);
        connector.GetPrimaries().Returns(_ => [primary]);
        return connector;
    }

    // A stream with no groups and a fresh last entry: it is kept and its statistics are published.
    private StreamInfo StreamInfoNow(int length)
    {
        var constructor = typeof(StreamInfo).GetConstructors(BindingFlags.Instance | BindingFlags.NonPublic).Single();
        var parameters = constructor.GetParameters();
        var args = new object?[parameters.Length];
        for (var i = 0; i < parameters.Length; i++)
        {
            args[i] = parameters[i].ParameterType.IsValueType ? Activator.CreateInstance(parameters[i].ParameterType) : null;
        }

        args[0] = length;
        args[1] = 2;
        args[2] = 3;
        args[3] = 0;
        args[6] = (RedisValue)$"{_clock.GetUtcNow().ToUnixTimeMilliseconds()}-0";
        return (StreamInfo)constructor.Invoke(args);
    }
}
