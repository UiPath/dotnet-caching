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

    private static readonly TimeSpan Interval = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
    private readonly List<IDisposable> _handles = [];
    private readonly TaskCompletionSource _published = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _blocked = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource<StreamInfo> _release = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly ICachingTelemetryProvider _telemetry = Substitute.For<ICachingTelemetryProvider, IObservableTelemetryProvider>();
    private int _registrations;
    private int _streamInfoCalls;

    [Fact]
    public async Task Stop_waits_for_a_blocked_pass_and_then_drops_the_statistics()
    {
        var maintainer = await StartWithBlockedPassAsync();

        var stop = maintainer.StopAsync(CancellationToken.None);

        stop.IsCompleted.Should().BeFalse();
        maintainer.Task.IsCompleted.Should().BeFalse();
        foreach (var handle in _handles)
        {
            handle.DidNotReceive().Dispose();
        }

        _release.SetResult(StreamInfoNow());
        await stop.WaitAsync(HangGuard, TestContext.Current.CancellationToken);

        maintainer.Task.IsCompleted.Should().BeTrue();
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

        _release.SetResult(StreamInfoNow());
        await maintainer.Task.WaitAsync(HangGuard, TestContext.Current.CancellationToken);
        _registrations.Should().Be(StreamGauges);
    }

    // Pass 1 publishes the stream; pass 2 blocks in StreamInfo and would publish again once it returns.
    private async Task<RedisStreamHealthMaintainer> StartWithBlockedPassAsync()
    {
        var instruments = (IObservableTelemetryProvider)_telemetry;
        instruments.RegisterObservableGauge(Arg.Any<string>(), Arg.Any<Func<double?>>(), Arg.Any<TelemetryTags<string>>())
            .Returns(_ =>
            {
                var handle = Substitute.For<IDisposable>();
                _handles.Add(handle);
                Interlocked.Increment(ref _registrations);
                _published.TrySetResult();
                return handle;
            });

        var maintainer = new RedisStreamHealthMaintainer(
            Connector(),
            _telemetry,
            Options.Create(new RedisStreamsTopicOptions { TrackStatistics = true, MaintainerEnabled = true, MaintainerCheckInterval = Interval }),
            Options.Create(new RedisCacheOptions { Enabled = true }),
            Options.Create(new CacheOptions { Enabled = true, KeyNamespace = "tst" }),
            NullLogger<RedisStreamHealthMaintainer>.Instance,
            _clock);
        await maintainer.StartAsync(CancellationToken.None);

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
                return Task.FromResult(StreamInfoNow());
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
    private StreamInfo StreamInfoNow()
    {
        var constructor = typeof(StreamInfo).GetConstructors(BindingFlags.Instance | BindingFlags.NonPublic).Single();
        var parameters = constructor.GetParameters();
        var args = new object?[parameters.Length];
        for (var i = 0; i < parameters.Length; i++)
        {
            args[i] = parameters[i].ParameterType.IsValueType ? Activator.CreateInstance(parameters[i].ParameterType) : null;
        }

        args[0] = 1;
        args[1] = 2;
        args[2] = 3;
        args[3] = 0;
        args[6] = (RedisValue)$"{_clock.GetUtcNow().ToUnixTimeMilliseconds()}-0";
        return (StreamInfo)constructor.Invoke(args);
    }
}
