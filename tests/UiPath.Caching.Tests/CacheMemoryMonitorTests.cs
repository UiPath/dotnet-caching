using Microsoft.Extensions.Caching.Memory;
using NSubstitute.ExceptionExtensions;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Tests;
public class CacheMemoryMonitorTests : IAsyncLifetime
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();
    private readonly ManualTimeProvider _clock = new();

    private ICachingTelemetryProvider _telemetryProvider = default!;
    private string _statsMetricName = default!;
    private TimeSpan _statisticsFlushInterval = default!;
    private MemoryCache _memoryCache = default!;

    private string _providerName = default!;

    private CacheMemoryMonitor Sut { get => field ??= new CacheMemoryMonitor(_statsMetricName, _providerName, _statisticsFlushInterval, _memoryCache, _telemetryProvider, _clock); set; }

    [Fact]
    public async Task Works_as_expected()
    {
        _memoryCache.Set(_fixture.Create<string>(), _fixture.Create<object>());
        var flushed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _telemetryProvider.When(p => p.TrackMetric(_statsMetricName, Arg.Any<double>(), Arg.Any<TelemetryTags<string>>())).Do(_ => flushed.TrySetResult());
        var monitor = Sut.MonitorTask;
        await _clock.WhenTimersCreatedAsync(0);

        _clock.Advance(_statisticsFlushInterval.Multiply(5));
        await flushed.Task.WaitAsync(Bound, TestContext.Current.CancellationToken);
        monitor.IsCompleted.Should().BeFalse();
        Sut.Dispose();
        await monitor.WaitAsync(Bound, TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Tracks_the_statistics_as_values_with_the_name_and_provider_tags()
    {
        _memoryCache.Set(_fixture.Create<string>(), _fixture.Create<object>());
        var flushed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _telemetryProvider.When(p => p.TrackMetric($"{_statsMetricName}.TotalMisses", Arg.Any<double>(), Arg.Any<TelemetryTags<string>>())).Do(_ => flushed.TrySetResult());
        var monitor = Sut.MonitorTask;
        await _clock.WhenTimersCreatedAsync(0);

        _clock.Advance(_statisticsFlushInterval);
        await flushed.Task.WaitAsync(Bound, TestContext.Current.CancellationToken);

        TelemetryTags<string> nameOnly = [new("name", _statsMetricName), new("provider", _providerName)];
        _telemetryProvider.Received().TrackMetric(_statsMetricName, 1, nameOnly);
        _telemetryProvider.DidNotReceive().TrackMetric($"{_statsMetricName}.CurrentEstimatedSize", Arg.Any<double>(), Arg.Any<TelemetryTags<string>>());
        _telemetryProvider.Received().TrackMetric($"{_statsMetricName}.TotalHits", 0, nameOnly);
        _telemetryProvider.Received().TrackMetric($"{_statsMetricName}.TotalMisses", 0, nameOnly);
        _telemetryProvider.DidNotReceive().TrackMetric(Arg.Any<string>(), Arg.Any<double>(), Arg.Is<TelemetryTags<string>>(t => t.Count != 2));
        Sut.Dispose();
        await monitor.WaitAsync(Bound, TestContext.Current.CancellationToken);
    }

    [Fact]
    public void Dispose_is_idempotent()
    {
        var sut = Sut;
        sut.Dispose();

        Action act = () => sut.Dispose();

        act.Should().NotThrow("a second Dispose must short-circuit on the _disposed flag rather than re-disposing the inner CTS/timer");
    }

    [Fact]
    public async Task With_instruments_no_timer_runs_and_the_four_statistics_are_observed()
    {
        var observable = Substitute.For<ICachingTelemetryProvider, IObservableTelemetryProvider>();
        var instruments = (IObservableTelemetryProvider)observable;
        TelemetryTags<string> tags = [new("name", _statsMetricName), new("provider", _providerName)];

        using var sut = new CacheMemoryMonitor(_statsMetricName, _providerName, _statisticsFlushInterval, _memoryCache, observable, _clock);
        _clock.Advance(_statisticsFlushInterval.Multiply(5));

        await sut.MonitorTask.WaitAsync(Bound, TestContext.Current.CancellationToken);
        instruments.Received(1).RegisterObservableGauge(_statsMetricName, Arg.Any<Func<double?>>(), tags);
        instruments.Received(1).RegisterObservableGauge($"{_statsMetricName}.CurrentEstimatedSize", Arg.Any<Func<double?>>(), tags);
        instruments.Received(1).RegisterObservableCounter($"{_statsMetricName}.TotalHits", Arg.Any<Func<long?>>(), tags);
        instruments.Received(1).RegisterObservableCounter($"{_statsMetricName}.TotalMisses", Arg.Any<Func<long?>>(), tags);
        observable.DidNotReceiveWithAnyArgs().TrackMetric(default!, default, default);
    }

    [Fact]
    public void Size_is_observed_only_when_the_statistics_carry_it()
    {
        var withoutLimit = Observe(new MemoryCacheStatistics { CurrentEntryCount = 3, TotalHits = 4, TotalMisses = 5 });
        withoutLimit.Size().Should().BeNull();
        withoutLimit.Count().Should().Be(3);
        withoutLimit.Hits().Should().Be(4);
        withoutLimit.Misses().Should().Be(5);

        using var limited = new MemoryCache(Options.Create(new MemoryCacheOptions { TrackStatistics = true, SizeLimit = 100, Clock = new MemoryCacheFactory.SystemClockAdapter(_clock) }));
        var withLimit = Observe(limited.GetCurrentStatistics);
        withLimit.Size().Should().Be(0);
    }

    [Fact]
    public void A_disposed_monitor_reads_null()
    {
        var (sut, observed) = ObserveWithMonitor(() => new MemoryCacheStatistics { CurrentEntryCount = 1, CurrentEstimatedSize = 2, TotalHits = 3, TotalMisses = 4 });
        sut.Dispose();

        observed.Count().Should().BeNull();
        observed.Size().Should().BeNull();
        observed.Hits().Should().BeNull();
        observed.Misses().Should().BeNull();
    }

    [Fact]
    public void The_four_callbacks_of_one_pass_share_one_statistics_read_for_a_second()
    {
        var reads = 0;
        var observed = Observe(() =>
        {
            reads++;
            return new MemoryCacheStatistics { TotalHits = reads };
        });

        observed.Count();
        observed.Size();
        observed.Hits();
        observed.Misses();
        reads.Should().Be(1);

        _clock.Advance(TimeSpan.FromSeconds(1));
        observed.Hits().Should().Be(2);
    }

    [Fact]
    public async Task Hits_and_misses_are_sent_as_deltas()
    {
        var stats = new MemoryCacheStatistics { TotalHits = 3, TotalMisses = 1 };
        using var sut = StartPush(() => stats);
        await _clock.WhenTimersCreatedAsync(0);

        await FlushAsync(sut);
        stats = new MemoryCacheStatistics { TotalHits = 5, TotalMisses = 1 };
        await FlushAsync(sut);

        Received.InOrder(() =>
        {
            _telemetryProvider.TrackMetric($"{_statsMetricName}.TotalHits", 3, Arg.Any<TelemetryTags<string>>());
            _telemetryProvider.TrackMetric($"{_statsMetricName}.TotalHits", 2, Arg.Any<TelemetryTags<string>>());
        });
        _telemetryProvider.Received().TrackMetric($"{_statsMetricName}.TotalMisses", 1, Arg.Any<TelemetryTags<string>>());
        _telemetryProvider.Received().TrackMetric($"{_statsMetricName}.TotalMisses", 0, Arg.Any<TelemetryTags<string>>());
    }

    [Fact]
    public async Task A_temporary_drop_in_the_totals_is_not_counted()
    {
        var stats = new MemoryCacheStatistics { TotalHits = 100 };
        using var sut = StartPush(() => stats);
        await _clock.WhenTimersCreatedAsync(0);

        await FlushAsync(sut);
        stats = new MemoryCacheStatistics { TotalHits = 60 };
        await FlushAsync(sut);
        stats = new MemoryCacheStatistics { TotalHits = 100 };
        await FlushAsync(sut);
        stats = new MemoryCacheStatistics { TotalHits = 103 };
        await FlushAsync(sut);

        var hitsName = $"{_statsMetricName}.TotalHits";
        var sent = _telemetryProvider.ReceivedCalls()
            .Where(c => c.GetMethodInfo().Name == nameof(ICachingTelemetryProvider.TrackMetric) && (string)c.GetArguments()[0]! == hitsName)
            .Select(c => (double)c.GetArguments()[1]!);
        sent.Should().Equal(100, 0, 0, 3);
    }

    [Fact]
    public void The_observed_counters_never_go_down()
    {
        var totals = new Queue<long>([100, 60, 100]);
        var observed = Observe(() => new MemoryCacheStatistics { TotalHits = totals.Peek(), TotalMisses = totals.Peek() });
        var hits = new List<long?>();
        var misses = new List<long?>();

        for (var i = 0; i < 3; i++)
        {
            hits.Add(observed.Hits());
            misses.Add(observed.Misses());
            totals.Dequeue();
            _clock.Advance(TimeSpan.FromSeconds(1));
        }

        hits.Should().Equal(100, 100, 100);
        misses.Should().Equal(100, 100, 100);
    }

    [Fact]
    public async Task A_throwing_provider_does_not_stop_the_flush_or_lose_a_delta()
    {
        var hitsName = $"{_statsMetricName}.TotalHits";
        var missesName = $"{_statsMetricName}.TotalMisses";
        var stats = new MemoryCacheStatistics { TotalHits = 3, TotalMisses = 2 };
        var thrown = false;
        _telemetryProvider.When(p => p.TrackMetric(hitsName, Arg.Any<double>(), Arg.Any<TelemetryTags<string>>())).Do(_ =>
        {
            if (!thrown)
            {
                thrown = true;
                throw new InvalidOperationException("boom");
            }
        });
        using var sut = StartPush(() => stats);
        await _clock.WhenTimersCreatedAsync(0);

        await FlushAsync(sut);
        stats = new MemoryCacheStatistics { TotalHits = 5, TotalMisses = 7 };
        await FlushAsync(sut);

        _telemetryProvider.Received(1).TrackMetric(hitsName, 3, Arg.Any<TelemetryTags<string>>());
        _telemetryProvider.Received(1).TrackMetric(hitsName, 5, Arg.Any<TelemetryTags<string>>());
        Received.InOrder(() =>
        {
            _telemetryProvider.TrackMetric(missesName, 2, Arg.Any<TelemetryTags<string>>());
            _telemetryProvider.TrackMetric(missesName, 5, Arg.Any<TelemetryTags<string>>());
        });
    }

    [Fact]
    public void Two_caches_in_one_stack_report_separate_series()
    {
        var observable = Substitute.For<ICachingTelemetryProvider, IObservableTelemetryProvider>();
        var instruments = (IObservableTelemetryProvider)observable;

        using var first = new CacheMemoryMonitor(_statsMetricName, "first", _statisticsFlushInterval, _memoryCache, observable, _clock);
        using var second = new CacheMemoryMonitor(_statsMetricName, "second", _statisticsFlushInterval, _memoryCache, observable, _clock);

        var tagSets = instruments.ReceivedCalls()
            .Where(c => c.GetMethodInfo().Name == nameof(IObservableTelemetryProvider.RegisterObservableCounter))
            .Select(c => (TelemetryTags<string>)c.GetArguments()[2]!)
            .Select(t => string.Join(",", t.Select(x => $"{x.Key}={x.Value}")))
            .Distinct()
            .ToList();
        tagSets.Should().BeEquivalentTo([$"name={_statsMetricName},provider=first", $"name={_statsMetricName},provider=second"]);
    }

    [Fact]
    public void Each_registration_handle_is_disposed_once_when_the_monitor_is_disposed()
    {
        var (observable, handles) = ObservableWithHandles();
        var sut = new CacheMemoryMonitor(_statsMetricName, _providerName, _statisticsFlushInterval, _memoryCache, observable, _clock);

        sut.Dispose();
        sut.Dispose();

        handles.Should().HaveCount(4);
        foreach (var handle in handles)
        {
            handle.Received(1).Dispose();
        }
    }

    [Fact]
    public void A_failing_registration_disposes_the_handles_already_registered_and_rethrows()
    {
        var (observable, handles) = ObservableWithHandles();
        var instruments = (IObservableTelemetryProvider)observable;
        instruments.RegisterObservableCounter($"{_statsMetricName}.TotalHits", Arg.Any<Func<long?>>(), Arg.Any<TelemetryTags<string>>())
            .Throws(new InvalidOperationException("boom"));
        handles.Clear();

        var act = () => new CacheMemoryMonitor(_statsMetricName, _providerName, _statisticsFlushInterval, _memoryCache, observable, _clock);

        act.Should().Throw<InvalidOperationException>();
        handles.Should().HaveCount(2);
        foreach (var handle in handles)
        {
            handle.Received(1).Dispose();
        }
    }

    [Fact]
    public void A_handle_that_throws_on_dispose_does_not_keep_the_others_alive()
    {
        var (observable, handles) = ObservableWithHandles();
        var sut = new CacheMemoryMonitor(_statsMetricName, _providerName, _statisticsFlushInterval, _memoryCache, observable, _clock);
        handles[1].When(h => h.Dispose()).Throw(new InvalidOperationException("boom"));

        var act = sut.Dispose;

        act.Should().NotThrow();
        foreach (var handle in handles)
        {
            handle.Received(1).Dispose();
        }
    }

    [Fact]
    public void An_out_of_memory_error_from_a_handle_dispose_surfaces()
    {
        var (observable, handles) = ObservableWithHandles();
        var sut = new CacheMemoryMonitor(_statsMetricName, _providerName, _statisticsFlushInterval, _memoryCache, observable, _clock);
        handles[0].When(h => h.Dispose()).Throw(new OutOfMemoryException());

        var act = sut.Dispose;

        act.Should().Throw<OutOfMemoryException>();
    }

    public ValueTask DisposeAsync()
    {
        GC.SuppressFinalize(this);
        return ValueTask.CompletedTask;
    }

    public ValueTask InitializeAsync()
    {
        _telemetryProvider = Substitute.For<ICachingTelemetryProvider>();
        _statsMetricName = _fixture.Create<string>();
        _providerName = _fixture.Create<string>();
        _statisticsFlushInterval = TimeSpan.FromMilliseconds(100);
        _memoryCache = new MemoryCache(Options.Create(new MemoryCacheOptions
        {
            TrackStatistics = true,
            TrackLinkedCacheEntries = true,
            Clock = new MemoryCacheFactory.SystemClockAdapter(_clock),
        }));
        return ValueTask.CompletedTask;
    }

    private static (ICachingTelemetryProvider Provider, List<IDisposable> Handles) ObservableWithHandles()
    {
        var observable = Substitute.For<ICachingTelemetryProvider, IObservableTelemetryProvider>();
        var instruments = (IObservableTelemetryProvider)observable;
        var handles = new List<IDisposable>();
        instruments.RegisterObservableGauge(Arg.Any<string>(), Arg.Any<Func<double?>>(), Arg.Any<TelemetryTags<string>>())
            .Returns(_ => NewHandle(handles));
        instruments.RegisterObservableCounter(Arg.Any<string>(), Arg.Any<Func<long?>>(), Arg.Any<TelemetryTags<string>>())
            .Returns(_ => NewHandle(handles));
        return (observable, handles);
    }

    private static IDisposable NewHandle(List<IDisposable> handles)
    {
        var handle = Substitute.For<IDisposable>();
        handles.Add(handle);
        return handle;
    }

    private ObservedStatistics Observe(MemoryCacheStatistics stats) => Observe(() => stats);

    private ObservedStatistics Observe(Func<MemoryCacheStatistics?> read) => ObserveWithMonitor(read).Observed;

    private (CacheMemoryMonitor Monitor, ObservedStatistics Observed) ObserveWithMonitor(Func<MemoryCacheStatistics?> read)
    {
        var observable = Substitute.For<ICachingTelemetryProvider, IObservableTelemetryProvider>();
        var instruments = (IObservableTelemetryProvider)observable;
        var gauges = new Dictionary<string, Func<double?>>();
        var counters = new Dictionary<string, Func<long?>>();
        instruments.RegisterObservableGauge(Arg.Any<string>(), Arg.Any<Func<double?>>(), Arg.Any<TelemetryTags<string>>())
            .Returns(ci =>
            {
                gauges[ci.ArgAt<string>(0)] = ci.ArgAt<Func<double?>>(1);
                return Disposable.Empty;
            });
        instruments.RegisterObservableCounter(Arg.Any<string>(), Arg.Any<Func<long?>>(), Arg.Any<TelemetryTags<string>>())
            .Returns(ci =>
            {
                counters[ci.ArgAt<string>(0)] = ci.ArgAt<Func<long?>>(1);
                return Disposable.Empty;
            });

        var sut = new CacheMemoryMonitor(_statsMetricName, _providerName, _statisticsFlushInterval, read, observable, _clock);
        var observed = new ObservedStatistics(
            gauges[_statsMetricName],
            gauges[$"{_statsMetricName}.CurrentEstimatedSize"],
            counters[$"{_statsMetricName}.TotalHits"],
            counters[$"{_statsMetricName}.TotalMisses"]);
        return (sut, observed);
    }

    private CacheMemoryMonitor StartPush(Func<MemoryCacheStatistics?> read) =>
        new(_statsMetricName, _providerName, _statisticsFlushInterval, read, _telemetryProvider, _clock);

    private async Task FlushAsync(CacheMemoryMonitor sut)
    {
        var before = TrackMetricCalls();
        _clock.Advance(_statisticsFlushInterval);
        using var hangGuard = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        hangGuard.CancelAfter(Bound);
        while (TrackMetricCalls() < before + 3)
        {
            await Task.Yield();
            hangGuard.Token.ThrowIfCancellationRequested();
        }
        GC.KeepAlive(sut);
    }

    private int TrackMetricCalls() => _telemetryProvider.ReceivedCalls().Count(c => c.GetMethodInfo().Name == nameof(ICachingTelemetryProvider.TrackMetric));

    private sealed record ObservedStatistics(Func<double?> Count, Func<double?> Size, Func<long?> Hits, Func<long?> Misses);
}
