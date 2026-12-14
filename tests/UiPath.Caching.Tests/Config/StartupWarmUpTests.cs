using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using UiPath.Caching.Config;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Tests.Config;

public class StartupWarmUpTests
{
    private const string Finished = "The start-up warm-up ran ";

    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

    private readonly ManualTimeProvider _time = new();

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task The_warm_up_runs_the_memory_paths_on_caches_of_its_own_and_disposes_them()
    {
        using var host = new Host(_time);

        await host.Sut.StartAsync(Ct).WaitAsync(Bound, Ct);
        await host.Sut.Run.WaitAsync(Bound, Ct);

        host.Logs.Lines.Should().ContainSingle(l => l.StartsWith(Finished, StringComparison.Ordinal)).Which.Should().StartWith(Finished + "2 paths");
        host.Memory.Created.Should().HaveCount(2);
        host.Memory.Created.Should().AllSatisfy(c => c.Invoking(m => m.TryGetValue("any", out _)).Should().Throw<ObjectDisposedException>());
    }

    [Fact]
    public async Task The_memory_path_also_fills_an_interpolated_key_with_a_state()
    {
        using var host = new Host(_time);

        await host.Sut.StartAsync(Ct).WaitAsync(Bound, Ct);
        await host.Sut.Run.WaitAsync(Bound, Ct);

        host.Memory.Created[0].KeysAtDispose.Should().ContainSingle(k => k.Contains(StartupWarmUp.SpanSuffix + ":1", StringComparison.Ordinal));
    }

    [Fact]
    public async Task StartAsync_runs_the_warm_up_once_when_started_twice()
    {
        using var host = new Host(_time);

        await host.Sut.StartAsync(Ct).WaitAsync(Bound, Ct);
        await host.Sut.Run.WaitAsync(Bound, Ct);
        await host.Sut.StartAsync(Ct).WaitAsync(Bound, Ct);
        await host.Sut.Run.WaitAsync(Bound, Ct);

        host.Memory.Created.Should().HaveCount(2);
        host.Logs.Lines.Count(l => l.StartsWith(Finished, StringComparison.Ordinal)).Should().Be(1);
    }

    [Fact]
    public async Task The_warm_up_leaves_the_entries_of_the_app_caches_alone()
    {
        using var host = new Host(_time);
        var factory = host.Provider.GetRequiredService<ICacheFactory>();
        var cache = factory.CreateCache(KnownCacheProviderNames.InMemory);
        var hash = factory.CreateHashCache(KnownCacheProviderNames.InMemory);
        (await cache.SetAsync<string>("user", "kept", TimeSpan.FromMinutes(5), policy: null, Ct)).Should().BeTrue();
        (await hash.SetAsync<string>("user", new Dictionary<string, string?> { ["f"] = "kept" }, new HashCacheEntryOptions(_time.GetUtcNow().AddMinutes(5)), policy: null, Ct)).Should().BeTrue();
        var appCaches = host.AppMemory.Created.ToList();
        var before = appCaches.Sum(c => c.Count);

        await host.Sut.StartAsync(Ct).WaitAsync(Bound, Ct);
        await host.Sut.Run.WaitAsync(Bound, Ct);

        host.AppMemory.Created.Should().Equal(appCaches);
        appCaches.Sum(c => c.Count).Should().Be(before);
        (await cache.GetAsync<string>("user", policy: null, Ct)).Should().Be("kept");
        (await hash.GetAsync<string>("user", policy: null, Ct)).Should().ContainKey("f").WhoseValue.Should().Be("kept");
        host.Memory.Created.Should().HaveCount(2);
    }

    [Fact]
    public async Task The_warm_up_never_builds_on_the_app_memory_factory_so_a_shared_store_stays_alive_and_unchanged()
    {
        using var shared = new SharedMemoryCacheFactory(_time);
        using var host = new Host(_time, appMemory: shared, recordWarmUp: false);
        var cache = host.Provider.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.InMemory);
        (await cache.SetAsync<string>("user", "kept", TimeSpan.FromMinutes(5), policy: null, Ct)).Should().BeTrue();
        var before = shared.Store.Count;

        await host.Sut.StartAsync(Ct).WaitAsync(Bound, Ct);
        await host.Sut.Run.WaitAsync(Bound, Ct);

        host.Logs.Lines.Should().ContainSingle(l => l.StartsWith(Finished, StringComparison.Ordinal)).Which.Should().StartWith(Finished + "2 paths");
        shared.Store.Invoking(m => m.TryGetValue("any", out _)).Should().NotThrow();
        shared.Store.Count.Should().Be(before);
        (await cache.GetAsync<string>("user", policy: null, Ct)).Should().Be("kept");
    }

    [Fact]
    public async Task Invalid_options_skip_the_warm_up_and_never_fail_the_start()
    {
        using var host = new Host(_time, register: s => s.AddOptions<CacheOptions>().Validate(_ => false, "bad options"));
        host.Provider.Invoking(p => p.GetRequiredService<IOptions<CacheOptions>>().Value).Should().Throw<OptionsValidationException>();

        await host.Sut.StartAsync(Ct).WaitAsync(Bound, Ct);
        await host.Sut.Run.WaitAsync(Bound, Ct);

        host.Memory.Created.Should().BeEmpty();
        host.Logs.Lines.Should().ContainSingle(l => l.StartsWith("The start-up warm-up of the options path failed", StringComparison.Ordinal));
    }

    [Fact]
    public async Task StartAsync_after_Dispose_does_nothing()
    {
        using var host = new Host(_time);
        host.Sut.Dispose();

        await host.Sut.StartAsync(Ct).WaitAsync(Bound, Ct);
        await host.Sut.Run.WaitAsync(Bound, Ct);

        host.Memory.Created.Should().BeEmpty();
    }

    [Fact]
    public void The_warm_up_runs_in_the_background_by_default() => new CacheOptions().StartupWarmUp.Should().Be(StartupWarmUpMode.Background);

    [Theory]
    [InlineData(StartupWarmUpMode.Off, true)]
    [InlineData(StartupWarmUpMode.Background, false)]
    [InlineData(StartupWarmUpMode.BeforeReady, false)]
    public async Task StartAsync_does_nothing_when_the_warm_up_or_caching_is_off(StartupWarmUpMode mode, bool enabled)
    {
        using var host = new Host(_time, o =>
        {
            o.StartupWarmUp = mode;
            o.Enabled = enabled;
        });

        await host.Sut.StartAsync(Ct).WaitAsync(Bound, Ct);
        await host.Sut.Run.WaitAsync(Bound, Ct);

        host.Memory.Created.Should().BeEmpty();
        host.Logs.Lines.Should().NotContain(l => l.Contains("warm-up", StringComparison.Ordinal));
    }

    [Fact]
    public async Task StartAsync_returns_at_once_and_the_warm_up_runs_in_the_background()
    {
        using var host = new Host(_time);
        using var held = host.Memory.HoldFirst();

        var start = host.Sut.StartAsync(Ct);

        start.IsCompletedSuccessfully.Should().BeTrue();
        await held.Reached.WaitAsync(Bound, Ct);
        host.Sut.Run.IsCompleted.Should().BeFalse();
        held.Release();
        await host.Sut.Run.WaitAsync(Bound, Ct);
        host.Memory.Created.Should().HaveCount(2);
        host.Logs.Lines.Should().ContainSingle(l => l.StartsWith(Finished, StringComparison.Ordinal)).Which.Should().StartWith(Finished + "2 paths");
    }

    [Fact]
    public async Task BeforeReady_StartAsync_returns_only_once_the_run_is_done()
    {
        using var host = new Host(_time, BeforeReady);
        using var held = host.Memory.HoldFirst();

        var start = host.Sut.StartAsync(Ct);

        await held.Reached.WaitAsync(Bound, Ct);
        start.IsCompleted.Should().BeFalse();
        held.Release();
        await start.WaitAsync(Bound, Ct);
        host.Sut.Run.IsCompletedSuccessfully.Should().BeTrue();
        host.Memory.Created.Should().HaveCount(2);
        host.Logs.Lines.Should().ContainSingle(l => l.StartsWith(Finished, StringComparison.Ordinal)).Which.Should().StartWith(Finished + "2 paths");
    }

    [Theory]
    [InlineData(StartupWarmUpMode.Background)]
    [InlineData(StartupWarmUpMode.BeforeReady)]
    public async Task A_log_that_throws_at_the_end_of_the_run_neither_fails_the_start_nor_faults_the_run(StartupWarmUpMode mode)
    {
        using var host = new Host(_time, o => o.StartupWarmUp = mode);
        host.Logs.ThrowOn = l => l.StartsWith(Finished, StringComparison.Ordinal);

        await host.Sut.StartAsync(Ct).WaitAsync(Bound, Ct);
        await host.Sut.Run.WaitAsync(Bound, Ct);

        host.Sut.Run.IsCompletedSuccessfully.Should().BeTrue();
        host.Memory.Created.Should().HaveCount(2);
    }

    [Fact]
    public async Task BeforeReady_a_path_that_ignores_the_budget_holds_the_start_only_until_the_budget()
    {
        using var host = new Host(_time, BeforeReady);
        using var held = host.Memory.HoldFirst();

        var start = host.Sut.StartAsync(Ct);
        await held.Reached.WaitAsync(Bound, Ct);
        start.IsCompleted.Should().BeFalse();
        _time.Advance(StartupWarmUp.Budget);

        await start.WaitAsync(Bound, Ct);
        start.IsCompletedSuccessfully.Should().BeTrue();
        host.Sut.Run.IsCompleted.Should().BeFalse("the held path still runs; only the start stopped waiting for it");
        held.Release();
        await host.Sut.Run.WaitAsync(Bound, Ct);
    }

    [Fact]
    public async Task The_warm_up_caches_send_nothing_to_the_app_telemetry_or_logs()
    {
        var telemetry = Substitute.For<ICachingTelemetryProvider>();
        using var host = new Host(_time, register: s => s.AddSingleton(telemetry));

        await host.Sut.StartAsync(Ct).WaitAsync(Bound, Ct);
        await host.Sut.Run.WaitAsync(Bound, Ct);

        host.Memory.Created.Should().HaveCount(2);
        telemetry.ReceivedCalls().Should().BeEmpty();
        host.Logs.Lines.Should().OnlyContain(l => l.StartsWith("The start-up warm-up", StringComparison.Ordinal));
    }

    [Fact]
    public async Task A_mode_the_enum_does_not_define_turns_the_warm_up_off_with_a_warning()
    {
        using var host = new Host(_time, o => o.StartupWarmUp = (StartupWarmUpMode)7);

        await host.Sut.StartAsync(Ct).WaitAsync(Bound, Ct);
        await host.Sut.Run.WaitAsync(Bound, Ct);

        host.Memory.Created.Should().BeEmpty();
        host.Logs.Lines.Should().ContainSingle().Which.Should().Be("Caching:StartupWarmUp is 7, which StartupWarmUpMode does not define; the start-up warm-up is off");
    }

    [Theory]
    [InlineData(StartupWarmUpMode.Background)]
    [InlineData(StartupWarmUpMode.BeforeReady)]
    public async Task The_run_skips_the_paths_left_once_its_budget_is_spent(StartupWarmUpMode mode)
    {
        using var host = new Host(_time, o => o.StartupWarmUp = mode);
        using var held = host.Memory.HoldFirst();

        var start = host.Sut.StartAsync(Ct);
        await held.Reached.WaitAsync(Bound, Ct);
        _time.Advance(StartupWarmUp.Budget);
        held.Release();

        await start.WaitAsync(Bound, Ct);
        await host.Sut.Run.WaitAsync(Bound, Ct);
        host.Memory.Created.Should().HaveCount(1);
        host.Logs.Lines.Should().Contain(l => l.StartsWith("The start-up warm-up did not finish within", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(StartupWarmUpMode.Background, false)]
    [InlineData(StartupWarmUpMode.Background, true)]
    [InlineData(StartupWarmUpMode.BeforeReady, false)]
    [InlineData(StartupWarmUpMode.BeforeReady, true)]
    public async Task StopAsync_or_Dispose_ends_the_run_at_the_next_path(StartupWarmUpMode mode, bool dispose)
    {
        using var host = new Host(_time, o => o.StartupWarmUp = mode);
        using var held = host.Memory.HoldFirst();

        var start = host.Sut.StartAsync(Ct);
        await held.Reached.WaitAsync(Bound, Ct);
        var stop = Task.CompletedTask;
        if (dispose)
        {
            host.Sut.Dispose();
        }
        else
        {
            stop = host.Sut.StopAsync(Ct);
            stop.IsCompleted.Should().BeFalse("StopAsync waits for the run, so it never outlives the host");
        }

        held.Release();

        await stop.WaitAsync(Bound, Ct);
        await start.WaitAsync(Bound, Ct);
        await host.Sut.Run.WaitAsync(Bound, Ct);
        host.Memory.Created.Should().HaveCount(1);
        host.Logs.Lines.Should().NotContain(l => l.StartsWith("The start-up warm-up did not finish within", StringComparison.Ordinal));
    }

    [Fact]
    public async Task StopAsync_stops_waiting_for_the_run_when_the_host_gives_up()
    {
        using var host = new Host(_time);
        using var held = host.Memory.HoldFirst();
        using var giveUp = new CancellationTokenSource();

        await host.Sut.StartAsync(Ct).WaitAsync(Bound, Ct);
        await held.Reached.WaitAsync(Bound, Ct);
        var stop = host.Sut.StopAsync(giveUp.Token);
        await giveUp.CancelAsync();

        await stop.WaitAsync(Bound, Ct);
        stop.IsCompletedSuccessfully.Should().BeTrue();
        held.Release();
        await host.Sut.Run.WaitAsync(Bound, Ct);
    }

    [Fact]
    public async Task BeforeReady_a_host_stop_during_the_start_ends_the_run_at_the_next_path()
    {
        using var host = new Host(_time, BeforeReady);
        using var held = host.Memory.HoldFirst();
        using var stopping = new CancellationTokenSource();

        var start = host.Sut.StartAsync(stopping.Token);
        await held.Reached.WaitAsync(Bound, Ct);
        await stopping.CancelAsync();
        held.Release();

        await start.WaitAsync(Bound, Ct);
        start.IsCompletedSuccessfully.Should().BeTrue();
        await host.Sut.Run.WaitAsync(Bound, Ct);
        host.Memory.Created.Should().HaveCount(1);
    }

    [Fact]
    public async Task Background_a_start_token_cancelled_after_the_start_leaves_the_run_going()
    {
        using var host = new Host(_time);
        using var held = host.Memory.HoldFirst();
        using var starting = new CancellationTokenSource();

        await host.Sut.StartAsync(starting.Token).WaitAsync(Bound, Ct);
        await held.Reached.WaitAsync(Bound, Ct);
        await starting.CancelAsync();
        held.Release();

        await host.Sut.Run.WaitAsync(Bound, Ct);
        host.Memory.Created.Should().HaveCount(2);
    }

    [Theory]
    [InlineData(StartupWarmUpMode.Background)]
    [InlineData(StartupWarmUpMode.BeforeReady)]
    public async Task A_failing_path_never_fails_the_start_and_the_next_paths_still_run(StartupWarmUpMode mode)
    {
        using var host = new Host(_time, o => o.StartupWarmUp = mode);
        host.Memory.FailFirst = true;

        await host.Sut.StartAsync(Ct).WaitAsync(Bound, Ct);
        await host.Sut.Run.WaitAsync(Bound, Ct);

        host.Logs.Lines.Should().Contain(l => l.StartsWith("The start-up warm-up of the memory path failed", StringComparison.Ordinal));
        host.Logs.Lines.Should().ContainSingle(l => l.StartsWith(Finished, StringComparison.Ordinal)).Which.Should().StartWith(Finished + "1 paths");
        host.Memory.Created.Should().HaveCount(1);
    }

    [Theory]
    [InlineData(StartupWarmUpMode.Off)]
    [InlineData(StartupWarmUpMode.Background)]
    [InlineData(StartupWarmUpMode.BeforeReady)]
    public async Task The_warm_up_skips_the_Redis_paths_when_the_connection_does_not_come_up(StartupWarmUpMode mode)
    {
        var connector = Substitute.For<IRedisConnector>();
        connector.IsConnected.Returns(false);
        var logs = new CapturingLoggerProvider();
        await using var provider = WithRedis(connector, logs, mode);
        var sut = provider.GetServices<IHostedService>().OfType<StartupWarmUp>().Single();

        await sut.StartAsync(Ct).WaitAsync(Bound, Ct);
        (mode != StartupWarmUpMode.BeforeReady || sut.Run.IsCompleted).Should().BeTrue("BeforeReady returns from the start only once the run is done");
        await sut.Run.WaitAsync(Bound, Ct);

        _ = connector.DidNotReceive().Database;
        if (mode == StartupWarmUpMode.Off)
        {
            await connector.DidNotReceive().ConnectAsync(Arg.Any<CancellationToken>());
            logs.Lines.Should().NotContain(l => l.Contains("warm-up", StringComparison.Ordinal));
            return;
        }

        await connector.Received(1).ConnectAsync(Arg.Any<CancellationToken>());
        logs.Lines.Should().Contain("The start-up warm-up skipped the Redis paths: the Redis connection is not up");
        logs.Lines.Should().ContainSingle(l => l.StartsWith(Finished, StringComparison.Ordinal)).Which.Should().StartWith(Finished + "2 paths");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task BeforeReady_a_Redis_connection_that_hangs_holds_the_start_only_until_the_budget_or_a_host_stop(bool stop)
    {
        var connecting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var connector = Substitute.For<IRedisConnector>();
#pragma warning disable CA2012 // NSubstitute setups call the ValueTask-returning members without consuming the result.
        connector.ConnectAsync(Arg.Any<CancellationToken>()).Returns(call =>
        {
            connecting.TrySetResult();
            var hung = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _ = call.Arg<CancellationToken>().Register(() => hung.TrySetCanceled());
            return new ValueTask(hung.Task);
        });
#pragma warning restore CA2012
        var logs = new CapturingLoggerProvider();
        await using var provider = WithRedis(connector, logs, StartupWarmUpMode.BeforeReady);
        var sut = provider.GetServices<IHostedService>().OfType<StartupWarmUp>().Single();
        using var stopping = new CancellationTokenSource();

        var start = sut.StartAsync(stopping.Token);
        await connecting.Task.WaitAsync(Bound, Ct);
        start.IsCompleted.Should().BeFalse();
        if (stop)
        {
            await stopping.CancelAsync();
        }
        else
        {
            _time.Advance(StartupWarmUp.Budget);
        }

        await start.WaitAsync(Bound, Ct);
        start.IsCompletedSuccessfully.Should().BeTrue();
        await sut.Run.WaitAsync(Bound, Ct);
        _ = connector.DidNotReceive().Database;
        logs.Lines.Should().Contain(l => l.StartsWith("The start-up warm-up of the Redis tier path failed", StringComparison.Ordinal));
        logs.Lines.Should().ContainSingle(l => l.StartsWith(Finished, StringComparison.Ordinal)).Which.Should().StartWith(Finished + "2 paths");
        logs.Lines.Count(l => l.StartsWith("The start-up warm-up did not finish within", StringComparison.Ordinal)).Should().Be(stop ? 0 : 1);
    }

    [Fact]
    public void AddCaching_registers_the_warm_up_as_the_last_caching_hosted_service()
    {
        var services = new ServiceCollection();

        services.AddCaching(b => b.AddMemory(_ => { }), o => o.KeyNamespace = "warm");

        services.Last(d => d.ServiceType == typeof(IHostedService)).ImplementationType.Should().Be<StartupWarmUp>();
    }

    private static void BeforeReady(CacheOptions options) => options.StartupWarmUp = StartupWarmUpMode.BeforeReady;

    private ServiceProvider WithRedis(IRedisConnector connector, CapturingLoggerProvider logs, StartupWarmUpMode mode) =>
        new ServiceCollection()
            .AddSingleton<TimeProvider>(_time)
            .AddSingleton(connector)
            .AddLogging(b => b.AddProvider(logs).SetMinimumLevel(LogLevel.Debug))
            .AddCaching(
                b =>
                {
                    b.AddRedis(_ => { });
                    b.AddMemory(_ => { });
                },
                o =>
                {
                    o.KeyNamespace = "warm";
                    o.StartupWarmUp = mode;
                })
            .BuildServiceProvider();

    internal sealed class RecordingMemoryCacheFactory(TimeProvider clock) : IMemoryCacheFactory, IExtendsInPlace
    {
        private readonly List<KeyRecordingMemoryCache> _created = [];
        private Hold? _hold;

        public bool FailFirst { get; set; }

        public IReadOnlyList<KeyRecordingMemoryCache> Created
        {
            get
            {
                lock (_created)
                {
                    return [.. _created];
                }
            }
        }

        public Hold HoldFirst() => _hold = new Hold();

        public IMemoryCache Get(IMemoryCacheOptions memoryOptions)
        {
            if (Interlocked.Exchange(ref _hold, null) is { } hold)
            {
                hold.Wait();
            }

            if (FailFirst)
            {
                FailFirst = false;
                throw new InvalidOperationException("boom");
            }

            var cache = new KeyRecordingMemoryCache(clock);
            lock (_created)
            {
                _created.Add(cache);
            }

            return cache;
        }

        /// <summary>Holds the thread that builds the first cache until the test releases it.</summary>
        internal sealed class Hold : IDisposable
        {
            private readonly TaskCompletionSource _reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private readonly ManualResetEventSlim _released = new();

            public Task Reached => _reached.Task;

            public void Wait()
            {
                _reached.TrySetResult();
                _released.Wait(TestContext.Current.CancellationToken);
            }

            public void Release() => _released.Set();

            public void Dispose()
            {
                _released.Set();
                _released.Dispose();
            }
        }
    }

    /// <summary>Hands every cache one store, as an app may to share local memory between caches.</summary>
    /// <summary>Keeps the keys it held when disposed.</summary>
    internal sealed class KeyRecordingMemoryCache(TimeProvider clock)
        : MemoryCache(Options.Create(new MemoryCacheOptions { Clock = new MemoryCacheFactory.SystemClockAdapter(clock) }))
    {
        private int _disposed;

        public IReadOnlyList<string> KeysAtDispose { get; private set; } = [];

        protected override void Dispose(bool disposing)
        {
            if (disposing && Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                KeysAtDispose = [.. Keys.Select(k => k.ToString()!)];
            }

            base.Dispose(disposing);
        }
    }

    internal sealed class SharedMemoryCacheFactory(TimeProvider clock) : IMemoryCacheFactory, IExtendsInPlace, IDisposable
    {
        public MemoryCache Store { get; } = new(new MemoryCacheOptions { Clock = new MemoryCacheFactory.SystemClockAdapter(clock) });

        public IMemoryCache Get(IMemoryCacheOptions memoryOptions) => Store;

        public void Dispose() => Store.Dispose();
    }

    internal sealed class CapturingLoggerProvider : ILoggerProvider
    {
        private readonly List<string> _lines = [];

        /// <summary>Lines the logger throws on after it records them.</summary>
        public Func<string, bool>? ThrowOn { get; set; }

        public IReadOnlyList<string> Lines
        {
            get
            {
                lock (_lines)
                {
                    return [.. _lines];
                }
            }
        }

        public ILogger CreateLogger(string categoryName) => new Capture(this);

        public void Dispose()
        {
        }

        private sealed class Capture(CapturingLoggerProvider owner) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                var line = exception is null ? formatter(state, exception) : $"{formatter(state, exception)} {exception.GetType().Name}: {exception.Message}";
                lock (owner._lines)
                {
                    owner._lines.Add(line);
                }

                if (owner.ThrowOn?.Invoke(line) == true)
                {
                    throw new NotSupportedException("The log sink refused the line.");
                }
            }
        }
    }

    private sealed class Host : IDisposable
    {
        public Host(TimeProvider clock, Action<CacheOptions>? configure = null, IMemoryCacheFactory? appMemory = null, bool recordWarmUp = true, Action<IServiceCollection>? register = null)
        {
            Memory = new RecordingMemoryCacheFactory(clock);
            AppMemory = new RecordingMemoryCacheFactory(clock);
            var services = new ServiceCollection();
            register?.Invoke(services);
            Provider = services
                .AddSingleton(clock)
                .AddSingleton(appMemory ?? AppMemory)
                .AddLogging(b => b.AddProvider(Logs).SetMinimumLevel(LogLevel.Debug))
                .AddCaching(b => b.AddMemory(_ => { }), o =>
                {
                    o.KeyNamespace = "warm";
                    o.DefaultCache = KnownCacheProviderNames.InMemory;
                    configure?.Invoke(o);
                })
                .BuildServiceProvider();

            // Caching off registers no hosted service; one built by hand shows it still does nothing.
            Sut = Provider.GetServices<IHostedService>().OfType<StartupWarmUp>().SingleOrDefault()
                ?? new StartupWarmUp(Provider, Provider.GetRequiredService<IOptions<CacheOptions>>(), clock, Provider.GetRequiredService<ILoggerFactory>());
            if (recordWarmUp)
            {
                Sut.MemoryFactory = Memory;
            }
        }

        /// <summary>The factory the warm-up builds its caches on.</summary>
        public RecordingMemoryCacheFactory Memory { get; }

        /// <summary>The factory the app registered.</summary>
        public RecordingMemoryCacheFactory AppMemory { get; }

        public CapturingLoggerProvider Logs { get; } = new();

        public ServiceProvider Provider { get; }

        public StartupWarmUp Sut { get; }

        public void Dispose()
        {
            Sut.Dispose();
            Provider.Dispose();
        }
    }
}
