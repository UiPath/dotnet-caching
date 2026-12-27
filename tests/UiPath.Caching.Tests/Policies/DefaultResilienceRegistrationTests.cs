using System.Collections.Concurrent;
using Microsoft.Extensions.Caching.Distributed;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Polly.Timeout;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Policies;
using UiPath.Caching.Polly;
using UiPath.Caching.Queue.Config;
using UiPath.Caching.Tests.Broadcast;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Policies;

/// <summary>Which pipeline an application gets, and from which settings: each way applications configure resilience, with and without the Polly package.</summary>
public class DefaultResilienceRegistrationTests
{
    private const string Section = "Caching:ResiliencePolicies:";
    private const string EnvironmentPrefix = "UIPATH_CACHING_TESTS_RESILIENCE_";
    private static readonly CacheKey Key = "orders:42";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public static TheoryData<string> Consumers() => ["cache", "hash", "distributed", "streams", "pubsub", "set"];

    [Fact]
    public void Nothing_configured_gives_the_built_in_pipeline_with_the_Polly_packages_defaults()
    {
        using var host = Host(DownRedisConnector.TimingOut(), b => b.AddRedis());

        host.GetRequiredService<IResiliencePipelineProvider>().Get(ResiliencePipelineNames.Read).Should().BeOfType<DefaultResiliencePipeline>();
        host.GetRequiredService<IResiliencePipelineProvider>().Get(ResiliencePipelineNames.Write).Should().BeOfType<DefaultResiliencePipeline>();
        host.GetRequiredService<IOptions<ResilienceOptions>>().Value.Should().BeEquivalentTo(new ResiliencePoliciesOptions());
    }

    [Fact]
    public void The_options_have_the_property_names_of_the_Polly_package() =>
        typeof(ResilienceOptions).GetProperties().Select(p => (p.Name, p.PropertyType))
            .Should().BeEquivalentTo(typeof(ResiliencePoliciesOptions).GetProperties().Select(p => (p.Name, p.PropertyType)));

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Disabled_gives_the_empty_provider_itself(bool inCode)
    {
        var redis = DownRedisConnector.TimingOut();
        using var host = Host(
            redis,
            b =>
            {
                b.AddRedis();
                if (inCode)
                {
                    b.Services.Configure<ResilienceOptions>(o => o.Enabled = false);
                }
            },
            inCode ? [] : new() { [Section + "Enabled"] = "false" });

        host.GetRequiredService<IResiliencePipelineProvider>().Should().BeSameAs(EmptyResiliencePipelineProvider.Instance);
        await ReadAsync(host);
        redis.Attempts.Should().Be(1);
    }

    [Theory]
    [MemberData(nameof(Consumers))]
    public async Task Every_Redis_consumer_runs_through_the_built_in_pipeline_by_default(string consumer)
    {
        var redis = DownRedisConnector.NeverSending();
        var logs = new LogSink();
        using var host = Host(
            redis,
            b => b.AddRedis().AddRedisStreams(_ => { }).AddRedisPubSub(o => o.Enabled = true).AddDistributedCache(KnownCacheProviderNames.Redis).AddQueueRedis(),
            new() { ["Caching:DefaultCache"] = KnownCacheProviderNames.Redis },
            before: s => s.AddSingleton<IEventFormatterProxy<ICacheEvent>, TestCacheEventFormatterProxy>(),
            logs: logs);

        await UseAsync(host, consumer);

        logs.From<DefaultResiliencePipeline>().Should().Contain(m => m.StartsWith("OnRetry"), "the first attempt failed inside the pipeline");
        redis.Attempts.Should().BeGreaterThan(1);
    }

    // A. Set in code.
    [Theory]
    [InlineData("before AddCaching")]
    [InlineData("first in the builder")]
    [InlineData("last in the builder")]
    [InlineData("after AddCaching")]
    public void A_value_set_in_code_wins_over_the_section_and_the_defaults(string place)
    {
        var fromTheApplication = 3;
        var services = new ServiceCollection();
        void Set(string at)
        {
            if (at == place)
            {
                services.Configure<ResilienceOptions>(o => o.RetryCount = fromTheApplication);
            }
        }

        Set("before AddCaching");
        services.AddCaching(Settings(new() { [Section + "RetryCount"] = "7", [Section + "DurationOfBreak"] = "0:00:33" }), b =>
        {
            Set("first in the builder");
            b.AddMemory();
            Set("last in the builder");
        });
        Set("after AddCaching");
        using var host = services.BuildServiceProvider();

        var options = host.GetRequiredService<IOptions<ResilienceOptions>>().Value;
        options.RetryCount.Should().Be(3);
        options.DurationOfBreak.Should().Be(TimeSpan.FromSeconds(33), "the section still sets what the code leaves alone");
        options.RequestTimeout.Should().Be(TimeSpan.FromSeconds(1));
    }

    [Fact]
    public async Task A_retry_count_set_in_code_acts_as_with_the_Polly_package()
    {
        var (builtInOutcome, builtInAttempts, _) = await RunAsync(DownRedisConnector.TimingOut(), b => b.Services.Configure<ResilienceOptions>(o => o.RetryCount = 3));
        var (pollyOutcome, pollyAttempts, _) = await RunAsync(DownRedisConnector.TimingOut(), b => b.AddResilienceStrategies(o => o.RetryCount = 3));

        builtInOutcome.Should().Be(pollyOutcome);
        builtInAttempts.Should().Be(pollyAttempts).And.Be(4);
    }

    // B. Set in the section, with an environment variable over it.
    [Fact]
    public async Task Each_value_of_the_section_takes_effect()
    {
        var clock = new ManualTimeProvider();
        Environment.SetEnvironmentVariable(EnvironmentPrefix + "Caching__ResiliencePolicies__RetryCount", "2");
        IConfigurationRoot configuration;
        try
        {
            configuration = new ConfigurationBuilder().AddInMemoryCollection(ProductionLikeSection()).AddEnvironmentVariables(EnvironmentPrefix).Build();
        }
        finally
        {
            Environment.SetEnvironmentVariable(EnvironmentPrefix + "Caching__ResiliencePolicies__RetryCount", null);
        }

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(clock);
        services.AddCaching(configuration.GetSection("Caching"), b => b.AddMemory(), _ => { });
        using var host = services.BuildServiceProvider();
        host.GetRequiredService<IOptions<ResilienceOptions>>().Value.Should().BeEquivalentTo(new ResilienceOptions
        {
            Enabled = true,
            DurationOfBreak = TimeSpan.FromMinutes(1),
            RequestTimeout = TimeSpan.FromSeconds(2.5),
            ExceptionsAllowedBeforeBreaking = 500,
            RetryCount = 2,
        });
        var read = host.GetRequiredService<IResiliencePipelineProvider>().Get(ResiliencePipelineNames.Read);

        // The timeout.
        var pending = read.ExecuteAsync(new HeldCall().RunAsync, -1, Ct).AsTask();
        clock.Advance(TimeSpan.FromSeconds(2.499));
        pending.IsCompleted.Should().BeFalse();
        clock.Advance(TimeSpan.FromMilliseconds(1));
        (await ResiliencePipelineRig.NameAsync(pending)).Should().Be(ResiliencePipelineRig.TimedOut);

        // The retries: the variable's 2, not the section's 1. The second one waits 100 ms.
        var calls = 0;
        var retried = read.ExecuteAsync<int>(_ => { calls++; throw new InvalidOperationException(); }, -1, Ct).AsTask();
        clock.Advance(TimeSpan.FromMilliseconds(100));
        await retried.Invoking(r => r).Should().ThrowAsync<InvalidOperationException>();
        calls.Should().Be(3);

        // The minimum number of calls: 50 failures are a tenth of 499 calls, one call short of it.
        var write = host.GetRequiredService<IResiliencePipelineProvider>().Get(ResiliencePipelineNames.Write);
        for (var i = 0; i < 449; i++)
        {
            await write.ExecuteAsync(_ => new ValueTask<int>(1), -1, Ct);
        }

        await FailAsync(write, clock, 50);
        (await write.ExecuteAsync(_ => new ValueTask<int>(1), -1, Ct)).Should().Be(1, "499 calls are below the minimum");
        await FailAsync(write, clock, 1);
        (await write.ExecuteAsync(_ => new ValueTask<int>(1), -1, Ct)).Should().Be(-1, "the circuit is open");

        // The break.
        clock.Advance(TimeSpan.FromMinutes(1) - TimeSpan.FromMilliseconds(1));
        (await write.ExecuteAsync(_ => new ValueTask<int>(1), -1, Ct)).Should().Be(-1);
        clock.Advance(TimeSpan.FromMilliseconds(1));
        (await write.ExecuteAsync(_ => new ValueTask<int>(1), -1, Ct)).Should().Be(1);
    }

    [Fact]
    public async Task A_section_acts_as_with_the_Polly_package_when_Redis_hangs()
    {
        var builtIn = RunAsync(DownRedisConnector.Hanging(), _ => { }, ProductionLikeSection());
        var polly = RunAsync(DownRedisConnector.Hanging(), b => b.AddResilienceStrategies(), ProductionLikeSection());
        await Task.WhenAll(builtIn, polly);

        (await builtIn).Outcome.Should().Be((await polly).Outcome);
        (await builtIn).Attempts.Should().Be((await polly).Attempts).And.Be(1, "a call that timed out is not retried");
        foreach (var (_, _, took) in new[] { await builtIn, await polly })
        {
            // The upper bound leaves room for a busy machine and is still far from a call that never ends.
            took.Should().BeGreaterThan(TimeSpan.FromSeconds(2.4)).And.BeLessThan(TimeSpan.FromSeconds(12));
        }
    }

    // C. The root configuration, the default section and one value.
    [Fact]
    public async Task One_value_in_the_default_section_keeps_the_other_defaults()
    {
        Dictionary<string, string?> settings = new() { [Section + "RetryCount"] = "5" };
        using var host = Host(DownRedisConnector.TimingOut(), b => b.AddRedis(), settings);
        host.GetRequiredService<IOptions<ResilienceOptions>>().Value.Should().BeEquivalentTo(new ResilienceOptions { RetryCount = 5 });

        var builtIn = RunAsync(DownRedisConnector.TimingOut(), _ => { }, settings);
        var polly = RunAsync(DownRedisConnector.TimingOut(), b => b.AddResilienceStrategies(), settings);
        await Task.WhenAll(builtIn, polly);

        (await builtIn).Outcome.Should().Be((await polly).Outcome);
        (await builtIn).Attempts.Should().Be((await polly).Attempts).And.Be(6);
        foreach (var (_, _, took) in new[] { await builtIn, await polly })
        {
            // 0, 100, 200, 300 and 400 ms between the attempts.
            took.Should().BeGreaterThan(TimeSpan.FromSeconds(0.95)).And.BeLessThan(TimeSpan.FromSeconds(10));
        }
    }

    // D. The application's own provider.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_applications_own_provider_is_the_only_one(bool before)
    {
        var own = new OwnProvider();
        var redis = DownRedisConnector.TimingOut();
        var logs = new LogSink();
        using var host = Host(
            redis,
            b => b.AddRedis(),
            before: s =>
            {
                if (before)
                {
                    s.AddSingleton<IResiliencePipelineProvider>(_ => own);
                }
            },
            after: s =>
            {
                if (!before)
                {
                    s.AddSingleton<IResiliencePipelineProvider>(_ => own);
                }
            },
            logs: logs);

        host.GetRequiredService<IResiliencePipelineProvider>().Should().BeSameAs(own);
        await ReadAsync(host);

        own.Calls.Should().Be(1);
        redis.Attempts.Should().Be(1, "a pipeline around or inside the application's would have retried");
        logs.From<DefaultResiliencePipeline>().Should().BeEmpty();
        logs.Categories.Should().NotContain(typeof(DefaultResiliencePipeline).FullName!);
    }

    [Fact]
    public async Task The_Polly_package_is_used_alone_when_it_is_added()
    {
        var redis = DownRedisConnector.TimingOut();
        var logs = new LogSink();
        using var host = Host(redis, b => b.AddResilienceStrategies().AddRedis(), logs: logs);

        host.GetRequiredService<IResiliencePipelineProvider>().Get(ResiliencePipelineNames.Read).Should().BeOfType<ResiliencePipelineWrapper>();
        await ReadAsync(host);

        redis.Attempts.Should().Be(2, "nested, the retries would multiply");
        logs.Categories.Should().NotContain(typeof(DefaultResiliencePipeline).FullName!);
    }

    [Fact]
    public void The_Polly_package_turned_off_in_code_leaves_no_pipeline()
    {
        using var host = Host(DownRedisConnector.TimingOut(), b => b.AddRedis().AddResilienceStrategies(o => o.Enabled = false));

        host.GetRequiredService<IResiliencePipelineProvider>().Get(ResiliencePipelineNames.Read).Should().BeSameAs(EmptyResiliencePipeline.Instance);
    }

    [Fact]
    public void The_Polly_package_turned_off_beside_the_applications_own_factory_leaves_no_pipeline()
    {
        using var host = Host(DownRedisConnector.TimingOut(), b =>
        {
            b.Services.AddSingleton(sp => new ResiliencePipelineFactory(NullLoggerFactory.Instance, null, sp.GetRequiredService<IOptionsMonitor<ResiliencePoliciesOptions>>(), null));
            b.AddRedis().AddResilienceStrategies(o => o.Enabled = false);
        });

        host.GetRequiredService<IResiliencePipelineProvider>().Get(ResiliencePipelineNames.Read).Should().BeSameAs(EmptyResiliencePipeline.Instance);
    }

    [Fact]
    public void The_Polly_package_added_in_a_later_AddCaching_call_takes_the_place_of_the_built_in_pipeline()
    {
        using var host = Host(
            DownRedisConnector.TimingOut(),
            b => b.AddRedis(),
            after: s => s.AddCaching(Settings(new()), b => b.AddRedis().AddResilienceStrategies()));

        host.GetRequiredService<IResiliencePipelineProvider>().Get(ResiliencePipelineNames.Read).Should().BeOfType<ResiliencePipelineWrapper>();
    }

    [Theory]
    [InlineData("RequestTimeout", "00:00:00.005")]
    [InlineData("DurationOfBreak", "00:00:00.100")]
    public void A_setting_the_Polly_package_refuses_is_refused_by_the_built_in_pipeline(string setting, string value)
    {
        using var host = Host(DownRedisConnector.TimingOut(), b => b.AddRedis(), new() { [Section + setting] = value });

        var resolve = () => host.GetRequiredService<IResiliencePipelineProvider>();

        resolve.Should().Throw<OptionsValidationException>().WithMessage($"*{setting}*");
    }

    [Fact]
    public void The_Polly_package_turned_off_and_then_on_is_used()
    {
        using var host = Host(DownRedisConnector.TimingOut(), b => b.AddRedis().AddResilienceStrategies(o => o.Enabled = false).AddResilienceStrategies(o => o.Enabled = true));

        host.GetRequiredService<IResiliencePipelineProvider>().Get(ResiliencePipelineNames.Read).Should().BeOfType<ResiliencePipelineWrapper>();
    }

    [Fact]
    public void The_Polly_package_turned_on_and_then_off_leaves_no_pipeline()
    {
        using var host = Host(DownRedisConnector.TimingOut(), b => b.AddRedis().AddResilienceStrategies(o => o.Enabled = true).AddResilienceStrategies(o => o.Enabled = false));

        host.GetRequiredService<IResiliencePipelineProvider>().Get(ResiliencePipelineNames.Read).Should().BeSameAs(EmptyResiliencePipeline.Instance);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_Polly_pipeline_of_another_name_stays_when_the_strategies_are_turned_off(bool inSettings)
    {
        using var host = Host(DownRedisConnector.TimingOut(), b =>
        {
            b.AddRedis().AddResilienceStrategies(o => o.Enabled = true).AddResiliencePipeline("pop", o => o.RetryCount = 2);
            if (inSettings)
            {
                b.Services.Configure<ResiliencePoliciesOptions>(o => o.Enabled = false);
            }
            else
            {
                b.AddResilienceStrategies(o => o.Enabled = false);
            }
        });

        var provider = host.GetRequiredService<IResiliencePipelineProvider>();

        provider.Get("pop").Should().BeOfType<ResiliencePipelineWrapper>("it has settings of its own");
        provider.Get(ResiliencePipelineNames.Read).Should().BeSameAs(EmptyResiliencePipeline.Instance);
        provider.Get(ResiliencePipelineNames.Write).Should().BeSameAs(EmptyResiliencePipeline.Instance);
    }

    [Fact]
    public void The_section_of_a_later_AddCaching_call_wins_over_an_earlier_one_and_code_over_both()
    {
        var services = new ServiceCollection();
        services.AddCaching(Settings(new() { [Section + "RetryCount"] = "7", [Section + "DurationOfBreak"] = "0:00:33", [Section + "ExceptionsAllowedBeforeBreaking"] = "9" }), b => b.AddMemory());
        services.Configure<ResilienceOptions>(o => o.ExceptionsAllowedBeforeBreaking = 4);
        services.AddCaching(Settings(new() { [Section + "RetryCount"] = "2", [Section + "ExceptionsAllowedBeforeBreaking"] = "8" }), b => b.AddMemory());
        using var host = services.BuildServiceProvider();

        var options = host.GetRequiredService<IOptions<ResilienceOptions>>().Value;

        options.RetryCount.Should().Be(2);
        options.DurationOfBreak.Should().Be(TimeSpan.FromSeconds(33), "the earlier section still sets what the later one leaves alone");
        options.ExceptionsAllowedBeforeBreaking.Should().Be(4);
    }

    [Fact]
    public void Caching_turned_off_registers_nothing_of_it()
    {
        var services = new ServiceCollection();

        services.AddCaching(Settings(new() { ["Caching:Enabled"] = "false" }), b => b.AddRedis());

        services.Should().NotContain(d => d.ServiceType == typeof(IResiliencePipelineProvider));
        services.Should().NotContain(d => d.ServiceType == typeof(IConfigureOptions<ResilienceOptions>));
    }

    [Fact]
    public async Task Without_Redis_the_pipeline_and_its_settings_are_never_built()
    {
        // A value that cannot bind would fail whoever reads the section.
        var logs = new LogSink();
        using var host = Host(null, b => b.AddMemory(), new() { [Section + "RetryCount"] = "not a number", ["Caching:DefaultCache"] = KnownCacheProviderNames.InMemory }, logs: logs);

        foreach (var hosted in host.GetServices<Microsoft.Extensions.Hosting.IHostedService>())
        {
            await hosted.StartAsync(Ct);
        }

        var cache = host.GetRequiredService<ICacheFactory>().CreateCache();
        await cache.SetAsync(Key, "value", policy: null, token: Ct);
        (await cache.GetAsync<string>(Key, policy: null, token: Ct)).Should().Be("value");
        logs.Categories.Should().NotContain(typeof(DefaultResiliencePipeline).FullName!);
    }

    private static Dictionary<string, string?> ProductionLikeSection() => new()
    {
        [Section + "Enabled"] = "true",
        [Section + "DurationOfBreak"] = "0:01:00",
        [Section + "RequestTimeout"] = "00:00:02.500",
        [Section + "ExceptionsAllowedBeforeBreaking"] = "500",
        [Section + "RetryCount"] = "1",
    };

    /// <summary>Reads through the cache on real time, the way an application does.</summary>
    private static async Task<(string Outcome, int Attempts, TimeSpan Took)> RunAsync(DownRedisConnector redis, Action<ICachingBuilder> resilience, Dictionary<string, string?>? settings = null)
    {
        using var host = Host(redis, b => { b.AddRedis(); resilience(b); }, settings);
        var cache = host.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis);
        var before = redis.Attempts;
        var start = RealClock.Instance.GetTimestamp();
        string outcome;
        try
        {
            outcome = $"value {await cache.GetAsync<string>(Key, policy: null, token: Ct) ?? "null"}";
        }
        catch (Exception ex)
        {
            outcome = ex is TimeoutRejectedException or TimeoutException ? "timeout" : ex.GetType().Name;
        }

        return (outcome, redis.Attempts - before, RealClock.Instance.GetElapsedTime(start));
    }

    private static async Task FailAsync(IResiliencePipeline pipeline, ManualTimeProvider clock, int count)
    {
        for (var i = 0; i < count; i++)
        {
            var failed = pipeline.ExecuteAsync<int>(static _ => throw new InvalidOperationException(), -1, Ct).AsTask();
            while (!failed.IsCompleted)
            {
                if (!clock.TryAdvanceToNextTimer())
                {
                    await Task.Yield();
                }
            }

            await failed.Invoking(f => f).Should().ThrowAsync<InvalidOperationException>();
        }
    }

    private static async Task ReadAsync(IServiceProvider host)
    {
        try
        {
            await host.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis).GetAsync<string>(Key, policy: null, token: Ct);
        }
        catch (RedisTimeoutException)
        {
            // Whether a failed read throws is not what these tests check.
        }
    }

    private static async Task UseAsync(IServiceProvider host, string consumer)
    {
        try
        {
            switch (consumer)
            {
                case "cache":
                    await host.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis).GetAsync<string>(Key, policy: null, token: Ct);
                    break;
                case "hash":
                    await host.GetRequiredService<ICacheFactory>().CreateHashCache(KnownCacheProviderNames.Redis).GetItemAsync<string>(Key, "field", policy: null, token: Ct);
                    break;
                case "distributed":
                    await host.GetRequiredService<IDistributedCache>().GetAsync("session", Ct);
                    break;
                case "set":
                    await host.GetRequiredService<ISetCache>().AddAsync(Key, "member", policy: null, Ct);
                    break;
                default:
                    ITopicProvider topics = consumer == "streams" ? host.GetRequiredService<RedisStreamsTopicProvider>() : host.GetRequiredService<RedisPubSubTopicProvider>();
                    await topics.Create("orders").PublishAsync(new TestCacheEvent { Id = "1", Source = new Uri("urn:test") }, Ct);
                    break;
            }
        }
        catch (RedisTimeoutException)
        {
            // The attempts are what the test counts.
        }
    }

    private static IConfigurationRoot Settings(Dictionary<string, string?> settings) =>
        new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>(settings) { ["Caching:KeyNamespace"] = "app" }).Build();

    private static ServiceProvider Host(
        IRedisConnector? redis,
        Action<ICachingBuilder> configure,
        Dictionary<string, string?>? settings = null,
        Action<IServiceCollection>? before = null,
        Action<IServiceCollection>? after = null,
        LogSink? logs = null)
    {
        var services = new ServiceCollection();
        services.AddLogging(b =>
        {
            if (logs is not null)
            {
                b.AddProvider(logs).SetMinimumLevel(LogLevel.Trace);
            }
        });
        if (redis is not null)
        {
            services.AddSingleton(redis);
        }

        before?.Invoke(services);
        services.AddCaching(Settings(settings ?? []), configure);
        after?.Invoke(services);
        return services.BuildServiceProvider();
    }

    private sealed class OwnProvider : IResiliencePipelineProvider, IResiliencePipeline
    {
        private int _calls;

        public int Calls => Volatile.Read(ref _calls);

        public IResiliencePipeline Get(string? name) => this;

        public ValueTask<TResult> ExecuteAsync<TResult>(Func<CancellationToken, ValueTask<TResult>> callback, TResult defaultValue, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _calls);
            return callback(cancellationToken);
        }
    }

    private sealed class LogSink : ILoggerProvider
    {
        private readonly ConcurrentQueue<(string Category, string Message)> _lines = new();
        private readonly ConcurrentDictionary<string, bool> _categories = new();

        public IEnumerable<string> Categories => _categories.Keys;

        public IEnumerable<string> From<T>() => _lines.Where(l => l.Category == typeof(T).FullName).Select(l => l.Message);

        public ILogger CreateLogger(string categoryName)
        {
            _categories[categoryName] = true;
            return new Logger(categoryName, _lines);
        }

        public void Dispose()
        {
            // The lines stay readable.
        }

        private sealed class Logger(string category, ConcurrentQueue<(string Category, string Message)> lines) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
                lines.Enqueue((category, formatter(state, exception)));
        }
    }
}
