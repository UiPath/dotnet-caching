using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using StackExchange.Redis.Profiling;
using UiPath.Caching.Config;
using UiPath.Caching.Tests.Config;

namespace UiPath.Caching.Tests.Redis;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class StartupWarmUpRedisTests(RedisContainerFixture fixture)
{
    // A read is one read-only script on Redis 7 and later, and a value or field read with PTTL before; PING is the connection's own.
    private static readonly string[] Reads = ["EVAL_RO", "EVALSHA_RO", "GET", "HMGET", "HGETALL", "PTTL", "PING"];

    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

    private readonly ManualTimeProvider _time = new(fixture.TimeOrigin);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(StartupWarmUpMode.Off)]
    [InlineData(StartupWarmUpMode.Background)]
    [InlineData(StartupWarmUpMode.BeforeReady)]
    public async Task The_warm_up_sends_Redis_at_most_four_reads_and_only_read_commands(StartupWarmUpMode mode)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var profiler = new SessionProfiler();
        var logs = new StartupWarmUpTests.CapturingLoggerProvider();
        await using var provider = new ServiceCollection()
            .AddSingleton<TimeProvider>(_time)
            .AddSingleton<IRedisProfiler>(profiler)
            .AddLogging(b => b.AddProvider(logs).SetMinimumLevel(LogLevel.Debug))
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o =>
                    {
                        o.ConnectionString = fixture.ConnectionString;
                        o.ProfilerEnabled = true;
                        o.ProfilingSessionFactory = () => profiler.Session;
                    });
                    b.AddRedis(_ => { });
                    b.AddMemory(_ => { });
                    b.AddInMemoryRedis(_ => { });
                },
                o =>
                {
                    o.KeyNamespace = "warmup" + Guid.NewGuid().ToString("N")[..8];
                    o.StartupWarmUp = mode;

                    // The warm-up turns the lock off; with it on, a miss reads Redis a second time under the lock.
                    o.DefaultCachePolicy = new CachePolicy { Lock = new LockProfile { DistributedLockEnabled = true } };
                })
            .BuildServiceProvider();
        var sut = provider.GetServices<IHostedService>().OfType<StartupWarmUp>().Single();
        var topics = new WatchedTopics();
        sut.Topics = topics;

        await sut.StartAsync(Ct).WaitAsync(Bound, Ct);
        (mode != StartupWarmUpMode.BeforeReady || sut.Run.IsCompleted).Should().BeTrue("BeforeReady returns from the start only once the run is done");
        await sut.Run.WaitAsync(Bound, Ct);

        var warmUp = logs.Lines.Where(l => l.Contains("warm-up", StringComparison.Ordinal)).ToList();
        if (mode == StartupWarmUpMode.Off)
        {
            warmUp.Should().BeEmpty();
            profiler.Session.FinishProfiling().Should().BeEmpty("with the warm-up off, nothing opens the connection at start");
            topics.Subscribed.Should().Be(0);
            return;
        }

        warmUp.Should().ContainSingle().Which.Should().StartWith("The start-up warm-up ran 4 paths", string.Join(" | ", warmUp));
        var connector = provider.GetRequiredService<IRedisConnector>();

        // Two reads of a string, one script each where scripts run, and two of a hash, a PTTL and an HGETALL each.
        var atMost = (2 * (connector.Version >= new Version(7, 0) ? 1 : 2)) + (2 * 2);
        var commands = profiler.Session.FinishProfiling().Select(c => c.Command).ToList();
        var listed = string.Join(" | ", commands);
        commands.Should().OnlyContain(c => Reads.Contains(c), listed);
        commands.Where(c => c != "PING").Should().NotBeEmpty(listed).And.HaveCountLessThanOrEqualTo(atMost, listed);
        var server = connector.Database.Multiplexer.GetServers()[0];
        server.Keys(pattern: "*" + StartupWarmUp.KeyPrefix + "*").Should().BeEmpty();
        topics.Subscribed.Should().BePositive("the Redis read watches its topic for peers' writes, as an app's read does");
        topics.Ended.Should().Be(topics.Subscribed, "the warm-up cache ends its watches when it is disposed");
    }

    /// <summary>Counts the watches the warm-up's shared caches open and end.</summary>
    private sealed class WatchedTopics : ITopicFactory, ITopicProvider, ITopic<ICacheEvent>
    {
        private int _subscribed;
        private int _ended;

        public int Subscribed => Volatile.Read(ref _subscribed);

        public int Ended => Volatile.Read(ref _ended);

        public IEnumerable<string> ProviderNames => [];

        public string Name => nameof(WatchedTopics);

        public bool Enabled => true;

        public ICollection<TopicKey> Keys => [];

        public TopicKey TopicKey => TopicKey.Null;

        public EventHandler? OnDisposed { get; set; }

        public ITopicProvider Get(string? providerName = null) => this;

        public void AddProvider(ITopicProvider provider) => throw new NotSupportedException();

        public ITopic<ICacheEvent> Create(TopicKey topicKey) => this;

        public void Remove(TopicKey topicKey)
        {
            // Nothing is kept.
        }

        public IDisposable Subscribe(IObserver<ICacheEvent> observer)
        {
            Interlocked.Increment(ref _subscribed);
            return Disposable.Create(this, static t => Interlocked.Increment(ref t._ended));
        }

        public ValueTask<bool> PublishAsync(ICacheEvent @event, CancellationToken token = default) => ValueTask.FromResult(true);

        public void Dispose()
        {
            // Nothing is held.
        }
    }

    private sealed class SessionProfiler : IRedisProfiler
    {
        public ProfilingSession Session { get; } = new();

        public int Count => 0;

        public ProfilingSession? GetSession() => Session;

        public IDisposable CreateSession(string? sessionId) => NullRedisProfiler.Instance.CreateSession(sessionId);
    }
}
