using System.Threading.Channels;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.KeyMove;

namespace UiPath.Caching.Migration.Tests;

public sealed class RouterStreamExpiryTests
{
    private const string ItemsStream = "app:rse:st:router:items";

    private static readonly RedisStandardKeyFormat OrdersFormat = new(RedisKeyFormat.Colon, "lib:n", "orders", "version");

    private static readonly TimeSpan Lifetime = TimeSpan.FromDays(30);
    private static readonly TimeSpan Interval = TimeSpan.FromMinutes(30);
    private static readonly TimeSpan HangBound = TimeSpan.FromSeconds(30);
    private static readonly (string Key, string Value)[] PubSub = [("Router:DefaultTopic", KnownTopicNames.RedisPubSub), ("Router:Broadcast:RedisPubSub:Enabled", "true")];

    private readonly ManualTimeProvider _clock = new(DateTimeOffset.UnixEpoch);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task The_start_gives_each_own_stream_30_days()
    {
        var redis = new ExpiryRedis("app:");
        await using var provider = Build(redis, router => router
            .Add(new RouterCacheRegistration<Item>
            {
                Name = "orders",
                Group = "g",
                Source = Source(),
                Version = () => "v2",
                PreviousVersion = "v1",
                StandardKeyFormat = OrdersFormat,
                RedisKey = key => OrdersFormat.Format(key, new StandardKeyParts(OrdersFormat.Parts, "v2")),
            })
            .AddSet(new RouterSetCacheRegistration { Name = "queue", Group = "g", Cache = new RecordingSetCache(), RedisKey = key => key }));
        var expiry = Expiry(provider);

        await expiry.StartAsync(Ct);
        var calls = await redis.NextAsync(3);
        await expiry.StopAsync(Ct);

        calls.Select(call => call.Key).Should().BeEquivalentTo(ItemsStream, "app:rse:st:router:orders@v2", "app:rse:st:router:orders@v1");
        calls.Should().AllSatisfy(call => call.Lifetime.Should().Be(Lifetime));
        redis.Pending.Should().Be(0, "a set cache has no stream");
    }

    [Fact]
    public async Task The_expiry_is_renewed_every_30_minutes()
    {
        var redis = new ExpiryRedis("app:");
        await using var provider = Build(redis);
        var expiry = Expiry(provider);
        await expiry.StartAsync(Ct);
        await redis.NextAsync(1);

        _clock.Advance(Interval - TimeSpan.FromTicks(1));
        redis.Pending.Should().Be(0);
        _clock.Advance(TimeSpan.FromTicks(1));
        (await redis.NextAsync(1))[0].Should().Be((ItemsStream, Lifetime));
        _clock.Advance(Interval);
        (await redis.NextAsync(1))[0].Should().Be((ItemsStream, Lifetime));

        await expiry.StopAsync(Ct);
    }

    [Fact]
    public async Task Nothing_is_renewed_after_a_stop()
    {
        var redis = new ExpiryRedis("app:");
        await using var provider = Build(redis);
        var expiry = Expiry(provider);
        await expiry.StartAsync(Ct);
        await redis.NextAsync(1);

        await expiry.StopAsync(Ct);
        _clock.Advance(Interval * 3);

        expiry.ExecuteTask!.IsCompleted.Should().BeTrue();
        redis.Pending.Should().Be(0);
    }

    [Fact]
    public async Task A_second_start_renews_again()
    {
        var redis = new ExpiryRedis("app:");
        await using var provider = Build(redis);
        var expiry = Expiry(provider);
        await expiry.StartAsync(Ct);
        await redis.NextAsync(1);
        await expiry.StopAsync(Ct);

        await expiry.StartAsync(Ct);
        await redis.NextAsync(1);
        _clock.Advance(Interval);
        (await redis.NextAsync(1))[0].Key.Should().Be(ItemsStream);

        await expiry.StopAsync(Ct);
    }

    /// <summary>The start's token bounds the start alone.</summary>
    [Fact]
    public async Task A_start_token_cancelled_later_does_not_end_the_renewal()
    {
        var redis = new ExpiryRedis("app:");
        await using var provider = Build(redis);
        var expiry = Expiry(provider);
        using var start = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        await expiry.StartAsync(start.Token);
        await redis.NextAsync(1);

        await start.CancelAsync();
        _clock.Advance(Interval);

        (await redis.NextAsync(1))[0].Key.Should().Be(ItemsStream);
        await expiry.StopAsync(Ct);
    }

    [Fact]
    public async Task A_failed_pass_is_logged_and_the_next_one_still_runs()
    {
        var redis = new ExpiryRedis("app:") { Reply = () => Task.FromException<bool>(new RedisConnectionException(ConnectionFailureType.UnableToConnect, CommandFlags.None, "down")) };
        var logs = new WarningLogs();
        await using var provider = Build(redis, logs: logs);
        var expiry = Expiry(provider);
        await expiry.StartAsync(Ct);
        await redis.NextAsync(1);
        await logs.FirstWarning.WaitAsync(HangBound, Ct);

        redis.Reply = () => Task.FromResult(true);
        _clock.Advance(Interval);

        (await redis.NextAsync(1))[0].Key.Should().Be(ItemsStream);
        await expiry.StopAsync(Ct);
    }

    [Fact]
    public async Task A_server_that_does_not_answer_delays_neither_the_start_nor_the_stop()
    {
        var never = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var redis = new ExpiryRedis("app:") { Reply = () => never.Task };
        await using var provider = Build(redis);
        var expiry = Expiry(provider);

        var start = expiry.StartAsync(Ct);
        start.IsCompletedSuccessfully.Should().BeTrue();
        await redis.NextAsync(1);

        await expiry.StopAsync(Ct).WaitAsync(HangBound, Ct);
        expiry.ExecuteTask!.IsCompleted.Should().BeTrue();
    }

    /// <summary>The stack then writes the streams direct caches read, which keep no expiry.</summary>
    [Fact]
    public async Task With_direct_peer_topics_only_the_router_streams_expire()
    {
        var redis = new ExpiryRedis("app:");
        await using var provider = Build(redis, router => router.UseDirectPeerTopics());
        var expiry = Expiry(provider);
        _ = provider.GetRequiredKeyedService<StackTopics>(RouterServiceCollectionExtensions.StackName).Provider.Create(new TopicKey("items"));

        await expiry.StartAsync(Ct);
        var calls = await redis.NextAsync(1);
        await expiry.StopAsync(Ct);

        calls[0].Key.Should().Be(ItemsStream);
        redis.Pending.Should().Be(0);
    }

    [Fact]
    public async Task A_stack_that_publishes_over_pubsub_expires_nothing()
    {
        var redis = new ExpiryRedis("app:");
        await using var provider = Build(redis, settings: PubSub);
        var expiry = Expiry(provider);

        await expiry.StartAsync(Ct);

        expiry.ExecuteTask.Should().BeNull();
        redis.Pending.Should().Be(0);
        await expiry.StopAsync(Ct);
    }

    [Fact]
    public async Task An_instance_move_over_pubsub_expires_nothing_on_the_source()
    {
        var source = new ExpiryRedis("old:");
        await using var provider = Build(new ExpiryRedis("app:"), router => Move(router, source), [("Router:KeyNamespace", "rse"), .. PubSub]);
        var expiry = Expiry(provider, RouterServiceCollectionExtensions.SourceStackName);

        await expiry.StartAsync(Ct);

        expiry.ExecuteTask.Should().BeNull();
        source.Pending.Should().Be(0);
        await expiry.StopAsync(Ct);
    }

    [Fact]
    public async Task The_source_streams_of_an_instance_move_expire_on_the_source_connector()
    {
        var destination = new ExpiryRedis("app:");
        var source = new ExpiryRedis("old:");
        await using var provider = Build(destination, router => Move(router, source), [("Router:KeyNamespace", "rse")]);
        var expiry = Expiry(provider, RouterServiceCollectionExtensions.SourceStackName);

        await expiry.StartAsync(Ct);
        var calls = await source.NextAsync(1);
        _clock.Advance(Interval);
        await source.NextAsync(1);
        await expiry.StopAsync(Ct);

        calls[0].Should().Be(("old:rse:st:router:items", Lifetime));
        destination.Pending.Should().Be(0);
    }

    [Fact]
    public async Task A_key_that_is_not_a_stream_gets_no_expiry()
    {
        var redis = new ExpiryRedis("app:")
        {
            TypeOf = key => key switch
            {
                ItemsStream => RedisType.Stream,
                "app:rse:st:router:orders@v2" => RedisType.String,
                _ => RedisType.None,
            },
        };
        await using var provider = Build(redis, router => router.Add(new RouterCacheRegistration<Item>
        {
            Name = "orders",
            Group = "g",
            Source = Source(),
            Version = () => "v2",
            PreviousVersion = "v1",
            StandardKeyFormat = OrdersFormat,
            RedisKey = key => OrdersFormat.Format(key, new StandardKeyParts(OrdersFormat.Parts, "v2")),
        }));
        var expiry = Expiry(provider);

        await expiry.StartAsync(Ct);
        var calls = await redis.NextAsync(1);
        await expiry.StopAsync(Ct);

        calls[0].Key.Should().Be(ItemsStream);
        redis.Pending.Should().Be(0);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_stream_key_strategy_of_a_topic_names_the_stream_that_expires(bool perTopic)
    {
        var redis = new ExpiryRedis("app:");
        var keys = new CustomKeys("own:");
        await using var provider = Build(redis, router => router.UseValueSerializers(chain =>
        {
            if (perTopic)
            {
                var topics = new PerTopicOptionsRegistry<RedisStreamsTopicOptions>(new ConfigurationBuilder().Build().GetSection("Router:Broadcast:RedisStreams:Topics"));
                topics.Configure("router:items", options => options.RedisStreamKeyStrategy = keys);
                chain.Services.AddSingleton(topics);
            }
            else
            {
                chain.Services.Configure<RedisStreamsTopicOptions>(options => options.RedisStreamKeyStrategy = keys);
            }
        }));
        var expiry = Expiry(provider);

        await expiry.StartAsync(Ct);
        var calls = await redis.NextAsync(1);
        await expiry.StopAsync(Ct);

        calls[0].Key.Should().Be("app:own:router:items");
        redis.Pending.Should().Be(0);
    }

    /// <summary>A publish to a version no node registers makes its topic on the provider the direct caches share.</summary>
    [Fact]
    public async Task A_router_topic_made_after_the_start_expires_at_the_next_pass_and_a_direct_topic_does_not()
    {
        var redis = new ExpiryRedis("app:");
        // The fake server has no stream support, and a topic that found this out before the pass would have moved to Pub/Sub.
        await using var provider = Build(redis, router => router.UseDirectPeerTopics(), [("Router:Broadcast:RedisStreams:StreamsUnsupported", "Fail")]);
        var expiry = Expiry(provider);
        await expiry.StartAsync(Ct);
        await redis.NextAsync(1);

        var topics = provider.GetRequiredKeyedService<StackTopics>(RouterServiceCollectionExtensions.StackName).Provider;
        _ = topics.Create(RouterTopics.Of(RouterTopics.EventName("orders", "v9")));
        _ = topics.Create(new TopicKey("items"));
        _clock.Advance(Interval);
        var calls = await redis.NextAsync(2);
        await expiry.StopAsync(Ct);

        calls.Select(call => call.Key).Should().BeEquivalentTo(ItemsStream, "app:rse:st:router:orders@v9");
        redis.Pending.Should().Be(0);
    }

    private static void Move(RouterBuilder router, ExpiryRedis source) => router.UseInstanceMove(
        new InstanceMoveOptions { Source = source.Connector, StageSource = new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)), Groups = ["g"], ClockRegressionBound = TimeSpan.Zero },
        moves =>
        {
            moves.UseLibraryKeyPrefix("lib:");
            moves.AddGroup("g").AddCache(new KeyMoveCacheRegistration
            {
                Name = "items",
                Group = "g",
                InPlacePattern = "items:*",
                ParseInPlaceKey = key => key,
                StandardKeyFormat = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib:n", "items"),
            });
        });

    private static RouterStreamExpiry Expiry(ServiceProvider provider, string stack = RouterServiceCollectionExtensions.StackName) =>
        provider.GetRequiredKeyedService<StackServices>(stack).HostedServices.OfType<RouterStreamExpiry>().Single();

    private FakeBackend Source() => new([], _clock);

    private ServiceProvider Build(ExpiryRedis redis, Action<RouterBuilder>? configure = null, (string Key, string Value)[]? settings = null, ILoggerProvider? logs = null)
    {
        var values = new Dictionary<string, string?>
        {
            ["Caching:KeyNamespace"] = "rse",
            ["Caching:DefaultCache"] = KnownCacheProviderNames.Redis,
        };
        foreach (var (key, value) in settings ?? [])
        {
            values[key] = value;
        }

        var configuration = new ConfigurationBuilder().AddInMemoryCollection(values).Build();
        var services = new ServiceCollection().AddSingleton<TimeProvider>(_clock).AddSingleton(redis.Connector);
        services.AddLogging(logging =>
        {
            if (logs is not null)
            {
                logging.AddProvider(logs);
            }
        });
        services.AddCaching(configuration, _ => { });
        services.AddCachingRouter(
            configuration,
            router =>
            {
                router
                    .Add(new RouterCacheRegistration<Item> { Name = "items", Group = "g", Source = Source(), RedisKey = key => key })
                    .UseLibraryWhen(_ => false)
                    .UseEnvelope(new InPlaceEnvelopeProxy())
                    .UseLibrarySettleBound(TimeSpan.FromSeconds(5));
                configure?.Invoke(router);
            },
            "Router");
        return services.BuildServiceProvider();
    }

    /// <summary>A connector with a key prefix over a database that records each expiry it is sent.</summary>
    private sealed class ExpiryRedis
    {
        private readonly Channel<(string Key, TimeSpan? Lifetime)> _calls = Channel.CreateUnbounded<(string, TimeSpan?)>();

        public ExpiryRedis(string prefix)
        {
            var database = Substitute.For<IDatabase>();
            database.KeyExpireAsync(Arg.Any<RedisKey>(), Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>()).Returns(call =>
            {
                var key = call.Arg<RedisKey>().ToString();

                // A new topic probes the server's stream support with a key of its own, which it expires as well.
                if (key.Contains("capability-probe", StringComparison.Ordinal))
                {
                    return Task.FromResult(true);
                }

                _calls.Writer.TryWrite((key, call.Arg<TimeSpan?>()));
                return Reply();
            });
            database.KeyTypeAsync(Arg.Any<RedisKey>(), CommandFlags.DemandMaster).Returns(call => Task.FromResult(TypeOf(call.Arg<RedisKey>().ToString())));
            var multiplexer = Substitute.For<IConnectionMultiplexer>();
            multiplexer.GetDatabase(Arg.Any<int>(), Arg.Any<object?>()).Returns(database);
            Connector = new PrefixingConnector(multiplexer, prefix);
        }

        public IRedisConnector Connector { get; }

        public Func<Task<bool>> Reply { get; set; } = () => Task.FromResult(true);

        public Func<string, RedisType> TypeOf { get; set; } = _ => RedisType.Stream;

        public int Pending => _calls.Reader.Count;

        public async Task<(string Key, TimeSpan? Lifetime)[]> NextAsync(int count)
        {
            var calls = new (string, TimeSpan?)[count];
            for (var index = 0; index < count; index++)
            {
                calls[index] = await _calls.Reader.ReadAsync(Ct).AsTask().WaitAsync(HangBound, Ct);
            }

            return calls;
        }
    }

    private sealed class CustomKeys(string prefix) : IRedisStreamKeyStrategy
    {
        public KeyLayout Layout => KeyLayout.Opaque;

        public RedisKey GetRedisKey(TopicKey topicKey) => prefix + topicKey.Name;
    }

    private sealed class WarningLogs : ILoggerProvider, ILogger
    {
        private readonly TaskCompletionSource<string> _first = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task<string> FirstWarning => _first.Task;

        public ILogger CreateLogger(string categoryName) => categoryName.EndsWith(nameof(RouterStreamExpiry), StringComparison.Ordinal) ? this : Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel == LogLevel.Warning)
            {
                _first.TrySetResult(formatter(state, exception));
            }
        }

        public void Dispose()
        {
        }
    }
}
