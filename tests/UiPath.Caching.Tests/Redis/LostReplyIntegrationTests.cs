using System.Net;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Queue.Config;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Redis;

/// <summary>Writes that ran on the server while their client never got the reply, with the default pipeline: what a second node did in between must stand.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class LostReplyIntegrationTests(RedisContainerFixture fixture) : IAsyncDisposable
{
    private static readonly TimeSpan Ttl = TimeSpan.FromMinutes(5);

    // The client's own timeout runs on real time: short where a test needs it to pass, and otherwise never reached.
    private static readonly TimeSpan ReplyTimesOut = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan ReplyIsAwaited = TimeSpan.FromSeconds(30);

    private readonly ManualTimeProvider _clock = new();
    private readonly string _app = $"lr{Guid.NewGuid():N}"[..10];
    private readonly List<ServiceProvider> _nodes = [];
    private ReplyHoldingProxy? _proxy;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_set_whose_reply_timed_out_does_not_overwrite_a_newer_value()
    {
        var (slow, other) = Caches(ReplyTimesOut);
        await WarmAsync(slow, other);

        _proxy!.HoldReplies();
        var older = slow.SetAsync("key", "older", Ttl, null, Ct).AsTask();
        await UntilAsync(async () => await other.GetAsync<string>("key", policy: null, token: Ct) == "older");
        (await other.SetAsync("key", "newer", Ttl, null, Ct)).Should().BeTrue();

        (await older).Should().BeFalse("the reply never came");
        (await other.GetAsync<string>("key", policy: null, token: Ct)).Should().Be("newer");
    }

    [Fact]
    public async Task A_set_and_a_remove_are_repeated_after_a_lost_connection()
    {
        var (slow, other) = Caches(ReplyIsAwaited);
        await WarmAsync(slow, other);

        _proxy!.HoldReplies();
        var set = slow.SetAsync("key", "value", Ttl, null, Ct).AsTask();
        await UntilAsync(async () => await other.GetAsync<string>("key", policy: null, token: Ct) == "value");
        _proxy.Cut();
        (await set).Should().BeTrue("the second attempt was answered");

        _proxy.HoldReplies();
        var remove = slow.RemoveAsync<string>("key", Ct).AsTask();
        await UntilAsync(async () => await other.GetAsync<string>("key", policy: null, token: Ct) is null);
        _proxy.Cut();
        (await remove).Should().BeTrue("the second attempt was answered");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_set_cache_add_is_not_repeated_so_its_item_is_popped_once(bool connectionLost)
    {
        var (producer, consumer) = Sets(connectionLost ? ReplyIsAwaited : ReplyTimesOut);
        await producer.AddAsync("warm", "x", policy: null, Ct);
        await consumer.AddAsync("warm", "x", policy: null, Ct);

        _proxy!.HoldReplies();
        var add = producer.AddAsync("jobs", "job-1", policy: null, Ct).AsTask();
        await UntilAsync(async () => await consumer.PopAsync<string>("jobs", policy: null, Ct) == "job-1");
        if (connectionLost)
        {
            _proxy.Cut();
        }

        await add;
        (await consumer.PopAsync<string>("jobs", policy: null, Ct)).Should().BeNull("the consumer already took the item");
    }

    [Fact]
    public async Task The_client_refuses_a_command_on_a_disposed_multiplexer_before_it_sends_it()
    {
        SkipUnlessEnabled();
        var multiplexer = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        var database = multiplexer.GetDatabase();
        await multiplexer.DisposeAsync();

        var send = () => database.StringSetAsync($"{_app}:disposed", "value", Ttl);

        var refusal = (await send.Should().ThrowAsync<Exception>()).Which;
        RedisUtils.NeverRan(refusal).Should().BeTrue(refusal.ToString());
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var node in _nodes)
        {
            await node.DisposeAsync();
        }

        if (_proxy is not null)
        {
            await _proxy.DisposeAsync();
        }
    }

    private static async Task WarmAsync(params ICache[] caches)
    {
        foreach (var cache in caches)
        {
            await UntilAsync(async () => await cache.SetAsync("warm", "x", Ttl, null, Ct));
        }
    }

    // Each look is a round trip to Redis, so the loop does not spin.
    private static async Task UntilAsync(Func<Task<bool>> seen)
    {
        var start = RealClock.Instance.GetTimestamp();
        while (!await seen())
        {
            RealClock.Instance.GetElapsedTime(start).Should().BeLessThan(TimeSpan.FromSeconds(30), "the command reaches Redis although its reply is held");
        }
    }

    private void SkipUnlessEnabled() => Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");

    private (ICache Slow, ICache Other) Caches(TimeSpan clientTimeout)
    {
        var (slow, other) = Nodes(clientTimeout);
        return (Cache(slow), Cache(other));

        static ICache Cache(IServiceProvider node) => node.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis);
    }

    private (ISetCache Slow, ISetCache Other) Sets(TimeSpan clientTimeout)
    {
        var (slow, other) = Nodes(clientTimeout);
        return (Set(slow), Set(other));

        static ISetCache Set(IServiceProvider node) => node.GetRequiredService<IQueueCacheFactory>().CreateSetCache(KnownCacheProviderNames.Redis);
    }

    private (ServiceProvider Slow, ServiceProvider Other) Nodes(TimeSpan clientTimeout)
    {
        SkipUnlessEnabled();
        var configuration = ConfigurationOptions.Parse(fixture.ConnectionString);
        var redis = configuration.EndPoints[0] switch
        {
            DnsEndPoint dns => dns,
            IPEndPoint ip => new DnsEndPoint(ip.Address.ToString(), ip.Port),
            var other => throw new NotSupportedException($"{other}"),
        };
        Assert.SkipWhen(configuration.Ssl || fixture.IsCluster, "The proxy fronts one plain endpoint.");
        _proxy = new ReplyHoldingProxy(redis);
        configuration.EndPoints.Clear();
        configuration.EndPoints.Add(IPAddress.Loopback, _proxy.Port);
        configuration.AsyncTimeout = configuration.SyncTimeout = (int)clientTimeout.TotalMilliseconds;
        return (Node(configuration.ToString(includePassword: true)), Node(fixture.ConnectionString));
    }

    // Commands queue while the client reconnects: the repeat follows at once, and failing fast it would race the new connection.
    // The library's clock stands still, so its own request timeout never ends a call.
    private ServiceProvider Node(string connection)
    {
        var node = new ServiceCollection()
            .AddSingleton<TimeProvider>(_clock)
            .AddLogging()
            .AddCaching(b => b.AddRedisConnection(o => (o.ConnectionString, o.FailFastBacklogPolicy) = (connection, false)).AddRedis(_ => { }).AddQueueRedis(), o => o.KeyNamespace = _app)
            .BuildServiceProvider();
        _nodes.Add(node);
        return node;
    }
}
