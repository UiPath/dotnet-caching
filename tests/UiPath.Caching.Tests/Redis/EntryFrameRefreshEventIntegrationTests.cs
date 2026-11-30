using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Locking;
using UiPath.Caching.Policies;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Redis;

// Two layered nodes on one Redis and one bus. A refresh event drops a peer's copy, and the peer reads Redis again, so what Redis refused
// is never held past the key's own end. Redis counts a TTL on real time while the nodes count on manual clocks, so time passes by moving the
// clocks and cutting the key's TTL by the same amount. Node a's layer runs 2 seconds ahead of the rest.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class EntryFrameRefreshEventIntegrationTests(RedisContainerFixture fixture) : IAsyncDisposable
{
    private static readonly TimeSpan Life = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan Window = FrameWriteRig.Window;
    private static readonly TimeSpan Ahead = TimeSpan.FromSeconds(2);
    private static readonly byte[] Json = "\"v\""u8.ToArray();

    private readonly FrameWriteRig _rig = new(fixture);
    private readonly Bus _bus = new();
    private readonly List<IDisposable> _peers = [];

    public enum Failure
    {
        ServerRefusesTheScript,
        InsideThePause,
        TimeoutWhoseScriptDidNotRun,
        NoscriptOnAFireAndForgetSend,
        TimeoutWhoseScriptRan,
    }

    public static TheoryData<bool, bool, bool> Modes
    {
        get
        {
            var data = new TheoryData<bool, bool, bool>();
            foreach (var scripts in new[] { false, true })
            {
                foreach (var awaited in new[] { true, false })
                {
                    foreach (var metadata in new[] { true, false })
                    {
                        data.Add(scripts, awaited, metadata);
                    }
                }
            }

            return data;
        }
    }

    public static TheoryData<bool, bool, bool, bool> StoredModes
    {
        get
        {
            var data = new TheoryData<bool, bool, bool, bool>();
            foreach (var validators in new[] { false, true })
            {
                foreach (var scripts in new[] { false, true })
                {
                    foreach (var awaited in new[] { true, false })
                    {
                        foreach (var metadata in new[] { true, false })
                        {
                            data.Add(validators, scripts, awaited, metadata);
                        }
                    }
                }
            }

            return data;
        }
    }

    public static TheoryData<Failure> Failures => [.. Enum.GetValues<Failure>()];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask DisposeAsync()
    {
        foreach (var peer in _peers)
        {
            peer.Dispose();
        }

        await _rig.DisposeAsync();
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task A_peer_holds_no_renewed_copy_of_a_frame_that_Redis_refused_to_refresh(bool scripts, bool awaited, bool metadata)
    {
        var (a, b, key, raw) = await SetUpAsync(scripts, awaited, metadata);
        await StoreAsync(raw, Frame(_rig.Manual.GetUtcNow() + Life), Life + Window);
        (await b.Cache.GetAsync<string>(key, null, Ct)).Should().Be("v");
        b.Holds(key).Should().BeTrue("b adopted the frame");
        await PassAsync(raw, TimeSpan.FromSeconds(9));
        a.Redis.Redis.BeforeRefreshSend = async () =>
        {
            a.Redis.Redis.BeforeRefreshSend = null;
            b.Holds(key).Should().BeFalse("the event reached b at second 9, before the script was sent");
            await PassAsync(raw, TimeSpan.FromSeconds(2));
        };

        var refreshed = await a.Cache.RefreshAsync<string>(key, TimeSpan.FromHours(1), null, Ct);
        await a.Redis.Settle();

        refreshed.Should().BeFalse();
        b.Holds(key).Should().BeFalse("nothing renewed the copy");
        (await b.Cache.GetAsync<string>(key, null, Ct)).Should().BeNull("the frame ended at second 10");
        (await b.Cache.GetCacheEntryAsync<string>(key, null, Ct)).Found.Should().BeFalse();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_stale_read_after_a_refused_refresh_is_confirmed_and_flagged(bool entryForm)
    {
        var staleReads = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeDistributedMaxStaleAge = Window, FailSafeAllowStaleReads = true };
        var (a, b, key, raw) = await SetUpAsync(scripts: false, awaited: true, metadataOfB: true);
        await StoreAsync(raw, Frame(_rig.Manual.GetUtcNow() + Life), Life + Window);
        (await b.Cache.GetAsync<string>(key, null, Ct)).Should().Be("v");
        await PassAsync(raw, TimeSpan.FromSeconds(9));
        a.Redis.Redis.BeforeRefreshSend = async () =>
        {
            a.Redis.Redis.BeforeRefreshSend = null;
            await PassAsync(raw, TimeSpan.FromSeconds(2));
        };
        (await a.Cache.RefreshAsync<string>(key, TimeSpan.FromHours(1), null, Ct)).Should().BeFalse();
        await a.Redis.Settle();
        _rig.Log.Take();

        if (entryForm)
        {
            var entry = await b.Cache.GetCacheEntryAsync<string>(key, staleReads, Ct);
            entry.Value.Should().Be("v");
            entry.IsStale.Should().BeTrue("after second 10 the value comes back only as a stale read");
        }
        else
        {
            (await b.Cache.GetAsync<string>(key, staleReads, Ct)).Should().Be("v");
        }

        _rig.Log.Take().Should().Contain(c => c.Command == "EXEC" && c.Flags.HasFlag(CommandFlags.DemandMaster), "the copy passed the confirm read on the master");
        (await b.Cache.GetAsync<string>(key, null, Ct)).Should().BeNull("a read without the option is a miss");
        b.Holds(key).Should().BeFalse();
    }

    [Theory]
    [MemberData(nameof(StoredModes))]
    public async Task After_a_refresh_that_landed_a_peer_reads_the_new_expiration_from_Redis(bool validators, bool scripts, bool awaited, bool metadata)
    {
        var (a, b, key, raw) = await SetUpAsync(scripts, awaited, metadata);
        var stored = validators ? EntryFrame.Write(Json, DateTimeOffset.MaxValue, TimeSpan.Zero, EntryValidators.From("tag", null)) : Json;
        await StoreAsync(raw, stored, TimeSpan.FromSeconds(70));
        (await b.Cache.GetAsync<string>(key, null, Ct)).Should().Be("v");
        await PassAsync(raw, TimeSpan.FromSeconds(9));

        var refreshed = await a.Cache.RefreshAsync<string>(key, TimeSpan.FromHours(1), null, Ct);
        await a.Redis.Settle();

        refreshed.Should().Be(awaited, "the script landed");
        b.Holds(key).Should().BeFalse("the event drops the copy and renews nothing");
        _rig.Log.Take();
        (await b.Cache.GetAsync<string>(key, null, Ct)).Should().Be("v");
        _rig.Log.Take().Should().NotBeEmpty("b read Redis for the new expiration");
        b.Holds(key).Should().BeTrue();
        var ttl = (await _rig.Db.KeyTimeToLiveAsync(raw))!.Value;
        ttl.Should().BeGreaterThan(TimeSpan.FromMinutes(59), "the new TTL is the hour of the refresh, counted from Redis");
    }

    [Theory]
    [MemberData(nameof(Failures))]
    public async Task After_a_refresh_that_failed_no_node_holds_the_value_past_its_stored_deadline(Failure failure)
    {
        var awaited = failure != Failure.NoscriptOnAFireAndForgetSend;
        var (a, b, key, raw) = await SetUpAsync(false, awaited, true, failure == Failure.ServerRefusesTheScript || failure == Failure.InsideThePause ? "-@scripting" : null);
        var ran = failure == Failure.TimeoutWhoseScriptRan;
        await StoreAsync(raw, ran ? Json : Frame(_rig.Manual.GetUtcNow() + Life), ran ? Life : Life + Window);
        (await b.Cache.GetAsync<string>(key, null, Ct)).Should().Be("v");
        (await a.Cache.GetAsync<string>(key, null, Ct)).Should().Be("v");
        await PassAsync(raw, TimeSpan.FromSeconds(9));
        switch (failure)
        {
            case Failure.InsideThePause:
                (await a.Cache.RefreshAsync<string>(key, TimeSpan.FromHours(1), null, Ct)).Should().BeFalse();
                break;
            case Failure.TimeoutWhoseScriptDidNotRun:
                a.Redis.Redis.BeforeRefreshSend = () => throw new TimeoutException("injected");
                break;
            case Failure.NoscriptOnAFireAndForgetSend:
                (await a.Cache.RefreshAsync<string>(key, TimeSpan.FromSeconds(30), null, Ct)).Should().BeFalse("this refresh primes the script");
                foreach (var server in RedisTestKeys.Primaries(_rig.Db.Multiplexer))
                {
                    await server.ScriptFlushAsync();
                }

                break;
            case Failure.TimeoutWhoseScriptRan:
                _rig.Pipelines.AfterWrite = () => throw new TimeoutException("injected");
                break;
        }

        (await a.Cache.RefreshAsync<string>(key, TimeSpan.FromHours(1), null, Ct)).Should().BeFalse();
        await a.Redis.Settle();

        a.Holds(key).Should().BeFalse("no node keeps a copy under the requested expiration");
        b.Holds(key).Should().BeFalse();
        if (ran)
        {
            // The unknown outcome: the script may have run, so the next read takes what Redis holds.
            (await b.Cache.GetAsync<string>(key, null, Ct)).Should().Be("v");
            b.Holds(key).Should().BeTrue();
            return;
        }

        await PassAsync(raw, TimeSpan.FromSeconds(2));
        (await b.Cache.GetAsync<string>(key, null, Ct)).Should().BeNull("every read after second 10 is a miss");
        (await a.Cache.GetAsync<string>(key, null, Ct)).Should().BeNull();
    }

    private static byte[] Frame(DateTimeOffset expiration) => EntryFrame.Write(Json, expiration, Window, null);

    /// <summary>Moves every clock by <paramref name="by"/> and cuts the key's TTL by as much.</summary>
    private async Task PassAsync(RedisKey raw, TimeSpan by)
    {
        var left = await _rig.Db.KeyTimeToLiveAsync(raw);
        _rig.Manual.Advance(by);
        _bus.Skewed.Advance(by);
        await _rig.Db.KeyExpireAsync(raw, left!.Value - by);
    }

    private Task<bool> StoreAsync(RedisKey raw, byte[] bytes, TimeSpan ttl) => _rig.Db.StringSetAsync(raw, bytes, ttl);

    private async Task<(Peer A, Peer B, CacheKey Key, RedisKey Raw)> SetUpAsync(bool scripts, bool awaited, bool metadataOfB, string? userRules = null)
    {
        var seeder = await _rig.NodeAsync(o => o.ReadScriptsEnabled = scripts);
        void ConfigureA(RedisCacheOptions o)
        {
            o.ReadScriptsEnabled = scripts;
            o.AwaitRefresh = awaited;
        }

        var nodeA = await _rig.NodeAsync(ConfigureA, user: userRules is null ? null : _ => userRules);
        var nodeB = await _rig.NodeAsync(o => o.ReadScriptsEnabled = scripts, metadata: metadataOfB);
        var id = Guid.NewGuid().ToString("N");
        CacheKey key = $"e:{id}";
        (await seeder.Cache.SetAsync(key, "seed", TimeSpan.FromMinutes(5), Ct)).Should().BeTrue();
        var raw = _rig.Raw(id);
        var a = _bus.Add("a", nodeA, _rig);
        var b = _bus.Add("b", nodeB, _rig);
        _peers.Add(a);
        _peers.Add(b);
        return (a, b, key, raw);
    }

    internal sealed class Peer : IDisposable
    {
        public Peer(string name, FrameWriteRig.Node redis, TimeProvider clock, Bus bus, ICachingTelemetryProvider? telemetry)
        {
            Redis = new PeerRedis(redis);
            var options = new InMemoryRedisCacheOptions { LocalMaxExpiration = TimeSpan.FromHours(1), CacheNullValues = true };
            var cacheOptions = new CacheOptions { AppShortName = "test", ConnectionMonitorEnabled = true, SourceUri = new Uri($"urn:node:{name}") };
            var events = new CacheEventFactory(Options.Create(cacheOptions));
            var tokens = new ChangeTokenFactory<byte[]>(Options.Create(cacheOptions), new SystemJsonByteSerializerProxy(), NullLoggerFactory.Instance, Substitute.For<ICachingTelemetryProvider>());
            Topic = new PeerTopic(this, bus);
            var provider = Substitute.For<ITopicProvider>();
            provider.Enabled.Returns(true);
            provider.Create(Arg.Any<TopicKey>()).Returns(Topic);
            var topics = Substitute.For<ITopicFactory>();
            topics.Get(Arg.Any<string?>()).Returns(provider);
            Cache = new MultilayerCache(
                KnownCacheProviderNames.InMemoryRedis,
                redis.Redis,
                new Memory(this, clock),
                tokens,
                topics,
                events,
                telemetry ?? NullTelemetryProvider.Instance,
                options,
                options,
                cacheOptions,
                NullDistributedLock.Instance,
                ((CacheFactory)redis.Factory).PolicyFactory!,
                clock,
                NullLogger.Instance);
        }

        public PeerRedis Redis { get; }

        public MultilayerCache Cache { get; }

        public KeyedSubject<ICacheEvent> Subject { get; } = new(NullLogger.Instance);

        public IMemoryCache? Local { get; set; }

        private PeerTopic Topic { get; }

        public bool Holds(CacheKey key) => Local is { } local && local.TryGetValue(key.ToString(), out _);

        public void Dispose()
        {
            Cache.Dispose();
            Subject.Dispose();
        }

        private sealed class Memory(Peer peer, TimeProvider clock) : IMemoryCacheFactory
        {
            private readonly MemoryCacheFactory _inner = new(clock, NullLoggerFactory.Instance);

            public IMemoryCache Get(IMemoryCacheOptions memoryOptions) => peer.Local = _inner.Get(memoryOptions);
        }
    }

    internal sealed class PeerRedis(FrameWriteRig.Node node)
    {
        public RedisCache Redis => node.Redis;

        /// <summary>A command on the node's connection comes after a fire-and-forget refresh of it, so its reply says that the refresh has run.</summary>
        public Task<TimeSpan> Settle() => node.Connector.Database.PingAsync(CommandFlags.DemandMaster);
    }

    internal sealed class Bus
    {
        private readonly List<Peer> _peers = [];
        private readonly CacheEventFormatter _formatter = new();

        /// <summary>The clock of the layer of node a: 2 seconds ahead of the others.</summary>
        public ManualTimeProvider Skewed { get; private set; } = null!;

        public Peer Add(string name, FrameWriteRig.Node redis, FrameWriteRig rig, ICachingTelemetryProvider? telemetry = null)
        {
            Skewed ??= new ManualTimeProvider(rig.Manual.GetUtcNow() + Ahead);
            var peer = new Peer(name, redis, name == "a" ? Skewed : rig.Clock, this, telemetry);
            _peers.Add(peer);
            return peer;
        }

        public ValueTask<bool> PublishAsync(ICacheEvent @event)
        {
            foreach (var peer in _peers.ToArray())
            {
                peer.Subject.OnNext(_formatter.Decode(_formatter.Encode(@event))!);
            }

            return new ValueTask<bool>(true);
        }
    }

    private sealed class PeerTopic(Peer peer, Bus bus) : ITopic<ICacheEvent>
    {
        public TopicKey TopicKey { get; } = new("topic");

        public EventHandler? OnDisposed { get; set; }

        public IDisposable Subscribe(IObserver<ICacheEvent> observer) => peer.Subject.Subscribe(observer);

        public ValueTask<bool> PublishAsync(ICacheEvent @event, CancellationToken token = default) => bus.PublishAsync(@event);

        public void Dispose()
        {
        }
    }
}
