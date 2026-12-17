using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Negotiation;

namespace UiPath.Caching.Migration.Tests;

// The router's stack refuses EntryMetadataEnabled, so on the library path with no move on it is the node with the option off.
// A windowed frame set raw stands for one that a group left behind. The test pins the documented limit of the four commands.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class RouterOptionOffFrameTests(RedisFixture fixture) : IAsyncLifetime
{
    private const string Skip = "Set RUN_REDIS_INTEGRATION_TESTS=1 (Redis at 127.0.0.1:6379) to run.";
    private static readonly TimeSpan Window = TimeSpan.FromSeconds(60);

    private readonly string _cacheName = $"Of{Guid.NewGuid():N}"[..12];
    private ConnectionMultiplexer? _redis;
    private SignalingTimeProvider _clock = new(DateTimeOffset.UnixEpoch);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync()
    {
        if (fixture.Enabled)
        {
            _redis = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
            _clock = new SignalingTimeProvider(await _redis.GetServer(_redis.GetEndPoints()[0]).TimeAsync());
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_redis is not null)
        {
            await _redis.DisposeAsync();
        }
    }

    [Fact]
    public async Task Through_the_router_the_four_commands_answer_as_on_a_node_with_the_option_off()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await using var provider = Provider();
        var router = provider.GetRequiredService<IRouter>();
        await RouterTestBase.WaitForLibraryAsync(router, Ct);
        router.Mode.Should().Be(RouterMode.Library);
        var cache = router.Get<List<long>>(_cacheName);
        var db = _redis!.GetDatabase();
        var key = (RedisKey)$"n:{_cacheName},c:framed";
        var frame = Redis.EntryFrame.Write(InPlaceEnvelope.Write(new List<long> { 1, 2 }), _clock.GetUtcNow() - TimeSpan.FromSeconds(5), Window, null);
        await db.StringSetAsync(key, frame, Window);
        try
        {
            (await cache.ContainsAsync("framed", Ct)).Should().BeTrue("the command answers from the key, which still has life");
            (await cache.TimeToLiveAsync("framed", Ct)).Should().BeGreaterThan(TimeSpan.FromSeconds(30), "the key's life, not the frame's");
            (await cache.ExpireTimeAsync("framed", Ct)).Should().BeAfter(_clock.GetUtcNow().AddSeconds(30));

            (await cache.GetAsync("framed", Ct)).Should().BeNull("a value read judges the frame, which has expired");
            (await cache.TryAddAsync("framed", [9], TimeSpan.FromMinutes(10), Ct)).Should().BeFalse("an add loses to an expired frame until the key leaves");
            await SettleAsync(cache);

            // The refresh is fire and forget on this stack, so its answer says nothing; the next command on the same connection sees its effect.
            await cache.RefreshAsync("framed", TimeSpan.FromMinutes(10), Ct);
            await SettleAsync(cache);
            (await cache.TimeToLiveAsync("framed", Ct)).Should().BeGreaterThan(TimeSpan.FromMinutes(9), "the refresh set the TTL of the key and read nothing");
            ((byte[]?)await db.StringGetAsync(key)).Should().Equal(frame, "the frame is as it was");

            var filled = await cache.TryFillAsync("framed", [7], TimeSpan.FromMinutes(10), Ct);

            filled.Outcome.Should().Be(FillOutcome.Added, "a fill replaces an expired frame");
            (await cache.GetAsync("framed", Ct)).Should().Equal([7]);
            ((byte[]?)await db.StringGetAsync(key)).Should().Equal(InPlaceEnvelope.Write(new List<long> { 7 }));
        }
        finally
        {
            await SettleAsync(cache);
            await db.KeyDeleteAsync(key);
        }
    }

    [Fact]
    public async Task A_tierless_source_envelope_read_uses_one_get() => await AssertPointReadAsync(frameCapable: false, framed: false, expired: false, ["GET"]);

    [Fact]
    public async Task A_source_envelope_read_with_a_local_tier_uses_the_snapshot() =>
        await AssertPointReadAsync(frameCapable: false, framed: false, expired: false, Snapshot(), localTier: true);

    [Fact]
    public async Task A_tierless_source_envelope_read_checks_the_key_bound_of_a_leftover_windowed_frame() =>
        await AssertPointReadAsync(frameCapable: false, framed: true, expired: false, ["GET", .. Snapshot()], keyShorterThanWindow: true);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_tierless_framed_read_checks_the_deadline_with_one_get(bool expired) => await AssertPointReadAsync(frameCapable: true, framed: true, expired, ["GET"]);

    [Theory]
    [InlineData(FormatNegotiationMode.Auto)]
    [InlineData(FormatNegotiationMode.Force)]
    public async Task A_tierless_frame_configured_cache_reads_unframed_bytes_with_one_get(FormatNegotiationMode frameMode) =>
        await AssertPointReadAsync(frameCapable: true, framed: false, expired: false, ["GET"], frameMode: frameMode);

    private static async Task<string[]> ReadCommandsAsync(StreamReader reader, IDatabase db, RedisKey key)
    {
        var marker = Guid.NewGuid().ToString("N");
        var quotedKey = $"\"{key}\"";
        await db.ExecuteAsync("ECHO", marker).WaitAsync(Ct);
        var commands = new List<(string Client, string Command, bool MatchesKey)>();
        var clients = new HashSet<string>(StringComparer.Ordinal);
        while (await reader.ReadLineAsync(Ct) is { } line)
        {
            if (line.Contains(marker, StringComparison.Ordinal))
            {
                return [.. commands.Where(command => command.MatchesKey || clients.Contains(command.Client)).Select(command => command.Command)];
            }

            var matches = line.Contains(quotedKey, StringComparison.Ordinal);
            var client = line[line.IndexOf('[')..line.IndexOf(']')];
            var command = line.Split('"')[1].ToUpperInvariant();
            if (matches)
            {
                clients.Add(client);
            }

            if (matches || command is "MULTI" or "EXEC")
            {
                commands.Add((client, command, matches));
            }
        }

        throw new EndOfStreamException("Redis closed MONITOR before the end marker.");
    }

    // The snapshot read is one read script on Redis 7 or later, where the provider leaves read scripts on, else a transaction; MONITOR also lists the script's own GET and PTTL.
    // Without a server the test is skipped before it compares anything, so there is nothing to expect.
    private string[] Snapshot() => _redis switch
    {
        null => [],
        var redis when redis.GetServer(redis.GetEndPoints()[0]).Version.Major >= 7 => ["EVAL_RO", "GET", "PTTL"],
        _ => ["MULTI", "GET", "PTTL", "EXEC"],
    };

    private async Task AssertPointReadAsync(
        bool frameCapable,
        bool framed,
        bool expired,
        string[] expected,
        bool localTier = false,
        bool keyShorterThanWindow = false,
        FormatNegotiationMode frameMode = FormatNegotiationMode.Force)
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await using var provider = frameCapable ? FramedProvider(frameMode) : Provider(localTier);
        if (frameCapable)
        {
            var writes = provider.GetRequiredService<IEntryFrameWrites>();
            writes.Configured.Should().BeTrue();
            writes.Allowed.Should().Be(frameMode == FormatNegotiationMode.Force);
        }

        await using var framedRouter = frameCapable ? AttachFramedCache(provider) : null;
        var router = framedRouter ?? provider.GetRequiredService<IRouter>();
        await RouterTestBase.WaitForLibraryAsync(router, Ct);
        var cache = router.Get<List<long>>(_cacheName);
        var key = (RedisKey)$"n:{_cacheName},c:read";
        var db = _redis!.GetDatabase();
        var inner = frameCapable ? JsonSerializer.SerializeToUtf8Bytes(new List<long> { 1, 2 }) : InPlaceEnvelope.Write(new List<long> { 1, 2 });
        var deadline = _clock.GetUtcNow().AddSeconds(expired ? -5 : 5);
        var bytes = framed ? Redis.EntryFrame.Write(inner, deadline, Window, null) : inner;
        var keyLife = keyShorterThanWindow ? Window - TimeSpan.FromSeconds(15) : Window + TimeSpan.FromSeconds(15);
        await db.StringSetAsync(key, bytes, keyLife);
        try
        {
            using var monitor = await StartMonitorAsync();
            using var reader = new StreamReader(monitor.GetStream());
            (await reader.ReadLineAsync(Ct)).Should().Be("+OK");
            var value = await cache.GetAsync("read", Ct);
            var commands = await ReadCommandsAsync(reader, db, key);

            if (expired || keyShorterThanWindow)
            {
                value.Should().BeNull();
            }
            else
            {
                value.Should().Equal([1L, 2L]);
            }

            commands.Should().Equal(expected);
        }
        finally
        {
            await db.KeyDeleteAsync(key);
        }
    }

    private ServiceProvider FramedProvider(FormatNegotiationMode mode) => new ServiceCollection()
        .AddLogging()
        .AddSingleton<TimeProvider>(_clock)
        .AddCaching(builder =>
        {
            builder.AddRedisConnection(options => options.ConnectionString = fixture.ConnectionString);
            builder.AddRedis(options =>
            {
                options.RedisKeyStrategyFactory = PassThroughKeyStrategyFactory.Instance;
                options.EntryMetadataEnabled = true;
                options.FormatNegotiation.Mode = mode;
            });
        })
        .BuildServiceProvider();

    private Router AttachFramedCache(IServiceProvider provider)
    {
        // The in-place registration must keep the source's envelope. Attach a native Redis cache to exercise the other read form.
        var store = provider.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis);
        var source = new InPlaceSource(_redis!, _cacheName);
        var sourceUri = new Uri("urn:test-framed-router");
        var core = new RouterCore(_clock, TestSettings.Of(_ => true, groups: "frame"), NullLogger.Instance);
        var library = new LibraryParts(
            store.AsMigrationCache(),
            provider.GetRequiredService<IRedisConnector>(),
            NullTopicProvider.Instance,
            new CacheEventFactory(Options.Create(new CacheOptions { SourceUri = sourceUri })),
            sourceUri,
            () => TimeSpan.FromSeconds(30),
            Cache: store);
        core.UseLibrary(_ => Task.FromResult(library));
        var cache = new RoutedCache<List<long>>(core, new RouterCacheRegistration<List<long>>
        {
            Name = _cacheName,
            Group = "frame",
            Source = source,
            RedisKey = source.RedisKey,
        });
        var router = new Router(core, [(_cacheName, typeof(List<long>), cache)]);
        router.Start();
        return router;
    }

    private async Task<TcpClient> StartMonitorAsync()
    {
        var options = ConfigurationOptions.Parse(fixture.ConnectionString);
        Assert.SkipWhen(options.Ssl || options.EndPoints.Count != 1, "The command observation uses one plain Redis connection.");
        var (host, port) = options.EndPoints[0] switch
        {
            DnsEndPoint dns => (dns.Host, dns.Port),
            IPEndPoint ip => (ip.Address.ToString(), ip.Port),
            var other => throw new NotSupportedException(other.ToString()),
        };
        var monitor = new TcpClient();
        try
        {
            await monitor.ConnectAsync(host, port, Ct);
            var stream = monitor.GetStream();
            if (!string.IsNullOrEmpty(options.Password))
            {
                var authenticate = options.User is { Length: > 0 } user ? $"AUTH {user} {options.Password}\r\n" : $"AUTH {options.Password}\r\n";
                await stream.WriteAsync(Encoding.UTF8.GetBytes(authenticate), Ct);
                using var authReply = new StreamReader(stream, leaveOpen: true);
                (await authReply.ReadLineAsync(Ct)).Should().Be("+OK");
            }

            await stream.WriteAsync("MONITOR\r\n"u8.ToArray(), Ct);
            return monitor;
        }
        catch
        {
            monitor.Dispose();
            throw;
        }
    }

    /// <summary>Advances the router clock after the pending-write worker registers its timer.</summary>
    private async Task SettleAsync(ICache<List<long>> cache)
    {
        var routed = (IRouterParticipant)cache;
        var pending = routed.PendingKeys();
        if (pending.Count > 0)
        {
            var delay = pending.Max(item => item.Until) - _clock.GetUtcNow();
            await _clock.WaitForTimerAsync(delay, Ct);
            _clock.Advance(delay);
        }

        await routed.WhenPendingSettledAsync().WaitAsync(Ct);
    }

    private ServiceProvider Provider(bool localTier = false)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Caching:KeyNamespace"] = "oftest",
            ["Caching:DefaultCache"] = KnownCacheProviderNames.Redis,
            ["Caching:Connections:Redis:ConnectionString"] = fixture.ConnectionString,
            ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
            ["Caching:Connections:Redis:PlannedMaintenanceEnabled"] = "false",
        }).Build();
        var source = new InPlaceSource(_redis!, _cacheName);
        var services = new ServiceCollection().AddLogging().AddSingleton<TimeProvider>(_clock);
        services.AddCaching(configuration, builder => builder.AddRedisConnection());
        services.AddCachingRouter(configuration, router =>
        {
            router.UseLibraryWhen(_ => true);
            router.UseEnvelope(new InPlaceEnvelopeProxy());
            router.Add(new RouterCacheRegistration<List<long>>
            {
                Name = _cacheName,
                Group = "ofg",
                Source = source,
                RedisKey = source.RedisKey,
                LocalCap = localTier ? TimeSpan.FromSeconds(30) : TimeSpan.Zero,
            });
        });
        var provider = services.BuildServiceProvider();
        _ = provider.GetRequiredService<IRouter>();
        return provider;
    }
}
