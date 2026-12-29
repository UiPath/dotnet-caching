using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Policies;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Broadcast;

namespace UiPath.Caching.Tests.Redis;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class HashReplaceIntegrationTests(RedisContainerFixture fixture) : IDisposable
{
    private readonly ManualTimeProvider _time = new(fixture.TimeOrigin);
    private readonly RedisTestSignals _signals = new();
    private readonly string _app = $"hr{Guid.NewGuid():N}"[..10];
    private readonly List<ServiceProvider> _nodes = [];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_merge_keeps_the_other_fields_on_the_writer_and_the_peer()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var writer = Hashes("a");
        var peer = Hashes("b");
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        (await writer.SetAsync<string>(key, new Dictionary<string, string?> { ["a"] = "1", ["b"] = "2" }, Ct)).Should().BeTrue();
        (await peer.GetAsync<string>(key, Ct)).Should().HaveCount(2);

        (await writer.SetAsync<string>(key, new Dictionary<string, string?> { ["a"] = "9" }, new HashCacheEntryOptions(SetOption: HashCacheSetOption.HashReplace), Ct)).Should().BeTrue();

        (await writer.GetAsync<string>(key, Ct)).Should().BeEquivalentTo(new Dictionary<string, string?> { ["a"] = "9", ["b"] = "2" });
        await EventuallyAsync(async () => (await peer.GetAsync<string>(key, Ct)).TryGetValue("a", out var seen) && seen == "9");

        (await peer.GetAsync<string>(key, Ct)).Should().BeEquivalentTo(new Dictionary<string, string?> { ["a"] = "9", ["b"] = "2" });
    }

    [Fact]
    public async Task A_merge_on_a_node_that_holds_nothing_reads_the_whole_hash_next()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var first = Hashes("a");
        var second = Hashes("b");
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        (await first.SetAsync<string>(key, new Dictionary<string, string?> { ["a"] = "1", ["b"] = "2" }, Ct)).Should().BeTrue();

        (await second.SetAsync<string>(key, new Dictionary<string, string?> { ["a"] = "9" }, new HashCacheEntryOptions(SetOption: HashCacheSetOption.HashReplace), Ct)).Should().BeTrue();

        (await second.GetAsync<string>(key, Ct)).Should().BeEquivalentTo(new Dictionary<string, string?> { ["a"] = "9", ["b"] = "2" });
    }

    [Fact]
    public async Task Removing_a_hash_that_is_not_there_answers_true()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");

        var hashes = Hashes("a");
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";

        (await hashes.RemoveAsync<string>(key, Ct)).Should().BeTrue();
        (await hashes.RemoveManyAsync<string>([key], Ct)).Should().BeEmpty();
    }

    [Fact]
    public async Task A_write_past_its_deadline_tells_the_peers_when_Redis_no_longer_has_the_hash()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var writer = Hashes("a");
        var peer = Hashes("b");
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        var values = new Dictionary<string, string?> { ["a"] = "1" };
        (await peer.SetAsync<string>(key, values, Ct)).Should().BeTrue();
        await RemoveFromRedisAsync(key);
        (await peer.GetAsync<string>(key, Ct)).Should().HaveCount(1, "the peer answers from its own copy");

        (await writer.SetAsync<string>(key, values, new HashCacheEntryOptions(ExpireTime: _time.GetUtcNow().AddMinutes(-1)), Ct)).Should().BeTrue();

        await EventuallyAsync(async () => (await peer.GetAsync<string>(key, Ct)).Count == 0);
    }

    [Fact]
    public async Task TryGet_tells_the_hash_from_none_and_from_a_key_that_is_no_hash()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var writer = Hashes("a");
        var reader = Hashes("b");
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        (await reader.TryGetAsync<string>(key, Ct)).Outcome.Should().Be(SnapshotOutcome.Absent);
        (await writer.SetAsync<string>(key, new Dictionary<string, string?> { ["a"] = "1" }, TimeSpan.FromMinutes(5), Ct)).Should().BeTrue();

        var read = await reader.TryGetAsync<string>(key, Ct);

        read.Outcome.Should().Be(SnapshotOutcome.Found);
        read.Entry!.Value.Should().BeEquivalentTo(new Dictionary<string, string?> { ["a"] = "1" });
        read.Entry.Expiration.Should().BeBefore(DateTimeOffset.MaxValue);
        await using var redis = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        var other = (CacheKey)$"it-{Guid.NewGuid():N}";
        await foreach (var found in RedisTestKeys.KeysAsync(redis, $"*{key.Name}"))
        {
            await redis.GetDatabase().StringSetAsync(found.ToString().Replace(key.Name, other.Name, StringComparison.Ordinal), "v", TimeSpan.FromMinutes(5));
        }

        (await reader.TryGetAsync<string>(other, Ct)).Outcome.Should().Be(SnapshotOutcome.Failed, "the server refused the read");
    }

    [Fact]
    public async Task RemoveFields_removes_only_those_fields_and_the_peer_drops_its_copy()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var writer = Hashes("a");
        var peer = Hashes("b");
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        (await writer.SetAsync<string>(key, new Dictionary<string, string?> { ["a"] = "1", ["b"] = "2", ["c"] = "3" }, Ct)).Should().BeTrue();
        (await peer.GetAsync<string>(key, Ct)).Should().HaveCount(3);

        (await writer.RemoveFieldsAsync<string>(key, ["b"], Ct)).Should().BeTrue();

        (await writer.GetAsync<string>(key, Ct)).Should().BeEquivalentTo(new Dictionary<string, string?> { ["a"] = "1", ["c"] = "3" });
        await EventuallyAsync(async () => (await peer.GetAsync<string>(key, Ct)).Count == 2);

        (await peer.GetAsync<string>(key, Ct)).Should().BeEquivalentTo(new Dictionary<string, string?> { ["a"] = "1", ["c"] = "3" });
    }

    [Fact]
    public async Task Removing_every_field_removes_the_hash_and_a_long_list_goes_in_batches()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        var fields = Enumerable.Range(0, 1050).Select(i => $"f{i}").ToArray();
        (await cache.SetAsync<string>(key, fields.ToDictionary(f => f, f => (string?)f), Ct)).Should().BeTrue();

        (await cache.RemoveFieldsAsync<string>(key, fields, Ct)).Should().BeTrue();

        (await cache.ContainsAsync<string>(key, Ct)).Should().BeFalse();
        (await cache.GetAsync<string>(key, Ct)).Should().BeEmpty();
    }

    [Fact]
    public async Task A_hash_of_many_fields_is_written_replaced_merged_and_read_back_whole()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        var many = Enumerable.Range(0, 5000).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");
        var ttl = TimeSpan.FromMinutes(10);

        (await cache.SetAsync<string>(key, many, ttl, Ct)).Should().BeTrue();
        (await cache.GetAsync<string>(key, Ct)).Should().HaveCount(5000);
        (await cache.GetAsync<string>(key, ["f4999", "f0", "f2500"], Ct)).Should().BeEquivalentTo(new Dictionary<string, string?> { ["f4999"] = "v4999", ["f0"] = "v0", ["f2500"] = "v2500" });
        (await cache.GetCacheEntryAsync<string>(key, Ct)).Expiration.Should().BeCloseTo(_time.GetUtcNow() + ttl, TimeSpan.FromSeconds(30));

        var smaller = Enumerable.Range(0, 3000).ToDictionary(i => $"g{i}", i => (string?)$"w{i}");
        (await cache.SetAsync<string>(key, smaller, ttl, Ct)).Should().BeTrue();
        var replaced = await cache.GetAsync<string>(key, Ct);
        replaced.Should().HaveCount(3000, "a replacement leaves none of the old fields");
        replaced.Keys.Should().OnlyContain(k => k.StartsWith('g'));

        var merge = Enumerable.Range(0, 2500).ToDictionary(i => $"m{i}", i => (string?)$"x{i}");
        (await cache.SetAsync<string>(key, merge, new HashCacheEntryOptions(TimeToLive: ttl, SetOption: HashCacheSetOption.HashReplace), Ct)).Should().BeTrue();
        (await cache.GetAsync<string>(key, Ct)).Should().HaveCount(5500);
    }

    [Fact]
    public async Task A_replacement_in_chunks_of_a_hash_with_no_expiry_lands_with_no_expiry()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        var many = Enumerable.Range(0, 1000).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");

        (await cache.SetAsync<string>(key, many, DateTimeOffset.MaxValue, Ct)).Should().BeTrue();

        (await cache.GetAsync<string>(key, Ct)).Should().HaveCount(1000);
        (await cache.TimeToLiveAsync<string>(key, Ct)).Should().BeNull("the staging key's orphan lifetime must not reach the key");
    }

    [Theory]
    [InlineData(HashCacheSetOption.HashReplace)]
    [InlineData(HashCacheSetOption.KeyReplace)]
    public async Task A_chunked_write_whose_deadline_passes_midway_leaves_no_hash_without_an_expiry(HashCacheSetOption setOption)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 50);
        _time.Advance(TimeSpan.FromMinutes(1));
        var chunks = 0;
        _signals.TransactionQueued = () =>
        {
            chunks++;
            _time.Advance(TimeSpan.FromMilliseconds(3));
        };
        var run = Guid.NewGuid().ToString("N");
        var fields = Enumerable.Range(0, 2000).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");
        for (var round = 0; round < 20; round++)
        {
            var deadline = _time.GetUtcNow().AddMilliseconds(2);
            await cache.SetAsync<string>($"it-{run}-{round}", fields, new HashCacheEntryOptions(ExpireTime: deadline, SetOption: setOption), Ct);
        }

        chunks.Should().BeGreaterThan(0);
        await using var redis = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        await foreach (var key in RedisTestKeys.KeysAsync(redis, $"*{run}*"))
        {
            // A null TTL also answers a key that expired after the scan listed it; only one still there without a TTL is the defect.
            var ttl = await redis.GetDatabase().KeyTimeToLiveAsync(key);
            (ttl is not null || !await redis.GetDatabase().KeyExistsAsync(key)).Should().BeTrue("{0} must expire or be gone", key);
        }
    }

    [Fact]
    public async Task A_replacement_whose_staging_key_is_gone_before_the_rename_leaves_the_old_hash_and_its_expiry()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        var old = Enumerable.Range(0, 300).ToDictionary(i => $"o{i}", i => (string?)$"v{i}");
        (await cache.SetAsync<string>(key, old, TimeSpan.FromMinutes(10), Ct)).Should().BeTrue();
        ((UiPath.Caching.Redis.RedisHashCache)cache).OnStaged = static (database, staging) => database.KeyDeleteAsync(staging);

        (await cache.SetAsync<string>(key, Enumerable.Range(0, 300).ToDictionary(i => $"n{i}", i => (string?)$"w{i}"), DateTimeOffset.MaxValue, Ct)).Should().BeFalse();
        ((UiPath.Caching.Redis.RedisHashCache)cache).OnStaged = null;
        (await cache.GetAsync<string>(key, Ct)).Keys.Should().OnlyContain(k => k.StartsWith('o'));
        (await cache.TimeToLiveAsync<string>(key, Ct)).Should().NotBeNull("a missing staging key must abort the PERSIST too");
    }

    [Fact]
    public async Task The_redis_hash_cache_serves_the_span_members_by_the_key_s_text()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var name = $"it-{Guid.NewGuid():N}";
        var fields = new Dictionary<string, string?> { ["f"] = "v", ["g"] = "w" };
        var expires = _time.GetUtcNow().AddMinutes(10);

        (await cache.SetAsync<string>($"{name}", fields, null, Ct)).Should().BeTrue();
        (await cache.SetAsync<string>($"{name}", fields, TimeSpan.FromMinutes(10), null, Ct)).Should().BeTrue();
        (await cache.SetAsync<string>($"{name}", fields, expires, null, Ct)).Should().BeTrue();
        (await cache.SetAsync<string>($"{name}", fields, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(10)), null, Ct)).Should().BeTrue();
        (await cache.ContainsAsync<string>($"{name}", Ct)).Should().BeTrue();
        (await cache.GetItemAsync<string>($"{name}", "f", null, Ct)).Should().Be("v");
        (await cache.GetAsync<string>($"{name}", null, Ct)).Should().BeEquivalentTo(fields);
        (await cache.GetCacheEntryAsync<string>($"{name}", null, Ct)).Value.Should().BeEquivalentTo(fields);
        (await cache.GetOrAddAsync<string>($"{name}", _ => Task.FromResult<IDictionary<string, string?>>(new Dictionary<string, string?>()), null, Ct)).Should().BeEquivalentTo(fields);
        (await cache.GetOrAddAsync<string>($"{name}", _ => Task.FromResult<IDictionary<string, string?>>(new Dictionary<string, string?>()), TimeSpan.FromMinutes(10), null, Ct)).Should().BeEquivalentTo(fields);
        (await cache.GetOrAddAsync<string>($"{name}", _ => Task.FromResult<IDictionary<string, string?>>(new Dictionary<string, string?>()), expires, null, Ct)).Should().BeEquivalentTo(fields);
        (await cache.GetOrAddAsync<string>($"{name}", _ => Task.FromResult<IDictionary<string, string?>>(new Dictionary<string, string?>()), expires, HashCacheSetOption.KeyReplace, null, Ct)).Should().BeEquivalentTo(fields);
        (await cache.RemoveManyAsync<string>([name], Ct)).Should().BeEmpty();
        (await cache.ContainsAsync<string>(name, Ct)).Should().BeFalse();
    }

    [Fact]
    public async Task A_hash_beyond_the_paging_threshold_is_read_by_pages()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 50);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        var many = Enumerable.Range(0, 2000).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");
        (await cache.SetAsync<string>(key, many, TimeSpan.FromMinutes(10), Ct)).Should().BeTrue();

        var entry = await cache.GetCacheEntryAsync<string>(key, Ct);

        entry.Value.Should().BeEquivalentTo(many);
        entry.Expiration.Should().BeAfter(_time.GetUtcNow());
        (await cache.GetAsync<string>(key, Ct)).Should().BeEquivalentTo(many);
    }

    [Fact]
    public async Task A_counted_merge_whose_first_reply_is_dropped_is_sent_again_by_the_retry()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var pipelines = new DropsOneWriteReply();
        var cache = DirectHashes(pipelines);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        var limits = new PeerFieldLimits(8, 1024);
        var first = await cache.SetVersionedAsync(key, new Dictionary<string, string?> { ["a"] = "1" }, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(10)), null, limits, Ct);

        pipelines.Armed = true;
        var merged = await cache.SetVersionedAsync(key, new Dictionary<string, string?> { ["b"] = "2" }, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(10), SetOption: HashCacheSetOption.HashReplace), null, limits, Ct);

        pipelines.Dropped.Should().Be(1);
        merged.Written.Should().BeTrue();
        merged.Version.Should().Be(first.Version + 2, "the first EXEC applied and its reply was dropped, so the retry sent the merge again and counted it again");
        (await cache.GetAsync<string>(key, Ct)).Should().BeEquivalentTo(new Dictionary<string, string?> { ["a"] = "1", ["b"] = "2" });
        (await cache.TimeToLiveAsync<string>(key, Ct)).Should().BeGreaterThan(TimeSpan.FromMinutes(9));
    }

    public void Dispose()
    {
        foreach (var node in _nodes)
        {
            node.Dispose();
        }

        GC.SuppressFinalize(this);
    }

    private async Task RemoveFromRedisAsync(CacheKey key)
    {
        await using var redis = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        var removed = 0;
        await foreach (var found in RedisTestKeys.KeysAsync(redis, $"*{key.Name}"))
        {
            (await redis.GetDatabase().KeyDeleteAsync(found)).Should().BeTrue();
            removed++;
        }

        removed.Should().BePositive();
    }

    private Task<bool> EventuallyAsync(Func<Task<bool>> condition) => _signals.UntilAsync(condition, Ct);

    /// <summary>A hash cache on the fixture's server whose write pipeline comes from <paramref name="pipelines"/>.</summary>
    private RedisHashCache DirectHashes(IResiliencePipelineProvider pipelines)
    {
        var provider = new ServiceCollection().AddSingleton<TimeProvider>(_time)
            .AddCaching(b => b.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString), o => o.KeyNamespace = _app)
            .BuildServiceProvider();
        _nodes.Add(provider);
        return new RedisHashCache(
            provider.GetRequiredService<IRedisConnector>(),
            new SystemJsonByteSerializerProxy(),
            pipelines,
            NullTelemetryProvider.Instance,
            new RedisCacheOptions(),
            new CacheOptions { KeyNamespace = _app },
            new DefaultCachePolicyFactory(null, null),
            _time,
            NullLogger<RedisHashCache>.Instance);
    }

    private IHashCache Hashes(string source, int fieldBatch = 1000)
    {
        var provider = new ServiceCollection().AddSingleton<TimeProvider>(_time)
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString);
                    b.AddRedis(o => o.HashFieldBatchSize = fieldBatch);
                    b.AddBroadcast();
                    b.AddInMemoryRedis(o => o.LocalMaxExpiration = TimeSpan.FromMinutes(1));
                },
                o =>
                {
                    o.KeyNamespace = _app;
                    o.SourceUri = new Uri($"urn:{source}-{_app}");
                })
            .ObserveRedisSignals(_signals)
            .SubscribeBroadcastAtOnce()
            .BuildServiceProvider();
        _nodes.Add(provider);
        StreamsReady.Await(provider);
        provider.Listen();
        return provider.GetRequiredService<ICacheFactory>().CreateHashCache(fieldBatch == 1000 ? KnownCacheProviderNames.InMemoryRedis : KnownCacheProviderNames.Redis);
    }

    /// <summary>Once armed, runs the next write, drops its reply and runs it again, as a retry after a reply lost on the wire.</summary>
    private sealed class DropsOneWriteReply : IResiliencePipelineProvider
    {
        private readonly Writes _writes;

        public DropsOneWriteReply() => _writes = new Writes(this);

        public bool Armed { get; set; }

        public int Dropped { get; private set; }

        public IResiliencePipeline Get(string? name) => name == ResiliencePipelineNames.Write ? _writes : EmptyResiliencePipeline.Instance;

        private sealed class Writes(DropsOneWriteReply owner) : IResiliencePipeline
        {
            public async ValueTask<TResult> ExecuteAsync<TResult>(Func<CancellationToken, ValueTask<TResult>> callback, TResult defaultValue, CancellationToken cancellationToken = default)
            {
                if (owner.Armed)
                {
                    owner.Armed = false;
                    owner.Dropped++;
                    _ = await callback(cancellationToken).ConfigureAwait(false);
                }

                return await callback(cancellationToken).ConfigureAwait(false);
            }
        }
    }
}
