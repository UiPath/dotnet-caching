using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;

namespace UiPath.Caching.Migration.Tests;

// A routed hash cache over a real server: what the older client's adapter writes and what the library path writes are the same hash, field by field and deadline by deadline.
// The adapter here is a plausible old layout, one envelope per field; the application repeats these checks with its own adapter.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class RouterHashConformanceTests(RedisFixture fixture) : IAsyncLifetime
{
    private const string Skip = "Set RUN_REDIS_INTEGRATION_TESTS=1 (Redis at 127.0.0.1:6379) to run.";

    private static readonly TimeSpan Life = TimeSpan.FromMinutes(5);

    private readonly string _cacheName = $"Rh{Guid.NewGuid():N}"[..12];
    private readonly string _app = $"rh{Guid.NewGuid():N}"[..10];
    private readonly List<ServiceProvider> _nodes = [];
    private DateTimeOffset _serverTime;
    private ConnectionMultiplexer? _redis;
    private bool _library;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private ManualTimeProvider Clock => (ManualTimeProvider)_nodes[^1].GetRequiredService<TimeProvider>();

    private IDatabase Db => _redis!.GetDatabase();

    [Fact]
    public async Task The_compat_check_of_a_hash_cache_reads_each_version_values_through_the_field_codec()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var node = NewNode(appRedis: true);
        KeyValuePair<string, List<long>>[] own = [new("a", [1, 2]), new("b", [long.MaxValue])];
        KeyValuePair<string, List<int>>[] members = [new("c", [3])];

        var report = await RouterConformance.CheckCompatibleAsync(node, "lists", own, members, (o, m) => o.SequenceEqual(m.Select(i => (long)i)), Ct);

        report.Samples.Should().Be(3);
        report.Failures.Should().ContainSingle().Which.Should().StartWith("own sample 1:");
    }

    [Fact]
    public async Task The_expiry_assertion_uses_server_time_when_the_fake_clock_is_stale()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var clock = new ManualTimeProvider(_serverTime.AddSeconds(-5));
        var deadline = clock.GetUtcNow() + Life;
        var key = RedisKeyOf("key");
        await Db.HashSetAsync(key, "kept", "1");
        Assert.True(await Db.KeyExpireAsync(key, deadline.UtcDateTime));

        await RedisFixture.AssertExpiryAsync(Db, key, deadline);
    }

    [Fact]
    public async Task The_expiry_assertion_rejects_a_missing_key_when_persistence_is_expected()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var key = RedisKeyOf("missing");

        var failure = await Record.ExceptionAsync(() => RedisFixture.AssertExpiryAsync(Db, key, DateTimeOffset.MaxValue));

        Assert.NotNull(failure);
        Assert.Contains(key.ToString(), failure.Message, StringComparison.Ordinal);
        Assert.Contains("should exist", failure.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task An_empty_merge_preserves_the_fields_and_expiry()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await UseLibraryAsync(true);
        var cache = Cache(NewNode());
        var writtenAt = Clock.GetUtcNow();
        var deadline = writtenAt + Life;
        var original = Fields(("kept", "1"));
        var before = await ServerTimeAsync();
        (await cache.SetAsync("key", original, deadline, Ct)).Should().BeTrue();

        Clock.Advance(TimeSpan.FromMinutes(1));
        (await cache.SetAsync("key", Fields(), new HashCacheEntryOptions(SetOption: HashCacheSetOption.HashReplace), Ct)).Should().BeTrue();

        (await cache.GetAsync("key", Ct)).Should().BeEquivalentTo(original);
        await RedisFixture.AssertLifeLeftAsync(Db, RedisKeyOf("key"), deadline, writtenAt, before);

        // The expiration is the time left added to the node's clock, which moved a minute that the server did not see.
        var left = await Db.KeyTimeToLiveAsync(RedisKeyOf("key"));
        left.Should().NotBeNull();
        (await cache.ExpireTimeAsync("key", Ct)).Should().BeCloseTo(Clock.GetUtcNow() + left!.Value, TimeSpan.FromSeconds(1));
    }

    [Fact]
    public async Task An_empty_merge_with_metadata_stores_it_and_keeps_the_existing_fields()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await UseLibraryAsync(true);
        var node = NewNode(useEnvelope: false);
        var cache = Cache(node);
        await RouterTestBase.WaitForLibraryAsync(node.GetRequiredService<IRouter>(), Ct);
        var original = Fields(("kept", "1"));
        (await cache.SetAsync("key", original, Ct)).Should().BeTrue();
        var metadata = new Dictionary<string, string?> { ["owner"] = "writer" };
        var options = new HashCacheEntryOptions(Metadata: metadata, SetOption: HashCacheSetOption.HashReplace);

        (await cache.SetAsync("key", Fields(), options, Ct)).Should().BeTrue();

        (await cache.GetAsync("key", Ct)).Should().BeEquivalentTo(original);
        (await cache.GetMetadataAsync("key", Ct)).Should().BeEquivalentTo(metadata);
    }

    [Fact]
    public async Task An_empty_merge_at_its_deadline_returns_false_and_keeps_the_existing_fields()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var node = NewNode(useLibrary: () => true);
        var cache = Cache(node);
        await RouterTestBase.WaitForLibraryAsync(node.GetRequiredService<IRouter>(), Ct);
        var original = Fields(("kept", "1"));
        (await cache.SetAsync("key", original, Ct)).Should().BeTrue();
        var options = new HashCacheEntryOptions(ExpireTime: Clock.GetUtcNow().AddMinutes(1), SetOption: HashCacheSetOption.HashReplace);
        var clock = Clock;
        clock.AfterNextRead(() => clock.Advance(TimeSpan.FromMinutes(1)));

        (await cache.SetAsync("key", Fields(), options, Ct)).Should().BeFalse();

        (await cache.GetAsync("key", Ct)).Should().BeEquivalentTo(original);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Source_and_library_merges_agree_on_default_explicit_and_unbounded_lifetimes(bool hasDefault)
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var cache = Cache(NewNode(hasDefault));
        var seededDeadline = Clock.GetUtcNow() + TimeSpan.FromHours(1);
        var explicitDeadline = Clock.GetUtcNow() + TimeSpan.FromMinutes(10);
        var key = RedisKeyOf("key");
        foreach (var library in new[] { false, true })
        {
            await UseLibraryAsync(library);
            foreach (var expiration in new DateTimeOffset?[] { null, DateTimeOffset.MaxValue, explicitDeadline })
            {
                (await cache.SetAsync("key", Fields(("kept", "1")), seededDeadline, Ct)).Should().BeTrue();
                Clock.Advance(TimeSpan.FromMinutes(1));
                var merge = new HashCacheEntryOptions(ExpireTime: expiration, SetOption: HashCacheSetOption.HashReplace);
                var before = await ServerTimeAsync();
                (await cache.SetAsync("key", Fields(("added", "2")), merge, Ct)).Should().BeTrue();

                var expected = expiration ?? (hasDefault ? Clock.GetUtcNow() + Life : DateTimeOffset.MaxValue);
                if (library)
                {
                    await RedisFixture.AssertLifeLeftAsync(Db, key, expected, Clock.GetUtcNow(), before);
                }
                else
                {
                    await RedisFixture.AssertExpiryAsync(Db, key, expected);
                }
            }
        }
    }

    public async ValueTask InitializeAsync()
    {
        if (fixture.Enabled)
        {
            _redis = await ConnectionMultiplexer.ConnectAsync($"{fixture.ConnectionString},allowAdmin=true");
            _serverTime = await ServerTimeAsync();
        }
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var node in _nodes)
        {
            await node.DisposeAsync();
        }

        if (_redis is not null)
        {
            foreach (var key in _redis.GetServer(_redis.GetEndPoints()[0]).Keys(pattern: $"h:{_cacheName},c:*"))
            {
                await Db.KeyDeleteAsync(key);
            }

            await _redis.DisposeAsync();
        }
    }

    [Fact]
    public async Task A_hash_the_source_wrote_reads_equal_through_the_library_with_the_same_deadline()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var cache = Cache(NewNode());
        var deadline = Clock.ToDateTimeOffset(Life);

        await UseLibraryAsync(false);
        await cache.SetAsync("k", Fields(("a", "1"), ("b", "2,3")), deadline, Ct);
        await UseLibraryAsync(true);

        var read = await cache.GetAsync("k", Ct);
        read.Should().BeEquivalentTo(Fields(("a", "1"), ("b", "2,3")));
        (await cache.GetAsync("k", ["b"], Ct)).Keys.Should().Equal("b");
        (await cache.ExpireTimeAsync("k", Ct))!.Value.Should().BeCloseTo(deadline, TimeSpan.FromSeconds(1));
        (await cache.ContainsAsync("k", Ct)).Should().BeTrue();
    }

    [Fact]
    public async Task A_hash_the_library_wrote_has_the_fields_bytes_and_deadline_of_the_sources_write_of_the_same_fields()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var cache = Cache(NewNode());
        var deadline = Clock.ToDateTimeOffset(Life);
        var fields = Fields(("a", "1"), ("b", "2,3"));

        await UseLibraryAsync(false);
        await cache.SetAsync("viasource", fields, deadline, Ct);
        await UseLibraryAsync(true);
        var before = await ServerTimeAsync();
        await cache.SetAsync("vialibrary", fields, deadline, Ct);

        await SameHashAsync("viasource", "vialibrary", deadline, before);
        await UseLibraryAsync(false);
        (await cache.GetAsync("vialibrary", Ct)).Should().BeEquivalentTo(fields, "the source reads what the library wrote");
    }

    [Fact]
    public async Task A_merge_a_field_delete_and_a_refresh_leave_the_same_hash_on_either_path()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var cache = Cache(NewNode());
        var deadline = Clock.ToDateTimeOffset(Life);
        var later = Clock.ToDateTimeOffset(TimeSpan.FromHours(2));
        var merge = new HashCacheEntryOptions(ExpireTime: deadline, SetOption: HashCacheSetOption.HashReplace);

        var before = default(DateTimeOffset);
        foreach (var (library, key) in new[] { (false, "viasource"), (true, "vialibrary") })
        {
            await UseLibraryAsync(library);
            await cache.SetAsync(key, Fields(("a", "1"), ("b", "2"), ("c", "3")), deadline, Ct);
            (await Db.HashLengthAsync(RedisKeyOf(key))).Should().Be(3, "after set " + key);

            // The merge sets the TTL again, so the life left is bounded from here.
            before = await ServerTimeAsync();
            (await cache.SetAsync(key, Fields(("b", "20"), ("d", "4")), merge, Ct)).Should().BeTrue();
            (await Db.HashLengthAsync(RedisKeyOf(key))).Should().Be(4, "after merge " + key);
            (await cache.RemoveFieldsAsync(key, ["a"], Ct)).Should().BeTrue();
            (await Db.HashLengthAsync(RedisKeyOf(key))).Should().Be(3, "after remove " + key);
        }

        await SameHashAsync("viasource", "vialibrary", deadline, before);
        await UseLibraryAsync(true);
        before = await ServerTimeAsync();
        (await cache.RefreshAsync("vialibrary", later, Ct)).Should().BeTrue();
        await RedisFixture.AssertLifeLeftAsync(Db, RedisKeyOf("vialibrary"), later, Clock.GetUtcNow(), before);
        (await cache.GetAsync("vialibrary", Ct)).Keys.Should().BeEquivalentTo("b", "c", "d");
    }

    [Fact]
    public async Task A_deadline_of_no_expiry_leaves_no_ttl_on_either_path()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var cache = Cache(NewNode());

        foreach (var (library, key) in new[] { (false, "viasource"), (true, "vialibrary") })
        {
            await UseLibraryAsync(library);
            await cache.SetAsync(key, Fields(("a", "1")), DateTimeOffset.MaxValue, Ct);
            (await Db.KeyTimeToLiveAsync(RedisKeyOf(key))).Should().BeNull(library ? "library" : "source");
        }
    }

    [Fact]
    public async Task A_selected_read_answers_what_the_standard_read_answers_for_every_kind_of_selector()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var node = NewNode();
        var routed = (RoutedHashCache<List<long>>)Cache(node);
        await RouterTestBase.WaitForLibraryAsync(node.GetRequiredService<IRouter>(), Ct);

        routed.IsSubscribed.Should().BeTrue();
        await UseLibraryAsync(true);
        IHashCache<List<long>> surface = routed;
        var standard = ((LibraryHashPathClient<List<long>>)routed.Library).Cache!;
        await surface.SetAsync(new CacheKey("sel"), Fields(("a", "1"), ("b", "2,3")), Life, Ct);
        await Db.HashSetAsync(RedisKeyOf("sel"), "bad", "{not an envelope");

        var selectors = new string[]?[] { null, [], ["a"], ["a", "missing"], ["missing"], ["a", "b"], ["a", "bad"], ["bad"] };
        foreach (var selector in selectors)
        {
            var expected = selector is null
                ? await standard.GetAsync<List<long>>(CacheKey.Verbatim(RedisKeyOf("sel")), (CachePolicy?)null, Ct)
                : await standard.GetAsync<List<long>>(CacheKey.Verbatim(RedisKeyOf("sel")), selector, null, Ct);
            var routedRead = selector is null ? await surface.GetAsync(new CacheKey("sel"), Ct) : await surface.GetAsync(new CacheKey("sel"), selector, Ct);

            routedRead.Should().BeEquivalentTo(expected, $"selector [{string.Join(",", selector ?? ["<null>"])}]");
        }

        var absent = await surface.GetAsync(new CacheKey("nokey"), ["a"], Ct);
        absent.Should().BeEquivalentTo(await standard.GetAsync<List<long>>(CacheKey.Verbatim(RedisKeyOf("nokey")), ["a"], null, Ct));
    }

    [Fact]
    public async Task A_selected_read_keeps_a_stored_null_when_the_undecodable_field_is_not_selected()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var node = NewNode(cutOver: true, useEnvelope: false);
        var router = (Router)node.GetRequiredService<IRouter>();
        var routed = (RoutedHashCache<List<long>>)Cache(node);
        await RouterTestBase.WaitForLibraryAsync(router, Ct);
        await router.Core.Cutovers!.RefreshAsync(Ct);
        router.Core.CutoverFor("g")!.Applied.Should().BeTrue();
        var redisKey = RedisKeyOf("key");
        RedisValue undecodable = new byte[] { 0x1E, 1, 2, 3 };
        await Db.HashSetAsync(redisKey, [new HashEntry("a", RedisValue.EmptyString), new HashEntry("b", undecodable)]);
        var standard = ((LibraryHashPathClient<List<long>>)routed.Library).Cache!;
        IHashCache<List<long>> cache = routed;
        var expected = new Dictionary<string, List<long>?> { ["a"] = null };

        var key = CacheKey.Verbatim(redisKey);
        (await ((IMigrationHashCache)standard).ReadSnapshotAsync<List<long>>(key, null, Ct)).Outcome.Should().Be(SnapshotOutcome.Unreadable);
        (await standard.GetAsync<List<long>>(key, ["a"], null, Ct)).Should().BeEquivalentTo(expected);
        (await standard.GetAsync<List<long>>(key, ["a", "b"], null, Ct)).Should().BeEmpty();
        (await cache.GetAsync("key", ["a", "b"], Ct)).Should().BeEmpty();
        (await cache.GetAsync("key", ["a"], Ct)).Should().BeEquivalentTo(expected);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_library_fill_replaces_a_tagged_hash_and_keeps_the_next_read_live(bool direct)
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var node = NewNode(cutOver: true, useEnvelope: false);
        var router = (Router)node.GetRequiredService<IRouter>();
        var routed = (RoutedHashCache<List<long>>)Cache(node);
        await RouterTestBase.WaitForLibraryAsync(router, Ct);
        await router.Core.Cutovers!.RefreshAsync(Ct);
        router.Core.CutoverFor("g")!.Applied.Should().BeTrue();
        var redisKey = RedisKeyOf("tagged");
        await Db.HashSetAsync(redisKey, [new("old", "[1]"), new("_tags_", RedisValue.EmptyString)]);
        var fresh = Fields(("fresh", "2,3"));
        IHashCache<List<long>> cache = routed;

        if (direct)
        {
            var client = (LibraryHashPathClient<List<long>>)routed.Library;
            (await client.FillAsync("tagged", fresh, new HashWriteOptions(HashCacheSetOption.KeyReplace, null), null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        }
        else
        {
            (await cache.GetOrAddAsync("tagged", _ => Task.FromResult<IDictionary<string, List<long>?>>(fresh), Ct)).Should().BeEquivalentTo(fresh);
        }

        (await cache.GetAsync("tagged", Ct)).Should().BeEquivalentTo(fresh);
        (await Db.HashExistsAsync(redisKey, "_tags_")).Should().BeFalse();
    }

    // A field is its name and its numbers as text: "2,3" is the list 2, 3.
    [Fact]
    public async Task A_host_with_a_hash_registration_starts_the_library_and_gives_the_cache_the_plain_path_with_the_shared_tier()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var node = NewNode();
        var routed = (RoutedHashCache<List<long>>)Cache(node);
        await RouterTestBase.WaitForLibraryAsync(node.GetRequiredService<IRouter>(), Ct);

        routed.IsSubscribed.Should().BeTrue("the library start attaches the hash cache");
        var plain = routed.Library.Should().BeOfType<LibraryHashPathClient<List<long>>>().Subject;
        plain.Tier.Should().NotBeNull();
        plain.Cache.Should().NotBeNull();
    }

    private static Dictionary<string, List<long>?> Fields(params (string Name, string Numbers)[] fields) =>
        fields.ToDictionary(f => f.Name, f => (List<long>?)[.. f.Numbers.Split(',').Select(long.Parse)]);

    private static IHashCache<List<long>> Cache(ServiceProvider node) => node.GetRequiredService<IRouter>().GetHash<List<long>>("lists");

    private string RedisKeyOf(string key) => $"h:{_cacheName},c:{key}";

    // The server's time, a millisecond or less behind: read right before a write, it bounds how far the TTL of that write has counted down since.
    private async Task<DateTimeOffset> ServerTimeAsync()
    {
        var time = await _redis!.GetServer(_redis.GetEndPoints()[0]).TimeAsync();
        return DateTimeOffset.FromUnixTimeMilliseconds(new DateTimeOffset(time).ToUnixTimeMilliseconds());
    }

    private async Task SameHashAsync(string expected, string actual, DateTimeOffset deadline, DateTimeOffset writtenAfter)
    {
        var a = (await Db.HashGetAllAsync(RedisKeyOf(expected))).ToDictionary(e => e.Name.ToString(), e => (byte[]?)e.Value ?? []);
        var b = (await Db.HashGetAllAsync(RedisKeyOf(actual))).ToDictionary(e => e.Name.ToString(), e => (byte[]?)e.Value ?? []);

        a.Should().NotBeEmpty($"{expected} was written");
        b.Keys.Should().BeEquivalentTo(a.Keys, "the same field names");
        foreach (var (name, bytes) in a)
        {
            b[name].Should().Equal(bytes, $"the same bytes in field {name}");
        }

        await RedisFixture.AssertExpiryAsync(Db, RedisKeyOf(expected), deadline);
        await RedisFixture.AssertLifeLeftAsync(Db, RedisKeyOf(actual), deadline, Clock.GetUtcNow(), writtenAfter);
    }

    private async Task UseLibraryAsync(bool value)
    {
        _library = value;
        if (_nodes.Count > 0)
        {
            await ((Router)_nodes[^1].GetRequiredService<IRouter>()).Core.LibrarySetting.RefreshAsync(Ct);
        }
    }

    private ServiceProvider NewNode(bool hasDefault = true, bool cutOver = false, bool useEnvelope = true, Func<bool>? useLibrary = null, bool appRedis = false)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Caching:KeyNamespace"] = _app,
            ["Caching:SourceUri"] = $"urn:router-hash-{_app}",
            ["Caching:DefaultCache"] = KnownCacheProviderNames.Redis,
            ["Caching:Connections:Redis:ConnectionString"] = $"{fixture.ConnectionString},name=rh{_app}",
            ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
            ["Caching:Connections:Redis:PlannedMaintenanceEnabled"] = "false",
            ["Caching:DefaultTopic"] = KnownTopicNames.RedisStreams,
            ["Caching:Broadcast:RedisPubSub:Enabled"] = "false",
            ["Caching:Broadcast:RedisStreams:Enabled"] = "true",
        }).Build();
        var source = new InPlaceHashSource(_redis!, _cacheName);
        var services = new ServiceCollection().AddLogging().AddSingleton<TimeProvider>(new ManualTimeProvider(_serverTime));
        services.AddCaching(configuration, builder =>
        {
            builder.AddRedisConnection();
            if (appRedis)
            {
                builder.AddRedis();
            }
        });
        services.AddCachingRouter(
            configuration,
            router =>
            {
                router.AddHash(new RouterHashCacheRegistration<List<long>> { Name = "lists", Group = "g", Source = source, RedisKey = source.RedisKey, DefaultExpiry = hasDefault ? Life : null })
                    .UseLibraryWhen(_ => useLibrary?.Invoke() ?? _library);
                if (useEnvelope)
                {
                    router.UseEnvelope(new InPlaceEnvelopeProxy());
                }

                if (cutOver)
                {
                    router.UseCutoverWhen(_ => true)
                        .UseValueSerializers(builder => builder.AddValueSerializer("test-format", [TestFormatSerializer.Id], _ => new TestFormatSerializer()));
                }
            });
        var provider = services.BuildServiceProvider();
        _nodes.Add(provider);
        _ = provider.GetRequiredService<IRouter>();
        return provider;
    }
}
