using System.Text.Json;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.Tests.Support;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration.Tests;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class ConformanceRedisTests(RedisFixture fixture) : IAsyncLifetime
{
    private const string Skip = "Set RUN_REDIS_INTEGRATION_TESTS=1 (Redis at 127.0.0.1:6379) to run.";

    private readonly string _cacheName = $"Cf{Guid.NewGuid():N}"[..12];
    private ConnectionMultiplexer? _redis;
    private ManualTimeProvider _clock = new(DateTimeOffset.UnixEpoch);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static KeyValuePair<string, List<long>>[] Samples =>
    [
        new("one", [1, 2, 3]),
        new("empty", []),
        new("zero", [0]),
        new(" Padded:Key{x} ", [long.MaxValue, long.MinValue]),
    ];

    public async ValueTask InitializeAsync()
    {
        if (fixture.Enabled)
        {
            _redis = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
            _clock = new ManualTimeProvider(await _redis.GetServer(_redis.GetEndPoints()[0]).TimeAsync());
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
    public async Task A_source_that_matches_the_library_conforms()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await using var provider = Provider(new InPlaceEnvelopeProxy());

        var report = await RouterConformance.CheckAsync(provider, _cacheName, Samples, Ct);

        report.Passed.Should().BeTrue(report.ToString());
        report.Samples.Should().Be(4);
        (await _redis!.GetDatabase().KeyExistsAsync($"n:{_cacheName},c:one")).Should().BeFalse("the check deletes its sample keys");
    }

    [Fact]
    public async Task Versions_whose_values_decode_each_other_are_compatible()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await using var provider = Provider(new InPlaceEnvelopeProxy(), appRedis: true);
        KeyValuePair<string, long[]>[] members = [new("one", [1, 2, 3]), new("empty", [])];

        var report = await RouterConformance.CheckCompatibleAsync(provider, _cacheName, Samples, members, (own, member) => own.SequenceEqual(member), Ct);

        report.Passed.Should().BeTrue(report.ToString());
        report.Samples.Should().Be(6);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public async Task Compatibility_requires_samples_from_both_versions(bool own, bool member)
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await using var provider = Provider(new InPlaceEnvelopeProxy(), appRedis: true);

        var report = await RouterConformance.CheckCompatibleAsync(provider, _cacheName, own ? Samples : [], member ? Samples : [], (o, m) => o.SequenceEqual(m), Ct);

        report.Passed.Should().BeFalse();
        report.Failures.Should().HaveCount(own || member ? 1 : 2);
    }

    [Fact]
    public async Task The_compat_check_round_trips_the_codec_without_accessing_the_Redis_connection()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var checking = new AsyncLocal<bool>();
        var connectionCalls = 0;
        var connector = InterceptingProxy.Wrap<IRedisConnector>(new PrefixingConnector(_redis!, string.Empty), (method, _) =>
        {
            if (checking.Value && method.Name is "get_Database" or "get_Subscriber" or nameof(IRedisConnector.ConnectAsync) or nameof(IRedisConnector.GetPrimaries))
            {
                Interlocked.Increment(ref connectionCalls);
            }

            return InterceptingProxy.Proceed;
        });
        await using var provider = Provider(new InPlaceEnvelopeProxy(), after: services => services.AddSingleton(connector), appRedis: true);

        checking.Value = true;
        var report = await RouterConformance.CheckCompatibleAsync(provider, _cacheName, Samples, Samples, (own, member) => own.SequenceEqual(member), Ct);
        checking.Value = false;

        report.Passed.Should().BeTrue(report.ToString());
        connectionCalls.Should().Be(0);
    }

    [Fact]
    public async Task A_value_one_version_cannot_read_or_reads_otherwise_is_reported_by_position_without_keys_or_values()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await using var provider = Provider(new InPlaceEnvelopeProxy(), appRedis: true);
        KeyValuePair<string, List<int>>[] members = [new("two", [4, 5])];

        var report = await RouterConformance.CheckCompatibleAsync(provider, _cacheName, Samples, members, (own, member) => own.Count == member.Count && own.Zip(member).All(p => p.First == p.Second + 1), Ct);

        report.Passed.Should().BeFalse();
        report.Samples.Should().Be(5);
        report.Failures.Should().Contain(f => f.StartsWith("own sample 3:", StringComparison.Ordinal) && f.Contains("Unreadable", StringComparison.Ordinal));
        report.Failures.Should().Contain(f => f.StartsWith("own sample 0:", StringComparison.Ordinal) && f.Contains("differs", StringComparison.Ordinal));
        report.Failures.Should().Contain(f => f.StartsWith("member sample 0:", StringComparison.Ordinal) && f.Contains("differs", StringComparison.Ordinal));
        report.ToString().Should().NotContain("Padded").And.NotContain("9223372036854775807");
    }

    [Fact]
    public async Task A_compat_check_of_a_cache_the_router_does_not_hold_with_the_own_type_is_refused()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await using var provider = Provider(new InPlaceEnvelopeProxy());

        var act = () => RouterConformance.CheckCompatibleAsync<List<string>, List<long>>(provider, _cacheName, [], [], (_, _) => true, Ct);

        await act.Should().ThrowAsync<ArgumentException>().WithParameterName("cacheName");
    }

    [Fact]
    public async Task Without_an_envelope_a_source_in_the_library_format_conforms()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await using var provider = Provider(null, source: new JsonSource(_redis!, _cacheName));

        var report = await RouterConformance.CheckAsync(provider, _cacheName, Samples, Ct);

        report.Passed.Should().BeTrue(report.ToString());
        report.Samples.Should().Be(4);
    }

    [Fact]
    public async Task Without_an_envelope_a_source_in_another_format_is_reported()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await using var provider = Provider(null);

        var report = await RouterConformance.CheckAsync(provider, _cacheName, Samples, Ct);

        report.Passed.Should().BeFalse();
        report.Failures.Should().Contain(f => f.Contains("different bytes", StringComparison.Ordinal));
    }

    [Fact]
    public async Task An_envelope_that_drifts_from_the_source_is_reported_without_keys_or_values()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await using var provider = Provider(new DriftingEnvelope());

        var report = await RouterConformance.CheckAsync(provider, _cacheName, Samples, Ct);

        report.Passed.Should().BeFalse();
        report.Failures.Should().Contain(f => f.Contains("different bytes", StringComparison.Ordinal));
        report.Failures.Should().Contain(f => f.Contains("the source read", StringComparison.Ordinal));
        report.ToString().Should().NotContain("Padded").And.NotContain("9223372036854775807");
    }

    [Fact]
    public async Task TryAdd_on_the_library_path_creates_once_with_the_source_bytes_and_deadline()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await using var provider = Provider(new InPlaceEnvelopeProxy());
        var router = provider.GetRequiredService<IRouter>();
        await RouterTestBase.WaitForLibraryAsync(router, Ct);

        router.Mode.Should().Be(RouterMode.Library);
        var cache = router.Get<List<long>>(_cacheName);
        var key = (RedisKey)$"n:{_cacheName},c:t";
        try
        {
            (await cache.TryAddAsync("t", [1, 2], TimeSpan.FromMinutes(10), Ct)).Should().BeTrue();
            (await cache.TryAddAsync("t", [9], TimeSpan.FromMinutes(10), Ct)).Should().BeFalse();

            var db = _redis!.GetDatabase();
            ((byte[]?)await db.StringGetAsync(key)).Should().Equal(InPlaceEnvelope.Write(new List<long> { 1, 2 }));
            (await db.KeyTimeToLiveAsync(key)).Should().BeCloseTo(TimeSpan.FromMinutes(10), TimeSpan.FromSeconds(30));
        }
        finally
        {
            var routed = (IRouterParticipant)cache;
            var pending = routed.PendingKeys();
            if (pending.Count > 0)
            {
                _clock.Advance(pending.Max(item => item.Until) - _clock.GetUtcNow());
                await routed.WhenPendingSettledAsync().WaitAsync(Ct);
            }

            await _redis!.GetDatabase().KeyDeleteAsync(key);
        }
    }

    [Fact]
    public async Task A_library_write_that_stores_nothing_fails_the_check()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await using var provider = Provider(
            new InPlaceEnvelopeProxy(),
            after: services => services.AddKeyedSingleton<ICacheFactory>(RouterServiceCollectionExtensions.StackName, new NullCacheFactory()));

        var report = await RouterConformance.CheckAsync(provider, _cacheName, Samples.Take(1), Ct);

        report.Failures.Should().Contain(f => f.Contains("the library write stored nothing", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_stored_null_on_the_library_path_is_a_hit_only_with_CacheNulls(bool cacheNulls)
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await using var provider = Provider(new InPlaceEnvelopeProxy(), cacheNulls);
        var router = provider.GetRequiredService<IRouter>();
        await RouterTestBase.WaitForLibraryAsync(router, Ct);

        var key = (RedisKey)$"n:{_cacheName},c:nul";
        await _redis!.GetDatabase().StringSetAsync(key, RedisValue.EmptyString, TimeSpan.FromMinutes(5));
        try
        {
            var runs = 0;
            var value = await router.Get<List<long>>(_cacheName).GetOrAddAsync("nul", _ => { runs++; return Task.FromResult<List<long>?>([7]); }, TimeSpan.FromMinutes(5), Ct);

            if (cacheNulls)
            {
                value.Should().BeNull();
                runs.Should().Be(0, "the stored null is a hit");
            }
            else
            {
                runs.Should().Be(1, "without CacheNulls a stored null is a miss");
            }
        }
        finally
        {
            await _redis!.GetDatabase().KeyDeleteAsync(key);
        }
    }

    private ServiceProvider Provider(ISerializerProxy<byte[]>? envelope, bool cacheNulls = false, Action<IServiceCollection>? after = null, ISourceCache<List<long>>? source = null, bool appRedis = false)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Caching:AppShortName"] = "cftest",
            ["Caching:DefaultCache"] = KnownCacheProviderNames.Redis,
            ["Caching:Connections:Redis:ConnectionString"] = fixture.ConnectionString,
            ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
            ["Caching:Connections:Redis:PlannedMaintenanceEnabled"] = "false",
        }).Build();
        var inPlace = new InPlaceSource(_redis!, _cacheName);
        source ??= inPlace;
        var services = new ServiceCollection().AddLogging().AddSingleton<TimeProvider>(_clock);
        services.AddCaching(configuration, builder =>
        {
            builder.AddRedisConnection();
            if (appRedis)
            {
                builder.AddRedis();
            }
        });
        services.AddCachingRouter(configuration, router =>
        {
            router.UseLibraryWhen(_ => true);
            if (envelope is not null)
            {
                router.UseEnvelope(envelope);
            }

            router.Add(new RouterCacheRegistration<List<long>> { Name = _cacheName, Group = "cfg", Source = source, RedisKey = inPlace.RedisKey, CacheNulls = cacheNulls });
        });
        after?.Invoke(services);
        var provider = services.BuildServiceProvider();
        _ = provider.GetRequiredService<IRouter>();
        return provider;
    }

    /// <summary>A source that keeps the value as the library's own JSON, as a move between library formats has it.</summary>
    private sealed class JsonSource(IConnectionMultiplexer redis, string cacheName) : ISourceCache<List<long>>
    {
        private readonly InPlaceSource _inner = new(redis, cacheName);

        public async ValueTask<SourceRead<List<long>>> GetAsync(string key, CancellationToken cancellationToken)
        {
            var raw = await redis.GetDatabase().StringGetAsync(_inner.RedisKey(key)).ConfigureAwait(false);
            return raw.IsNull ? SourceRead<List<long>>.Absent : SourceRead<List<long>>.Found(JsonSerializer.Deserialize<List<long>>((byte[])raw!)!);
        }

        public async ValueTask<WriteResult> SetAsync(string key, List<long> value, CacheExpiry expiry, CancellationToken cancellationToken)
        {
            await InPlaceSource.WriteAsync(redis.GetDatabase(), _inner.RedisKey(key), JsonSerializer.SerializeToUtf8Bytes(value), expiry.Deadline, When.Always).ConfigureAwait(false);
            return WriteOutcome.Committed;
        }

        public ValueTask<AddResult> TryAddAsync(string key, List<long> value, CacheExpiry expiry, CancellationToken cancellationToken) => _inner.TryAddAsync(key, value, expiry, cancellationToken);

        public ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken) => _inner.RemoveAsync(key, cancellationToken);

        public ValueTask ClearAsync(CancellationToken cancellationToken) => _inner.ClearAsync(cancellationToken);
    }

    /// <summary>Writes one byte more than the source's envelope, as a library default leaking into the envelope would.</summary>
    private sealed class DriftingEnvelope : ISerializerProxy<byte[]>
    {
        public byte[]? Serialize(object? value) => value is null ? null : [.. InPlaceEnvelope.Write(value), (byte)'x'];

        public T? Deserialize<T>(byte[]? value) => InPlaceEnvelope.Read<T>(value);

        public bool TryDeserialize<T>(string? value, out T? result)
        {
            result = default;
            return false;
        }

        public bool TryDeserialize<T>(object? value, out T? result)
        {
            result = default;
            return false;
        }
    }

    /// <summary>A library whose writes report committed and store nothing.</summary>
    private sealed class NullCacheFactory : ICacheFactory
    {
        public IEnumerable<string> ProviderNames => [KnownCacheProviderNames.Redis];

        public ICache CreateCache(string? providerName = null) => NullCache.Instance;

        public IHashCache CreateHashCache(string? providerName = null) => throw new NotSupportedException();

        public void AddProvider(ICacheProvider provider) => throw new NotSupportedException();

        public void Dispose()
        {
        }
    }
}
