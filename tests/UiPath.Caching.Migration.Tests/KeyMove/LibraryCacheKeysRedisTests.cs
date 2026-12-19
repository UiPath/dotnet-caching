using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>The keys a factory cache writes to a real Redis are the keys the definition's keyspace owns and its pattern scans, under every key format and connector prefix the application can set.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class LibraryCacheKeysRedisTests(RedisFixture fixture)
{
    private static readonly string[] CallerKeys = ["7", "Mixed:Case", "a:b:c", "OrgUnit-9", string.Empty];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("default", KnownCacheProviderNames.Redis)]
    [InlineData("default", KnownCacheProviderNames.InMemoryRedis)]
    [InlineData("dollar", KnownCacheProviderNames.Redis)]
    [InlineData("shard", KnownCacheProviderNames.Redis)]
    [InlineData("connector_prefix", KnownCacheProviderNames.Redis)]
    [InlineData("shard_connector_prefix", KnownCacheProviderNames.InMemoryRedis)]
    [InlineData("separator", KnownCacheProviderNames.Redis)]
    [InlineData("legacy_shard", KnownCacheProviderNames.Redis)]
    public async Task The_keys_the_factory_cache_writes_are_owned_and_scanned_by_the_definition(string options, string provider)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 and REDIS_CONNECTION_STRING to run.");
        var run = Guid.NewGuid().ToString("N")[..10];
        var prefix = options.Contains("connector_prefix", StringComparison.Ordinal) ? $"cp{{{run}}}:" : string.Empty;
        await using var mux = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString + ",allowAdmin=true");
        await using var services = Services(options, run, prefix);
        var definition = LibraryCacheDefinition.Create<Item>("units", provider, new PrefixCacheKeyStrategy("org-unit"));
        var other = LibraryCacheDefinition.Create<Item>("roles", provider, new PrefixCacheKeyStrategy("role"));
        var keyspace = LibraryKeyspace.Of(definition, RedisKeys(services));
        var roles = LibraryKeyspace.Of(other, RedisKeys(services));
        var factory = services.GetRequiredService<ICacheFactory>();

        foreach (var key in CallerKeys)
        {
            (await factory.CreateCacheFrom(definition).SetAsync(key, new Item(key), Ct)).Should().BeTrue();
        }

        (await factory.CreateCacheFrom(other).SetAsync("1", new Item("1"), Ct)).Should().BeTrue();
        var all = (await ScanAsync(mux, prefix, run)).ToArray();

        // A layered cache also keeps the stream it broadcasts on; no cache of a definition writes anything else.
        var written = all.Where(key => keyspace.Owns(key) || roles.Owns(key)).ToArray();
        all.Except(written).Should().OnlyContain(key => key.Contains(":st:", StringComparison.Ordinal));
        written.Should().HaveCount(CallerKeys.Length + 1, "every write made one key: {0}", string.Join(", ", all));
        var units = written.Where(keyspace.Owns).ToArray();
        units.Should().HaveCount(CallerKeys.Length, "the definition owns each key its cache wrote, in {0}", string.Join(", ", written));
        units.Should().OnlyContain(key => keyspace.Patterns.Any(pattern => GlobPatterns.Matches(pattern, key)), "the scan patterns cover every owned key");
        written.Except(units).Should().ContainSingle().Which.Should().Match(key => roles.Owns(key) && !keyspace.Owns(key), "the keys of another definition are not owned");
        keyspace.Overlaps(roles).Should().BeFalse();
    }

    [Theory]
    [InlineData("shard")]
    [InlineData("legacy_shard")]
    public async Task Under_a_shard_key_format_a_caller_key_with_a_hash_tag_is_written_as_it_is_and_the_definition_does_not_own_it(string options)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 and REDIS_CONNECTION_STRING to run.");
        var run = Guid.NewGuid().ToString("N")[..10];
        await using var mux = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString + ",allowAdmin=true");
        await using var services = Services(options, run, string.Empty);
        var definition = LibraryCacheDefinition.Create<Item>("units", KnownCacheProviderNames.Redis, new PrefixCacheKeyStrategy("org-unit"));
        var keyspace = LibraryKeyspace.Of(definition, RedisKeys(services));

        (await services.GetRequiredService<ICacheFactory>().CreateCacheFrom(definition).SetAsync("tag{x}y", new Item("x"), Ct)).Should().BeTrue();

        var written = (await ScanAsync(mux, string.Empty, run)).Single();
        written.Should().EndWith(":s:org-unit:tag{x}y", "the format keeps a name that has a hash tag as the caller wrote it");
        keyspace.Owns(written).Should().BeFalse("the keys the definition owns are the ones the format wraps itself");
        await mux.GetDatabase().KeyDeleteAsync(written);
    }
    [Theory]
    [InlineData("default")]
    [InlineData("shard")]
    [InlineData("legacy_shard")]
    public async Task A_null_caller_key_writes_the_prefix_alone_and_the_definition_owns_that_key(string options)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 and REDIS_CONNECTION_STRING to run.");
        var run = Guid.NewGuid().ToString("N")[..10];
        await using var mux = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString + ",allowAdmin=true");
        await using var services = Services(options, run, string.Empty);
        var definition = LibraryCacheDefinition.Create<Item>("units", KnownCacheProviderNames.Redis, new PrefixCacheKeyStrategy("org-unit"));
        var keyspace = LibraryKeyspace.Of(definition, RedisKeys(services));

        await services.GetRequiredService<ICacheFactory>().CreateCacheFrom(definition).SetAsync(null!, new Item("x"), Ct);

        var written = (await ScanAsync(mux, string.Empty, run)).Single();
        keyspace.Owns(written).Should().BeTrue($"the factory wrote '{written}'");
        keyspace.Patterns.Should().Contain(pattern => GlobPatterns.Matches(pattern, written));
        await mux.GetDatabase().KeyDeleteAsync(written);
    }
    [Fact]
    public async Task The_value_a_moved_key_holds_is_read_back_by_the_factory_cache()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 and REDIS_CONNECTION_STRING to run.");
        var run = Guid.NewGuid().ToString("N")[..10];
        await using var mux = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString + ",allowAdmin=true");
        await using var services = Services("default", run, string.Empty);
        var definition = LibraryCacheDefinition.Create<Item>("units", KnownCacheProviderNames.Redis, new PrefixCacheKeyStrategy("org-unit"));
        var cache = services.GetRequiredService<ICacheFactory>().CreateCacheFrom(definition);
        await cache.SetAsync("42", new Item("answer"), Ct);
        var key = (await ScanAsync(mux, string.Empty, run)).Single();
        var bytes = (byte[])(await mux.GetDatabase().StringGetAsync(key))!;

        // What a copy does: the same bytes under the same key on another server, or after the key is gone from this one.
        await mux.GetDatabase().KeyDeleteAsync(key);
        (await cache.GetAsync("42", Ct)).Should().BeNull();
        await mux.GetDatabase().StringSetAsync(key, bytes);

        (await cache.GetAsync("42", Ct)).Should().Be(new Item("answer"));
        await mux.GetDatabase().KeyDeleteAsync(key);
    }

    private static IRedisKeyStrategy RedisKeys(ServiceProvider services) =>
        RedisKeyStrategies.Resolve(services.GetRequiredService<IOptions<RedisCacheOptions>>().Value, services.GetRequiredService<IOptions<CacheOptions>>().Value, typeof(RedisCache));

    // The keys of this run as the library names them, with no connector prefix.
    private static async Task<IEnumerable<string>> ScanAsync(ConnectionMultiplexer mux, string connectorPrefix, string run)
    {
        var keys = new List<string>();
        foreach (var server in mux.GetServers().Where(s => !s.IsReplica))
        {
            await foreach (var key in server.KeysAsync(pattern: $"*{run}*"))
            {
                var name = key.ToString();
                keys.Add(connectorPrefix.Length > 0 && name.StartsWith(connectorPrefix, StringComparison.Ordinal) ? name[connectorPrefix.Length..] : name);
            }
        }

        return keys;
    }

    private ServiceProvider Services(string options, string run, string connectorPrefix)
    {
#pragma warning disable CS0618 // The legacy shard flag is still honored.
        return new ServiceCollection()
            .AddLogging()
            .AddCaching(
                builder =>
                {
                    builder.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString);
                    builder.AddRedis(o =>
                    {
                        o.KeyPrefix = connectorPrefix;
                        o.KeyFormat = options switch
                        {
                            "dollar" => RedisKeyFormat.Dollar,
                            "shard" or "shard_connector_prefix" => RedisKeyFormat.Create(':', shardKey: true),
                            _ => null,
                        };
                    });
                    builder.AddInMemoryRedis(o => o.LocalMaxExpiration = TimeSpan.FromHours(1));
                },
                o =>
                {
                    o.KeyNamespace = "lk" + run;
                    o.Separator = options == "separator" ? '-' : o.Separator;
                    o.ShardKeyEnabled = options == "legacy_shard";
                })
            .BuildServiceProvider();
#pragma warning restore CS0618
    }
}
