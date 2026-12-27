using System.Collections.Concurrent;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using NSubstitute.Extensions;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.MessagePack;
using UiPath.Caching.Policies;
using UiPath.Caching.Queue.Config;

namespace UiPath.Caching.Tests.Redis;

/// <summary>What an open circuit does to the writes of each cache on Redis: it keeps back a value, and never a removal, since a removal that is not sent leaves the old value until its TTL.</summary>
public class OpenCircuitRemovalTests
{
    private const int CallsToOpen = 2;
    private static readonly TimeSpan Life = TimeSpan.FromMinutes(5);
    private static readonly CacheKey Key = "orders:42";

    private readonly IDatabase _database = Substitute.For<IDatabase>();
    private readonly ITransaction _transaction = Substitute.For<ITransaction>();
    private int _sent;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("remove")]
    [InlineData("remove many")]
    [InlineData("null")]
    [InlineData("null among many")]
    [InlineData("migration remove")]
    [InlineData("read of an unreadable value")]
    [InlineData("hash remove")]
    [InlineData("hash remove fields")]
    [InlineData("hash guarded remove")]
    [InlineData("hash migration guarded remove")]
    [InlineData("hash guarded write past its expiry")]
    [InlineData("hash write past its expiry")]
    [InlineData("hash refresh past its expiry")]
    [InlineData("hash clear metadata")]
    [InlineData("hash remove an unreadable one")]
    [InlineData("set remove")]
    [InlineData("set remove item")]
    [InlineData("set remove items")]
    public async Task An_open_circuit_still_sends_a_removal(string write) =>
        (await SentOnAnOpenCircuitAsync(write)).Should().Be(1);

    [Theory]
    [InlineData("set value")]
    [InlineData("set many values")]
    [InlineData("hash replace")]
    [InlineData("hash merge")]
    [InlineData("hash refresh")]
    [InlineData("hash guarded write")]
    [InlineData("set add")]
    public async Task An_open_circuit_keeps_a_value_back(string write) =>
        (await SentOnAnOpenCircuitAsync(write)).Should().Be(0);

    [Fact]
    public async Task A_removal_answers_what_Redis_answered_although_the_circuit_is_open()
    {
        using var host = Host();
        await RunAsync(host, "remove", CallsToOpen);
        _database.KeyDeleteAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);

        (await host.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis).RemoveAsync<string>(Key, Ct)).Should().BeTrue();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_open_circuit_still_sends_the_undo_of_a_fill_whose_outcome_is_unknown(bool isHash)
    {
        await using var host = Host(layered: true);
        _database.ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .Returns(isHash ? RedisResult.Create([RedisResult.Create(Array.Empty<RedisValue>()), RedisResult.Create((RedisValue)(-2))]) : RedisResult.Create(RedisValue.Null));
        var deleted = new ConcurrentQueue<string>();
        _database.KeyDeleteAsync(Arg.Do<RedisKey>(key => deleted.Enqueue(key.ToString())), Arg.Any<CommandFlags>()).Returns(true);
        var factory = host.GetRequiredService<ICacheFactory>();
        var cache = factory.CreateCache(KnownCacheProviderNames.InMemoryRedis);
        var hash = factory.CreateHashCache(KnownCacheProviderNames.InMemoryRedis);
        var stored = (isHash ? (MultilayerCacheBase)hash : (MultilayerCacheBase)cache).StoredFills!;

        // The last of them meets the open circuit.
        for (var i = 0; i <= CallsToOpen; i++)
        {
            if (isHash)
            {
                await hash.GetOrAddAsync($"k{i}", _ => Task.FromResult<IDictionary<string, string?>>(new Dictionary<string, string?> { ["a"] = "1" }), policy: null, Ct);
            }
            else
            {
                await cache.GetOrAddAsync($"k{i}", _ => Task.FromResult<string?>("v"), policy: null, Ct);
            }
        }

        stored.Count.Should().Be(CallsToOpen + 1, "each of them may have been stored");
        for (var i = 0; i <= CallsToOpen; i++)
        {
            stored.Hear($"k{i}", PeerChangeKinds.Removal);
        }

        while (stored.Undoing > 0 || stored.Waiting > 0)
        {
            Ct.ThrowIfCancellationRequested();
            await Task.Yield();
        }

        deleted.Should().HaveCount(CallsToOpen + 1);
    }

    private static async Task RunAsync(IServiceProvider host, string write, int times)
    {
        for (var i = 0; i < times; i++)
        {
            try
            {
                await RunOnceAsync(host, write);
            }
            catch (RedisTimeoutException)
            {
                // Whether the failure reaches the caller is not what this test checks.
            }
        }
    }

    private static async Task RunOnceAsync(IServiceProvider host, string write)
    {
        var cache = host.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis);
        var hash = host.GetRequiredService<ICacheFactory>().CreateHashCache(KnownCacheProviderNames.Redis);
        var set = host.GetRequiredService<IQueueCacheFactory>().CreateSetCache(KnownCacheProviderNames.Redis);
        var fields = new Dictionary<string, string?> { ["a"] = "1" };
        switch (write)
        {
            case "remove":
                await cache.RemoveAsync<string>(Key, Ct);
                break;
            case "remove many":
                await cache.RemoveAsync<string>([Key], Ct);
                break;
            case "null":
                await cache.SetAsync<string>(Key, null, Life, policy: null, Ct);
                break;
            case "null among many":
                await cache.SetAsync<string>([new(Key, null)], Life, policy: null, Ct);
                break;
            case "migration remove":
                await ((IMigrationCache)cache).DeleteAsync<string>(Key, Ct);
                break;
            case "read of an unreadable value":
                await cache.GetAsync<string>(Key, policy: null, Ct);
                break;
            case "set value":
                await cache.SetAsync(Key, "v", Life, policy: null, Ct);
                break;
            case "set many values":
                await cache.SetAsync<string>([new(Key, "v")], Life, policy: null, Ct);
                break;
            case "hash remove":
                await hash.RemoveAsync<string>(Key, Ct);
                break;
            case "hash remove fields":
                await hash.RemoveFieldsAsync<string>(Key, ["a"], Ct);
                break;
            case "hash guarded remove":
                await hash.RemoveIfFieldEqualsAsync(Key, "a", "1", policy: null, Ct);
                break;
            case "hash migration guarded remove":
                await ((IMigrationHashCache)hash).DeleteIfAsync(Key, "a", "1", policy: null, Ct);
                break;
            case "hash guarded write":
                await hash.SetFieldsIfFieldEqualsAsync(Key, "a", "1", fields, policy: null, token: Ct);
                break;
            case "hash guarded write past its expiry":
                await hash.SetFieldsIfFieldEqualsAsync(Key, "a", "1", fields, new HashCacheEntryOptions(ExpireTime: DateTimeOffset.UnixEpoch), policy: null, Ct);
                break;
            case "hash write past its expiry":
                await hash.SetAsync(Key, fields, new HashCacheEntryOptions(ExpireTime: DateTimeOffset.UnixEpoch), policy: null, token: Ct);
                break;
            case "hash refresh past its expiry":
                await hash.RefreshAsync<string>(Key, new HashCacheEntryOptions(ExpireTime: DateTimeOffset.UnixEpoch), policy: null, Ct);
                break;
            case "hash clear metadata":
                await hash.SetMetadataAsync<string>(Key, new Dictionary<string, string?>(), Ct);
                break;
            case "hash remove an unreadable one":
                await ((ISharedHashTier)hash).RemoveIfUnreadableAsync<string>(Key, policy: null, Ct);
                break;
            case "hash replace":
                await hash.SetAsync(Key, fields, new HashCacheEntryOptions(TimeToLive: Life, SetOption: HashCacheSetOption.KeyReplace), policy: null, token: Ct);
                break;
            case "hash merge":
                await hash.SetAsync(Key, fields, new HashCacheEntryOptions(TimeToLive: Life, SetOption: HashCacheSetOption.HashReplace), policy: null, token: Ct);
                break;
            case "hash refresh":
                await hash.RefreshAsync<string>(Key, Life, policy: null, Ct);
                break;
            case "set remove":
                await set.RemoveAsync<string>(Key, Ct);
                break;
            case "set remove item":
                await set.RemoveItemAsync(Key, "a", Ct);
                break;
            case "set remove items":
                await set.RemoveItemsAsync(Key, ["a"], Ct);
                break;
            case "set add":
                await set.AddAsync(Key, "a", policy: null, Ct);
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(write), write, null);
        }
    }

    /// <summary>The commands one more call sends once <see cref="CallsToOpen"/> failed calls of the same kind have opened the circuit.</summary>
    private async Task<int> SentOnAnOpenCircuitAsync(string write)
    {
        using var host = Host();
        await RunAsync(host, write, CallsToOpen);
        _sent.Should().Be(CallsToOpen, "each call sent its command while the circuit was closed");

        await RunAsync(host, write, times: 1);
        return _sent - CallsToOpen;
    }

    private ServiceProvider Host(bool layered = false)
    {
        // Every command is sent and never answered, which no pipeline repeats for a write, so a call is one command.
        _database.ReturnsForAll(_ => Unanswered<bool>());
        _database.ReturnsForAll(_ => Unanswered<long>());
        _database.ReturnsForAll(_ => Unanswered<RedisResult>());
        _database.CreateTransaction(Arg.Any<object>()).Returns(_transaction);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(_ => Unanswered<bool>());
        // The reads before a removal are answered, so only the removal meets the open circuit.
        byte[] unknownFormat = [0x1E, (byte)'a'];
        _database.StringGetAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns((RedisValue)unknownFormat);
        _database.KeyExistsAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);
        _database.HashGetAllAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns([new HashEntry("a", unknownFormat)]);
        var redis = Substitute.For<IRedisConnector>();
        redis.IsConnected.Returns(true);
        redis.Version.Returns(new Version(7, 0));
        redis.Database.Returns(_database);

        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { ["Caching:KeyNamespace"] = "app" }).Build();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(redis);
        services.AddCaching(configuration, b =>
        {
            b.AddRedis(o => o.CacheNullValues = false).AddQueueRedis().AddMessagePackSerializer();
            if (layered)
            {
                b.AddBroadcast().AddInMemoryRedis();
            }
        });
        services.Configure<ResilienceOptions>(o =>
        {
            o.ExceptionsAllowedBeforeBreaking = CallsToOpen;
            o.DurationOfBreak = TimeSpan.FromDays(1);
        });
        return services.BuildServiceProvider();
    }

    private Task<T> Unanswered<T>()
    {
        _sent++;
        return Task.FromException<T>(new RedisTimeoutException(CommandFlags.None, "client timeout", CommandStatus.Sent));
    }
}
