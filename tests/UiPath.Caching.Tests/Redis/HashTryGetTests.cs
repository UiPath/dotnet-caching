using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.MessagePack;
using UiPath.Caching.Policies;

namespace UiPath.Caching.Tests.Redis;

/// <summary>What <c>TryGetAsync</c> of a hash cache answers when a plain read answers an empty hash.</summary>
public class HashTryGetTests
{
    private const string Redis = KnownCacheProviderNames.Redis;
    private const string Layered = KnownCacheProviderNames.InMemoryRedis;
    private const int CallsToOpen = 2;
    private static readonly CacheKey Key = "orders:42";
    private static readonly HashEntry[] OneField = [new("a", "\"1\"")];

    private readonly IDatabase _database = Substitute.For<IDatabase>();
    private readonly IRedisConnector _redis = Substitute.For<IRedisConnector>();
    private Func<Task<HashEntry[]>> _reply = static () => Task.FromResult(OneField);
    private bool _connected = true;
    private int _reads;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(Redis)]
    [InlineData(Layered)]
    public async Task A_hash_that_is_there_is_found_with_its_entry(string provider)
    {
        using var host = Host();

        var read = await Hashes(host, provider).TryGetAsync<string>(Key, Ct);

        read.Outcome.Should().Be(SnapshotOutcome.Found);
        read.Entry!.Value.Should().BeEquivalentTo(new Dictionary<string, string?> { ["a"] = "1" });
        read.Entry.Expiration.Should().Be(DateTimeOffset.MaxValue);
    }

    [Theory]
    [InlineData(Redis)]
    [InlineData(Layered)]
    public async Task A_hash_cached_empty_is_found_with_no_field(string provider)
    {
        using var host = Host();
        _reply = static () => Task.FromResult<HashEntry[]>([new("_metadata_", RedisValue.EmptyString)]);

        var read = await Hashes(host, provider).TryGetAsync<string>(Key, Ct);

        read.Outcome.Should().Be(SnapshotOutcome.Found);
        read.Entry!.Value.Should().BeEmpty();
    }

    [Theory]
    [InlineData(Redis)]
    [InlineData(Layered)]
    [InlineData(KnownCacheProviderNames.InMemory)]
    public async Task A_key_with_no_hash_is_absent(string provider)
    {
        using var host = Host();
        _reply = static () => Task.FromResult<HashEntry[]>([]);

        (await Hashes(host, provider).TryGetAsync<string>(Key, Ct)).Should().Be(new SnapshotRead<IDictionary<string, string?>>(SnapshotOutcome.Absent, null));
    }

    [Theory]
    [InlineData(Redis, false)]
    [InlineData(Layered, false)]
    [InlineData(Layered, true)]
    public async Task A_read_that_fails_is_not_absent(string provider, bool canCancel)
    {
        using var host = Host();
        _reply = Fails;

        (await Hashes(host, provider).TryGetAsync<string>(Key, canCancel ? Ct : CancellationToken.None))
            .Should().Be(new SnapshotRead<IDictionary<string, string?>>(SnapshotOutcome.Failed, null));
        (await Hashes(host, provider).GetAsync<string>(Key, Ct)).Should().BeEmpty("the plain read answers as before");
    }

    [Theory]
    [InlineData(Redis)]
    [InlineData(Layered)]
    public async Task A_read_with_no_connection_is_not_absent(string provider)
    {
        using var host = Host();
        _connected = false;

        (await Hashes(host, provider).TryGetAsync<string>(Key, Ct)).Outcome.Should().Be(SnapshotOutcome.Failed);
        _reads.Should().Be(0);
    }

    [Theory]
    [InlineData(Redis)]
    [InlineData(Layered)]
    public async Task A_read_that_an_open_circuit_keeps_back_is_not_absent(string provider)
    {
        using var host = Host();
        _reply = Fails;
        for (var i = 0; i < CallsToOpen; i++)
        {
            await Hashes(host, provider).TryGetAsync<string>(Key, Ct);
        }

        (await Hashes(host, provider).TryGetAsync<string>(Key, Ct)).Outcome.Should().Be(SnapshotOutcome.Failed);
        _reads.Should().Be(CallsToOpen, "the last read was not sent");
    }

    [Theory]
    [InlineData(Redis, "_tags_", "")]
    [InlineData(Layered, "_tags_", "")]
    [InlineData(Redis, "a", "\u001ea")]
    [InlineData(Layered, "a", "\u001ea")]
    public async Task A_hash_with_the_tags_field_or_an_unknown_format_is_unreadable(string provider, string field, string value)
    {
        using var host = Host();
        _reply = () => Task.FromResult<HashEntry[]>([.. OneField.Where(f => f.Name != field), new(field, value)]);

        (await Hashes(host, provider).TryGetAsync<string>(Key, Ct))
            .Should().Be(new SnapshotRead<IDictionary<string, string?>>(SnapshotOutcome.Unreadable, null));
    }

    [Theory]
    [InlineData(Redis, false)]
    [InlineData(Layered, false)]
    [InlineData(Redis, true)]
    [InlineData(Layered, true)]
    public async Task A_field_that_does_not_deserialize_makes_the_hash_unreadable(string provider, bool jsonOnly)
    {
        using var host = Host(jsonOnly);
        _reply = static () => Task.FromResult<HashEntry[]>([.. OneField, new("b", "{broken")]);

        (await Hashes(host, provider).TryGetAsync<string>(Key, Ct))
            .Should().Be(new SnapshotRead<IDictionary<string, string?>>(SnapshotOutcome.Unreadable, null));
        (await Hashes(host, provider).GetAsync<string>(Key, Ct)).Should().BeEmpty("the plain read answers as before");
    }

    [Theory]
    [InlineData(Redis, true)]
    [InlineData(Redis, false)]
    [InlineData(Layered, true)]
    [InlineData(Layered, false)]
    [InlineData(KnownCacheProviderNames.InMemory, true)]
    public async Task A_cancelled_read_throws(string provider, bool connected)
    {
        using var host = Host();
        _connected = connected;
        var read = async () => await Hashes(host, provider).TryGetAsync<string>(Key, new CancellationToken(canceled: true));

        await read.Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task A_local_copy_answers_with_no_read_of_Redis()
    {
        // With broadcast, a copy kept while the topic still subscribes is dropped.
        using var host = Host(broadcast: false);
        var hashes = Hashes(host, Layered);
        await hashes.TryGetAsync<string>(Key, Ct);
        _reply = Fails;

        var read = await hashes.TryGetAsync<string>(Key, Ct);

        read.Outcome.Should().Be(SnapshotOutcome.Found);
        read.Entry!.Value.Should().ContainKey("a");
        _reads.Should().Be(1);
    }

    [Fact]
    public async Task The_typed_cache_and_the_interpolated_key_give_the_same_answer()
    {
        using var host = Host();
        var typed = host.GetRequiredService<IHashCache<string>>();
        var hashes = Hashes(host, Redis);
        const int id = 42;

        (await typed.TryGetAsync(Key, Ct)).Outcome.Should().Be(SnapshotOutcome.Found);
        (await typed.TryGetAsync($"orders:{id}", Ct)).Outcome.Should().Be(SnapshotOutcome.Found);
        (await hashes.TryGetAsync<string>($"orders:{id}", null, Ct)).Outcome.Should().Be(SnapshotOutcome.Found);

        _reply = Fails;
        (await typed.TryGetAsync("orders:43", Ct)).Outcome.Should().Be(SnapshotOutcome.Failed);
        (await typed.TryGetAsync($"orders:{id + 1}", Ct)).Outcome.Should().Be(SnapshotOutcome.Failed);
        (await hashes.TryGetAsync<string>($"orders:{id + 1}", null, Ct)).Outcome.Should().Be(SnapshotOutcome.Failed);
    }

    [Fact]
    public async Task A_cache_that_cannot_tell_says_so()
    {
        var untyped = async () => await Substitute.For<IHashCache>().TryGetAsync<string>(Key, null, Ct);
        var typed = async () => await Substitute.For<IHashCache<string>>().TryGetAsync(Key, Ct);

        await untyped.Should().ThrowAsync<NotSupportedException>();
        await typed.Should().ThrowAsync<NotSupportedException>();
    }

    private static Task<HashEntry[]> Fails() =>
        Task.FromException<HashEntry[]>(new RedisTimeoutException(CommandFlags.None, "client timeout", CommandStatus.Sent));

    private static IHashCache Hashes(IServiceProvider host, string provider) => host.GetRequiredService<ICacheFactory>().CreateHashCache(provider);

    private ServiceProvider Host(bool jsonOnly = false, bool broadcast = true)
    {
        _database.KeyTimeToLiveAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns((TimeSpan?)null);
        _database.HashGetAllAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(_ =>
        {
            _reads++;
            return _reply();
        });
        _redis.IsConnected.Returns(_ => _connected);
        _redis.Version.Returns(new Version(7, 0));
        _redis.Database.Returns(_database);

        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Caching:KeyNamespace"] = "app",
            ["Caching:BroadcastEnabled"] = broadcast ? "true" : "false",
        }).Build();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(_redis);
        services.AddCaching(configuration, b =>
        {
            b.AddRedis(static o => o.CacheNullValues = true).AddBroadcast().AddInMemoryRedis().AddMemory();
            if (!jsonOnly)
            {
                b.AddMessagePackSerializer();
            }
        });
        services.Configure<ResilienceOptions>(static o =>
        {
            o.RetryCount = 0;
            o.ExceptionsAllowedBeforeBreaking = CallsToOpen;
            o.DurationOfBreak = TimeSpan.FromDays(1);
        });
        return services.BuildServiceProvider();
    }
}
