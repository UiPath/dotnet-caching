using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;
using UiPath.Caching.Redis;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Redis;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class RedisCacheHoldsTests(RedisContainerFixture fixture)
{
    private static readonly CachePolicy Registered = new() { Serializer = new SerializerPolicy { Write = "registered" } };
    private static readonly CachePolicy Throwing = new() { Serializer = new SerializerPolicy { Write = "throwing" } };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("value", false)]
    [InlineData("value", true)]
    [InlineData(null, false)]
    public async Task It_is_true_for_the_bytes_of_the_same_value(string? value, bool registered)
    {
        using var provider = Build();
        var policy = registered ? Registered : null;
        var (tier, stamp) = await StampAsync(provider, value, policy);

        tier.Holds(stamp, value, policy).Should().BeTrue();
    }

    [Fact]
    public async Task It_is_false_for_another_value()
    {
        using var provider = Build();
        var (tier, stamp) = await StampAsync(provider, "held");

        tier.Holds(stamp, "other", null).Should().BeFalse();
    }

    [Theory]
    [InlineData("value", false)]
    [InlineData("value", true)]
    [InlineData(null, false)]
    public void Holds_compares_the_inner_value_of_a_frame(string? value, bool windowed)
    {
        using var provider = Build();
        var cache = Cache(provider);
        var tier = (IStampedTier)cache;
        var inner = value is null ? [] : ((IByteCodecCache)cache).Encode(value, null);
        var validators = EntryValidators.From("\"e\"", null);
        var framed = EntryFrame.Write(inner, DateTimeOffset.FromUnixTimeSeconds(4_000_000_000), windowed ? TimeSpan.FromMinutes(1) : TimeSpan.Zero, validators);
        object stamp = (StackExchange.Redis.RedisValue)framed;

        tier.Holds(stamp, value, null).Should().BeTrue();
        tier.Holds(stamp, "other", null).Should().BeFalse();
    }

    [Fact]
    public void It_is_false_for_a_null_stamp()
    {
        using var provider = Build();
        var tier = (IStampedTier)Cache(provider);

        tier.Holds<string>(null, null, null).Should().BeFalse();
    }

    [Fact]
    public async Task It_is_false_when_the_serializer_throws()
    {
        using var provider = Build();
        var (tier, stamp) = await StampAsync(provider, "held");

        tier.Holds(stamp, "held", Throwing).Should().BeFalse();
    }

    private static ICache Cache(ServiceProvider provider) =>
        provider.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis);

    private static async Task<(IStampedTier Tier, object Stamp)> StampAsync(ServiceProvider provider, string? value, CachePolicy? policy = null)
    {
        var cache = Cache(provider);
        var tier = (IStampedTier)cache;
        CacheKey key = new($"holds-{Guid.NewGuid():N}");
        (await cache.SetAsync(key, value, policy, Ct)).Should().BeTrue();
        var (snapshot, stamp) = await tier.ReadStampedAsync<string>(key, policy, Ct);
        snapshot.Outcome.Should().Be(SnapshotOutcome.Found);
        stamp.Should().NotBeNull();
        return (tier, stamp!);
    }

    private ServiceProvider Build()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 to run.");
        return new ServiceCollection()
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString);
                    b.AddRedis(o =>
                    {
                        o.CacheNullValues = true;
                        o.FormatNegotiation.Mode = FormatNegotiationMode.Force;
                    });
                    b.AddValueSerializer("registered", [0x10], _ => new PassthroughValueSerializer(0x10));
                    b.AddValueSerializer("throwing", [0x11], _ => new ThrowingValueSerializer(0x11));
                },
                o => o.KeyNamespace = "holds")
            .BuildServiceProvider();
    }
}
