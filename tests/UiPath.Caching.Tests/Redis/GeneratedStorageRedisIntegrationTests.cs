using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;

namespace UiPath.Caching.Tests.Redis;

/// <summary>The Redis provider has no local tier, so it writes a generated value only when the generator asks for both tiers.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class GeneratedStorageRedisIntegrationTests(RedisContainerFixture fixture)
{
    private readonly ManualTimeProvider _time = new(fixture.TimeOrigin);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public static TheoryData<GeneratedStorage, bool, bool> Cases() => new()
    {
        { GeneratedStorage.Both, false, true },
        { GeneratedStorage.MemoryOnly, false, false },
        { GeneratedStorage.None, false, false },
        { GeneratedStorage.Both, true, true },
        { GeneratedStorage.MemoryOnly, true, false },
        { GeneratedStorage.None, true, false },
    };

    [Theory]
    [MemberData(nameof(Cases))]
    public async Task Only_a_value_for_both_tiers_is_written(GeneratedStorage storage, bool tombstones, bool written)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        using var provider = Build(tombstones);
        var cache = provider.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis);
        var key = $"it-{Guid.NewGuid():N}";

        var value = await cache.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromResult(new GeneratedValue<string>("v", _time.GetUtcNow().AddMinutes(10)) { Storage = storage }), Ct);

        value.Should().Be("v");
        (await cache.ContainsAsync<string>(key, Ct)).Should().Be(written);
    }

    private ServiceProvider Build(bool tombstones) =>
        new ServiceCollection().AddSingleton<TimeProvider>(_time)
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString);
                    b.AddRedis(o => o.RemoveTombstone = tombstones ? TimeSpan.FromSeconds(5) : null);
                },
                o => o.KeyNamespace = "generated-storage")
            .BuildServiceProvider();
}
