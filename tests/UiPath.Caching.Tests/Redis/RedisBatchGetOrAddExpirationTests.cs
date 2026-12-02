using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Config;
using UiPath.Caching.Policies;
using UiPath.Caching.Redis;
using UiPath.Caching.Serialization;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Tests.Redis;

public class RedisBatchGetOrAddExpirationTests(ITestContextAccessor testContextAccessor)
{
    private static readonly DateTimeOffset Start = new(2026, 12, 2, 10, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task Zero_expiration_throws_before_the_generator_runs()
    {
        var cache = Cache();
        var ran = false;
        var entries = new[] { new KeyValuePair<CacheKey, long>((CacheKey)"user:1", 1) };

        var act = async () => await cache.GetOrAddAsync<string, long>(
            entries,
            (states, _) =>
            {
                ran = true;
                return Task.FromResult(states.Select(s => new KeyValuePair<long, string?>(s, null)).ToArray());
            },
            TimeSpan.Zero,
            null,
            testContextAccessor.Current.CancellationToken);

        await act.Should().ThrowAsync<ArgumentOutOfRangeException>();
        ran.Should().BeFalse();
    }

    private static RedisCache Cache()
    {
        var connector = Substitute.For<IRedisConnector>();
        connector.IsConnected.Returns(true);
        connector.Version.Returns(new Version(7, 4));
        var pipelines = Substitute.For<IResiliencePipelineProvider>();
        pipelines.Get(Arg.Any<string>()).Returns(EmptyResiliencePipeline.Instance);
        return new RedisCache(
            connector,
            new SystemJsonByteSerializerProxy(),
            pipelines,
            NullTelemetryProvider.Instance,
            new RedisCacheOptions(),
            new CacheOptions { AppShortName = "test" },
            new DefaultCachePolicyFactory(null, null),
            new ManualTimeProvider(Start),
            NullLogger<RedisCache>.Instance);
    }
}
