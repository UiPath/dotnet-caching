namespace UiPath.Caching.Tests;

public class CacheClearSurfaceTests
{
    [Fact]
    public async Task A_plain_mock_of_the_cache_accepts_a_clear()
    {
        var cache = Substitute.For<ICache<Item>>();
        await cache.ClearAsync(TestContext.Current.CancellationToken);
        await cache.Received(1).ClearAsync(TestContext.Current.CancellationToken);
    }

    public sealed record Item(string Name);
}
