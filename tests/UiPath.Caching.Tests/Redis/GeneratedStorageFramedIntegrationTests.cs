namespace UiPath.Caching.Tests.Redis;

/// <summary><see cref="GeneratedValue{T}.Storage"/> with entry frames: only a value for both tiers is written, and a value kept nowhere that skips fail-safe removes the expired copy a fallback would serve.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class GeneratedStorageFramedIntegrationTests(RedisContainerFixture fixture) : IAsyncDisposable
{
    private static readonly CachePolicy Policy = FrameWriteRig.Windowed();
    private static readonly TimeSpan RouteLife = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan NotFoundLife = TimeSpan.FromSeconds(30);

    private readonly FrameWriteRig _rig = new(fixture);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private DateTimeOffset Now => _rig.Manual.GetUtcNow();

    public ValueTask DisposeAsync() => _rig.DisposeAsync();

    [Theory]
    [InlineData(GeneratedStorage.Both, false, true)]
    [InlineData(GeneratedStorage.MemoryOnly, false, false)]
    [InlineData(GeneratedStorage.None, false, false)]
    [InlineData(GeneratedStorage.Both, true, true)]
    [InlineData(GeneratedStorage.MemoryOnly, true, false)]
    [InlineData(GeneratedStorage.None, true, false)]
    public async Task Only_a_value_for_both_tiers_is_written_as_a_frame(GeneratedStorage storage, bool layered, bool written)
    {
        var node = await _rig.NodeAsync();
        var cache = layered ? node.Layered : node.Cache;
        CacheKey key = $"framed:{Guid.NewGuid():N}";

        (await cache.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromResult(new GeneratedValue<string>("v", Now + RouteLife) { Storage = storage }), Policy, Ct)).Should().Be("v");

        (await node.Cache.ContainsAsync<string>(key, Ct)).Should().Be(written);
    }

    // The not-found example of choosing-a-get-or-add-overload.md, under a policy whose frames keep a stale window in Redis.
    [Theory]
    [InlineData(GeneratedStorage.MemoryOnly, false)]
    [InlineData(GeneratedStorage.None, false)]
    [InlineData(GeneratedStorage.MemoryOnly, true)]
    [InlineData(GeneratedStorage.None, true)]
    public async Task A_removed_route_does_not_come_back_after_a_not_found_that_skips_fail_safe(GeneratedStorage storage, bool layered)
    {
        var node = await _rig.NodeAsync(layered: o => o.CacheNullValues = true);
        var cache = layered ? node.Layered : node.Cache;
        CacheKey key = $"route:{Guid.NewGuid():N}";
        (await cache.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromResult(new GeneratedValue<string>("route", Now + RouteLife)), Policy, Ct)).Should().Be("route");
        _rig.Manual.Advance(RouteLife + TimeSpan.FromSeconds(1));

        var notFound = await cache.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromResult(new GeneratedValue<string>(null, Now + NotFoundLife) { Storage = storage, SkipFailSafe = true }), Policy, Ct);
        notFound.Should().BeNull();
        _rig.Manual.Advance(NotFoundLife + TimeSpan.FromSeconds(1));

        var act = async () => await cache.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromException<GeneratedValue<string>>(new InvalidOperationException("down")), Policy, Ct);
        await act.Should().ThrowAsync<InvalidOperationException>("the expired route in Redis was removed with the not-found answer, so no fallback serves it");
    }

    [Fact]
    public async Task The_checked_removal_takes_an_expired_copy_and_leaves_a_fresh_value()
    {
        var node = await _rig.NodeAsync();
        var tier = (IStaleCopyTier)node.Redis;
        var expiredId = Guid.NewGuid().ToString("N");
        CacheKey fresh = $"fresh:{Guid.NewGuid():N}";
        CacheKey expired = $"expired:{expiredId}";
        (await node.Cache.SetAsync(fresh, "v", Now + TimeSpan.FromHours(1), Policy, Ct)).Should().BeTrue();
        (await node.Cache.SetAsync(expired, "v", Now + RouteLife, Policy, Ct)).Should().BeTrue();
        var raw = _rig.Raw(expiredId);
        _rig.Manual.Advance(RouteLife + TimeSpan.FromSeconds(1));

        await tier.DropStaleCopyAsync<string>(fresh, Ct);
        await tier.DropStaleCopyAsync<string>(expired, Ct);

        (await node.Cache.ContainsAsync<string>(fresh, Ct)).Should().BeTrue("a fresh value is not an expired copy");
        (await _rig.Db.KeyExistsAsync(raw)).Should().BeFalse("the expired copy is gone from Redis");
    }
}
