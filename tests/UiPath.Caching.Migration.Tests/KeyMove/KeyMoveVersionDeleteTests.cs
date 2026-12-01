using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The client of another version runs the delete row of the state in force over that version's L and N, with its own fences.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveVersionDeleteTests(RedisFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Forward_the_other_version_deletes_its_L_and_N_and_replaces_its_own_fence(bool scripts)
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture, scripts);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3");
        await SeedAsync(kit);
        using var other = Other(kit, out _);

        (await other.RemoveAsync("k", Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.ExistsAsync(L1(kit))).Should().BeFalse();
        (await kit.ExistsAsync(N1(kit))).Should().BeFalse();
        (await kit.Db.KeyExistsAsync(kit.Names.ForwardFence(N1(kit)))).Should().BeTrue();
        (await kit.GetAsync(kit.L("k"))).Should().Be("own");
        (await kit.GetAsync(kit.N("k"))).Should().Be("own");
    }

    [Fact]
    public async Task In_reverse_the_other_version_deletes_its_N_and_replaces_the_reverse_fence_of_its_L()
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3", direction: "rev");
        await SeedAsync(kit);
        using var other = Other(kit, out _);

        (await other.RemoveAsync("k", Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.ExistsAsync(N1(kit))).Should().BeFalse();
        (await kit.ExistsAsync(L1(kit))).Should().BeFalse();
        (await kit.Db.KeyExistsAsync(kit.Names.ReverseFence(L1(kit)))).Should().BeTrue();
        (await kit.GetAsync(kit.N("k"))).Should().Be("own");
    }

    [Fact]
    public async Task Outside_a_move_the_other_version_deletes_through_its_plain_client()
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture);
        using var other = Other(kit, out var plain);

        (await other.RemoveAsync("k", Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        plain.Removes.Should().Be(1);
        kit.Plain.Removes.Should().Be(0);
    }

    [Fact]
    public async Task A_started_node_has_stamped_and_read_its_own_version_before_it_serves()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, versioned: true);

        host.VersionsAtStart.Should().Equal("v1", "v2");
    }

    [Fact]
    public async Task A_routed_delete_reaches_the_previous_version_and_every_version_the_node_read_from_the_durable_set()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, versioned: true);
        var versions = host.Names.Versions(MovingCacheHost.Group, MovingCacheHost.CacheId);
        await host.Db.SortedSetAddAsync(versions, "v3", host.Clock.GetUtcNow().ToUnixTimeMilliseconds());

        await host.StepVersionsAsync();

        host.DurableVersions.Should().Equal("v1", "v2", "v3");
        host.UnionOthers.Should().Equal("v1", "v3");
        foreach (var version in new[] { "v1", "v2", "v3" })
        {
            await host.Db.StringSetAsync(host.InPlaceOf("k", version), "x");
        }

        (await host.Cache.RemoveAsync(new CacheKey("k"), Ct)).Should().BeTrue();

        foreach (var version in new[] { "v1", "v2", "v3" })
        {
            (await host.Db.KeyExistsAsync(host.InPlaceOf("k", version))).Should().BeFalse(version);
        }
    }

    [Fact]
    public async Task A_leader_record_that_fails_still_lets_the_node_read_the_durable_set()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, versioned: true);

        // Starting the host moves the clock past the version loop's first poll; its step must end before this test's, or the two raise the same alert at once and the throttle keeps one.
        await host.VersionLoopIdleAsync();
        var versions = host.Names.Versions(MovingCacheHost.Group, MovingCacheHost.CacheId);
        var seed = host.Names.VersionSeed(MovingCacheHost.Group, MovingCacheHost.CacheId);
        await host.Db.SortedSetAddAsync(versions, "v3", host.Clock.GetUtcNow().ToUnixTimeMilliseconds());

        // A seed marker of the wrong type makes the leader's record fail.
        await host.Db.KeyDeleteAsync(seed);
        await host.Db.HashSetAsync(seed, "f", "x");

        await host.StepVersionsAsync();

        host.DurableVersions.Should().Equal("v1", "v2", "v3");
        host.Alerts.Should().Contain(a => a.Code == "versions_failed");
    }

    [Fact]
    public async Task A_router_clear_in_a_key_move_group_removes_every_live_version_and_leaves_dead_versions_and_other_caches()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, versioned: true);
        await host.Db.SortedSetAddAsync(host.Names.Versions(MovingCacheHost.Group, MovingCacheHost.CacheId), "v3", host.Clock.GetUtcNow().ToUnixTimeMilliseconds());
        await host.StepVersionsAsync();
        host.UnionOthers.Should().Equal("v1", "v3");
        var other = host.InPlaceOf("k", "v1").Replace("~v1,", "~v1~x,", StringComparison.Ordinal);
        foreach (var version in new[] { "v1", "v2", "v3", "v9" })
        {
            await host.Db.StringSetAsync(host.InPlaceOf("k", version), "x");
        }

        await host.Db.StringSetAsync(other, "x");

        await host.ClearAsync();

        foreach (var version in new[] { "v1", "v2", "v3" })
        {
            (await host.Db.KeyExistsAsync(host.InPlaceOf("k", version))).Should().BeFalse(version);
        }

        (await host.Db.KeyExistsAsync(host.InPlaceOf("k", "v9"))).Should().BeTrue("a dead version ages out");
        (await host.Db.KeyExistsAsync(other)).Should().BeTrue("another cache's key stays");
    }

    private static string L1(KeyMoveKit kit) => kit.L("k") + ":v1";

    private static string N1(KeyMoveKit kit) => kit.N("k") + ":v1";

    private static async Task SeedAsync(KeyMoveKit kit)
    {
        foreach (var key in new[] { kit.L("k"), kit.N("k"), L1(kit), N1(kit) })
        {
            await kit.Db.StringSetAsync(key, key == L1(kit) || key == N1(kit) ? "old" : "own");
        }
    }

    private static KeyMoveClient<Item> Other(KeyMoveKit kit, out PlainPathStub plain)
    {
        plain = new PlainPathStub();
        return KeyMoveClient<Item>.ForVersion(kit.Client.Parts, "v1", (key, v) => $"{kit.L(key)}:{v}", (key, v) => $"{kit.N(key)}:{v}", plain);
    }
}
