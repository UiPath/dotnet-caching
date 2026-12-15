using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class TwoServerLeaseTests(TwoServerFixture fixture)
{
    private static readonly TimeSpan TestLeaseTtl = TimeSpan.FromDays(365);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_instance_and_plain_dst_nodes_contend_for_one_lease_without_touching_the_src(bool useScripts)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstScripts: useScripts));
        var srcKey = kit.Placement.Names(RecordSide.Src).Lead(kit.Group);
        var dstKey = kit.Placement.Names(RecordSide.Dst).Lead(kit.Group);
        await kit.RawSrc.StringSetAsync(srcKey, "src-token");
        var options = new KeyMoveStateOptions { LeaseTtl = TestLeaseTtl };
        var instance = kit.Placement.CreateLeaderLease(kit.Group, options, kit.Time);
        var plain = new LeaderLease(new MoveScripts(kit.RawDst, useScripts, kit.DstCapabilities.Version), dstKey, options, kit.Time);

        (await instance.TryHoldAsync()).Should().BeTrue();
        (await kit.RawDst.KeyExpireAsync(dstKey, (TimeSpan?)null)).Should().BeTrue();
        (await plain.TryHoldAsync()).Should().BeFalse();
        (await kit.RawDst.StringGetAsync(dstKey)).Should().Be((RedisValue)instance.Token);

        kit.Time.Advance(TestLeaseTtl / 2);
        (await instance.TryHoldAsync()).Should().BeTrue();
        (await kit.RawDst.KeyExpireAsync(dstKey, (TimeSpan?)null)).Should().BeTrue();
        kit.Time.Advance(TestLeaseTtl / 2);
        instance.HoldsLease.Should().BeTrue();

        kit.Time.Advance(TestLeaseTtl / 2);
        instance.HoldsLease.Should().BeFalse();
        // Expire the persistent test key explicitly at the fake deadline.
        (await kit.RawDst.KeyDeleteAsync(dstKey)).Should().BeTrue();
        (await plain.TryHoldAsync()).Should().BeTrue();
        (await kit.RawDst.KeyExpireAsync(dstKey, (TimeSpan?)null)).Should().BeTrue();

        await instance.ReleaseAsync();
        (await kit.RawDst.StringGetAsync(dstKey)).Should().Be((RedisValue)plain.Token);
        (await kit.RawSrc.StringGetAsync(srcKey)).Should().Be((RedisValue)"src-token");
        await plain.ReleaseAsync();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Failed_dst_renewal_uses_only_the_time_earned_by_the_last_success(bool useScripts)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstScripts: useScripts));
        var src = InterceptingProxy.Wrap(kit.RawSrc, (method, _) =>
            method.Name == "get_Multiplexer" ? InterceptingProxy.Proceed : throw new TimeoutException("Src is down"));
        var dstDown = false;
        var dst = InterceptingProxy.Wrap(kit.RawDst, (_, _) => dstDown ? throw new TimeoutException("Dst is down") : InterceptingProxy.Proceed);
        using var views = MoveViews.Create(src, dst, kit.SrcPrefix);
        var placement = new MovePlacement(views, TwoServerKit.App, kit.LibraryPrefix, kit.SrcCapabilities, kit.DstCapabilities, dstCluster: false);
        var lease = placement.CreateLeaderLease(kit.Group, new KeyMoveStateOptions { LeaseTtl = TestLeaseTtl }, kit.Time);

        (await lease.TryHoldAsync()).Should().BeTrue("the Src is down");
        (await kit.RawDst.KeyExpireAsync(lease.Fence.Key, (TimeSpan?)null)).Should().BeTrue();
        kit.Time.Advance(TestLeaseTtl - TimeSpan.FromTicks(1));
        dstDown = true;
        var renew = () => lease.TryHoldAsync();
        await renew.Should().ThrowAsync<TimeoutException>().WithMessage("Dst is down");
        lease.HoldsLease.Should().BeTrue();

        kit.Time.Advance(TimeSpan.FromTicks(1));
        lease.HoldsLease.Should().BeFalse();
    }
}
