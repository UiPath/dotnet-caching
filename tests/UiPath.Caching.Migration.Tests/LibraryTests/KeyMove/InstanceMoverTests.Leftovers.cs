using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// A leftover in-place key that a start tolerated lies outside every scan of the move, so the mover never selects, copies or deletes it. The sweep after Done reuses the mover and is covered in InstanceMoverTests.Sweep.
public sealed partial class InstanceMoverTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_tolerated_leftover_outside_every_scan_is_never_selected_copied_or_deleted_and_the_drain_still_certifies(bool typed)
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        const string leftover = "legacy:orders:42";
        const string leftoverHash = "legacy:orders:43";
        var owned = kit.LibraryPrefix + "c1:owned";
        await kit.RawSrc.StringSetAsync(owned, "v1");
        await kit.RawSrc.StringSetAsync(leftover, "old", TimeSpan.FromHours(1));
        await kit.RawSrc.HashSetAsync(leftoverHash, "f", "old");
        await kit.RawSrc.KeyExpireAsync(leftoverHash, TimeSpan.FromHours(1));
        var run = Run(kit, typed: typed, owned: kit.LibraryPrefix + "c1:", scans: [new MoveScan(kit.LibraryPrefix + "*", KeyMoveKind.String), new MoveScan(kit.LibraryPrefix + "*", KeyMoveKind.Hash)]);

        var steps = await run.UntilAsync(InstanceMoverStepKind.Drained);

        steps.First(step => step.Kind == InstanceMoverStepKind.PassEnded).Ended.Should().Be(new InstanceMoverPass(Confirming: false, Counted: true, Restarts: 0, Moved: 1, Failed: 0), "only the owned key is selected");
        steps[^1].Ended.Should().Be(new InstanceMoverPass(Confirming: true, Counted: true, Restarts: 0, Moved: 0, Failed: 0));
        run.Mover.Certificate.Should().NotBeNull("the leftovers are no part of the drain");
        run.ScanArguments.Should().NotBeEmpty().And.OnlyContain(arguments => ((string)arguments[2]).EndsWith(kit.LibraryPrefix + "*", StringComparison.Ordinal), "every scan of the move is under the library prefix, so none can match the leftovers");
        (await kit.RawDst.StringGetAsync(owned)).Should().Be((RedisValue)"v1");
        (await kit.RawSrc.KeyExistsAsync(owned)).Should().BeFalse();
        (await kit.RawSrc.StringGetAsync(leftover)).Should().Be((RedisValue)"old");
        (await kit.RawSrc.HashGetAsync(leftoverHash, "f")).Should().Be((RedisValue)"old");
        (await kit.RawSrc.KeyTimeToLiveAsync(leftover)).Should().NotBeNull("the mover never touched the expiry");
        (await kit.RawSrc.KeyTimeToLiveAsync(leftoverHash)).Should().NotBeNull();
        (await kit.RawDst.KeyExistsAsync(leftover)).Should().BeFalse();
        (await kit.RawDst.KeyExistsAsync(leftoverHash)).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_tolerated_unclaimed_leftover_inside_the_library_prefix_but_outside_every_scan_stays_on_the_source_with_its_expiry(bool typed)
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        var leftover = kit.LibraryPrefix + "orphan:1";
        var leftoverHash = kit.LibraryPrefix + "orphan:2";
        var owned = kit.LibraryPrefix + "c1:owned";
        await kit.RawSrc.StringSetAsync(owned, "v1");
        await kit.RawSrc.StringSetAsync(leftover, "old", TimeSpan.FromHours(1));
        await kit.RawSrc.HashSetAsync(leftoverHash, "f", "old");
        await kit.RawSrc.KeyExpireAsync(leftoverHash, TimeSpan.FromHours(1));
        var run = Run(kit, typed: typed, owned: kit.LibraryPrefix + "c1:", scans: [new MoveScan(kit.LibraryPrefix + "c1:*", KeyMoveKind.String), new MoveScan(kit.LibraryPrefix + "c1:*", KeyMoveKind.Hash)]);

        var steps = await run.UntilAsync(InstanceMoverStepKind.Drained);

        steps.First(step => step.Kind == InstanceMoverStepKind.PassEnded).Ended.Should().Be(new InstanceMoverPass(Confirming: false, Counted: true, Restarts: 0, Moved: 1, Failed: 0), "only the owned key is selected");
        steps[^1].Ended.Should().Be(new InstanceMoverPass(Confirming: true, Counted: true, Restarts: 0, Moved: 0, Failed: 0));
        run.Mover.Certificate.Should().NotBeNull("the unclaimed leftovers are no part of the drain");
        run.ScanArguments.Should().NotBeEmpty().And.OnlyContain(arguments => ((string)arguments[2]).EndsWith(kit.LibraryPrefix + "c1:*", StringComparison.Ordinal), "no scan of the move can match an unclaimed key");
        (await kit.RawDst.StringGetAsync(owned)).Should().Be((RedisValue)"v1");
        (await kit.RawSrc.KeyExistsAsync(owned)).Should().BeFalse();
        (await kit.RawSrc.StringGetAsync(leftover)).Should().Be((RedisValue)"old");
        (await kit.RawSrc.HashGetAsync(leftoverHash, "f")).Should().Be((RedisValue)"old");
        (await kit.RawSrc.KeyTimeToLiveAsync(leftover)).Should().NotBeNull("the mover never touched the expiry");
        (await kit.RawSrc.KeyTimeToLiveAsync(leftoverHash)).Should().NotBeNull();
        (await kit.RawDst.KeyExistsAsync(leftover)).Should().BeFalse();
        (await kit.RawDst.KeyExistsAsync(leftoverHash)).Should().BeFalse();
    }
}
