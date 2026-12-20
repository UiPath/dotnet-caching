using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// A key under an allowed prefix is never one a registered cache may move. A cache's scan that returns one is a conflict: the pass fails, the mover says so, and the key is neither moved nor counted as drained.
public sealed partial class InstanceMoverTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_key_under_an_allowed_prefix_that_a_cache_scan_returns_fails_every_pass_and_is_never_copied_deleted_or_certified(bool reverse)
    {
        await using var kit = await OpenAsync(scripts: true, reverse);
        await AcknowledgeAsync(kit);
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        var conflict = kit.LibraryPrefix + "c1:lib:1";
        var move = kit.LibraryPrefix + "c1:move";
        await Raw(kit, source).StringSetAsync(Data(kit, source, conflict), "factory");
        await Raw(kit, source).StringSetAsync(Data(kit, source, move), "moved");
        await StorePrefixAsync(kit, kit.LibraryPrefix + "c1:lib:");

        var run = Run(kit);
        var ended = await run.PassesAsync(3);

        ended.Should().OnlyContain(step => step.Ended!.Failed == 1, "each pass fails on the conflicting key and on nothing else");
        run.Mover.Certificate.Should().BeNull();
        run.Reports.Should().ContainSingle(report => report.Kind == InstanceMover.PrefixConflictAlert).Which.Detail.Should().Be($"{kit.Group}:1");
        (await Raw(kit, target).StringGetAsync(Data(kit, target, move))).Should().Be((RedisValue)"moved");
        (await Raw(kit, source).StringGetAsync(Data(kit, source, conflict))).Should().Be((RedisValue)"factory", "the key is not deleted");
        (await Raw(kit, target).KeyExistsAsync(Data(kit, target, conflict))).Should().BeFalse("the key is not copied");
    }

    [Fact]
    public async Task A_routed_value_written_only_on_the_destination_under_an_allowed_prefix_keeps_a_reverse_move_from_draining()
    {
        await using var kit = await OpenAsync(scripts: true, reverse: true);
        await AcknowledgeAsync(kit);
        var only = kit.LibraryPrefix + "c1:lib:only";
        await kit.RawDst.StringSetAsync(Data(kit, RecordSide.Dst, only), "its-only-copy");
        await StorePrefixAsync(kit, kit.LibraryPrefix + "c1:lib:");

        var run = Run(kit);
        await run.PassesAsync(3);

        run.Mover.Certificate.Should().BeNull("a reverse pass that skipped the key would certify zero residue and let the destination purge delete its only copy");
        (await kit.RawDst.StringGetAsync(Data(kit, RecordSide.Dst, only))).Should().Be((RedisValue)"its-only-copy");
        (await kit.RawSrc.KeyExistsAsync(Data(kit, RecordSide.Src, only))).Should().BeFalse();
    }

    [Fact]
    public async Task A_key_outside_the_allowed_prefixes_moves_and_drains_as_before()
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        var move = kit.LibraryPrefix + "c1:libx";
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, move), "moved");
        await StorePrefixAsync(kit, kit.LibraryPrefix + "c1:lib:");

        var run = Run(kit);
        await run.UntilAsync(InstanceMoverStepKind.Drained);

        (await kit.RawDst.StringGetAsync(Data(kit, RecordSide.Dst, move))).Should().Be((RedisValue)"moved");
        run.Reports.Should().NotContain(report => report.Kind == InstanceMover.PrefixConflictAlert);
    }

    // The start's record with one prefix on both sides, as a factory cache gives it.
    private static async Task StorePrefixAsync(TwoServerKit kit, string prefix)
    {
        var value = "v2:|" + Convert.ToHexString(System.Text.Encoding.UTF8.GetBytes(prefix));
        await kit.WriteAllowedAsync(keys: (value, value));
    }
}
