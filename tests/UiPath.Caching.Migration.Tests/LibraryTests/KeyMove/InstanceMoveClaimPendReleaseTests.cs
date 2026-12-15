using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>A start refused after its PEND deletes that pend on both instances, and nothing a later write left.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveClaimPendReleaseTests(TwoServerFixture fixture)
{
    private const string Token = "0123456789abcdef0123456789abcdef";
    private const string Later = "fedcba9876543210fedcba9876543210";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_refused_start_releases_its_own_pend_on_both_instances()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var claim = Claim(kit, leased: true);
        (await claim.PendAsync(kit.Group, Token, InstanceMoveClaim.Descriptor, null, Ct)).Should().Be(ClaimOutcome.Done);

        (await claim.ReleasePendAsync(kit.Group, Token, Ct)).Should().BeTrue();

        (await ReadAsync(kit, RecordSide.Src)).Should().BeNull();
        (await ReadAsync(kit, RecordSide.Dst)).Should().BeNull();
    }

    [Theory]
    [InlineData("pend", Later)]
    [InlineData("open", Token)]
    public async Task A_claim_written_since_the_pend_survives_its_release(string status, string token)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var later = $"{status}|{token}|inst|";
        await WriteAsync(kit, RecordSide.Src, later);
        await WriteAsync(kit, RecordSide.Dst, later);

        (await Claim(kit, leased: true).ReleasePendAsync(kit.Group, Token, Ct)).Should().BeTrue();

        (await ReadAsync(kit, RecordSide.Src)).Should().Be(later);
        (await ReadAsync(kit, RecordSide.Dst)).Should().Be(later);
    }

    [Fact]
    public async Task A_node_that_lost_the_lease_leaves_the_pend()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var pend = $"pend|{Token}|inst|";
        await WriteAsync(kit, RecordSide.Src, pend);
        await WriteAsync(kit, RecordSide.Dst, pend);

        (await Claim(kit, leased: false).ReleasePendAsync(kit.Group, Token, Ct)).Should().BeFalse();

        (await ReadAsync(kit, RecordSide.Src)).Should().Be(pend);
        (await ReadAsync(kit, RecordSide.Dst)).Should().Be(pend);
    }

    [Fact]
    public async Task A_source_that_cannot_be_reached_leaves_the_pend_and_reports_it_not_released()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var pend = $"pend|{Token}|inst|";
        await WriteAsync(kit, RecordSide.Dst, pend);
        var down = InterceptingProxy.Wrap(kit.RawSrc, (method, _) => method.ReturnType == typeof(Task<RedisResult>)
            ? Task.FromException<RedisResult>(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "down"))
            : InterceptingProxy.Proceed);
        var claim = new InstanceMoveClaim(
            new ClaimStore(down, kit.Placement.Claim(RecordSide.Src).Key, useScripts: true, kit.SrcCapabilities.Version),
            kit.Conns.Claim(RecordSide.Dst, kit.Placement, kit.DstCapabilities),
            kit.Generations,
            kit.Time,
            kit.Options,
            _ => true,
            null);

        (await claim.ReleasePendAsync(kit.Group, Token, Ct)).Should().BeFalse();

        (await ReadAsync(kit, RecordSide.Dst)).Should().Be(pend, "the mirror goes only after its source");
    }

    [Fact]
    public async Task The_driver_claim_of_an_instance_node_releases_the_pend_through_its_admission_recorder()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        IMoveClaim claim = rk.Steps;
        await WriteAsync(kit, RecordSide.Src, $"pend|{Token}|inst|");
        await WriteAsync(kit, RecordSide.Dst, $"pend|{Token}|inst|");

        (await claim.ReleasePendAsync(kit.Group, Token, Ct)).Should().BeTrue();

        (await ReadAsync(kit, RecordSide.Src)).Should().BeNull();
        (await ReadAsync(kit, RecordSide.Dst)).Should().BeNull();
    }

    [Fact]
    public async Task A_claim_with_no_pend_of_its_own_has_nothing_to_release()
    {
        IMoveClaim claim = new FakeMoveClaim();

        (await claim.ReleasePendAsync("g", Token, Ct)).Should().BeTrue();
    }

    private static InstanceMoveClaim Claim(TwoServerKit kit, bool leased) => new(
        kit.Conns.Claim(RecordSide.Src, kit.Placement, kit.SrcCapabilities),
        kit.Conns.Claim(RecordSide.Dst, kit.Placement, kit.DstCapabilities),
        kit.Generations,
        kit.Time,
        kit.Options,
        _ => leased,
        null);

    private static string Field(TwoServerKit kit, RecordSide side) => (side == RecordSide.Src ? "im:" : "imd:") + kit.Group;

    private static IDatabase Raw(TwoServerKit kit, RecordSide side) => side == RecordSide.Src ? kit.RawSrc : kit.RawDst;

    private static Task<bool> WriteAsync(TwoServerKit kit, RecordSide side, string value) =>
        Raw(kit, side).HashSetAsync(kit.Placement.Claim(side).Key, Field(kit, side), value);

    private static async Task<string?> ReadAsync(TwoServerKit kit, RecordSide side) =>
        await Raw(kit, side).HashGetAsync(kit.Placement.Claim(side).Key, Field(kit, side));
}
