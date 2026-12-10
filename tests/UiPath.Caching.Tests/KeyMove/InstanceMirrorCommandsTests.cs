using StackExchange.Redis;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Tests.KeyMove;

/// <summary>The operator drops an instance move's destination mirror only after the source authority of the same move settled.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMirrorCommandsTests(TwoServerFixture fixture)
{
    private const string Token = "0123456789abcdef0123456789abcdef";
    private const string Next = "fedcba9876543210fedcba9876543210";
    private const string Confirm = "n";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("idle", "7:S0")]
    [InlineData("closed", "7:S5")]
    public async Task A_mirror_left_open_after_a_lost_state_is_dropped_once_the_source_authority_settled(string status, string cert)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await WriteAsync(kit, RecordSide.Src, $"{status}|{Token}|inst|{cert}");
        var mirror = await WriteAsync(kit, RecordSide.Dst, $"open|{Token}|inst|");
        var commands = Commands(kit);
        (await commands.ReadAsync(kit.Group)).Should().Be(mirror, "the operator reads the mirror the release acts on");

        (await commands.ReleaseAsync(kit.Group, mirror, Confirm, Ct)).Should().Be(ClaimCommandOutcome.Done);

        (await ReadAsync(kit, RecordSide.Dst)).Should().BeNull();
        (await commands.ReadAsync(kit.Group)).Should().BeNull();
    }

    [Theory]
    [InlineData("open", "")]
    [InlineData("open", "7:S0")]
    [InlineData("pend", "")]
    [InlineData("closed", "")]
    [InlineData(null, "")]
    public async Task A_mirror_stays_while_the_source_authority_is_not_settled(string? status, string cert)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        if (status is not null)
        {
            await WriteAsync(kit, RecordSide.Src, $"{status}|{Token}|inst|{cert}");
        }

        var mirror = await WriteAsync(kit, RecordSide.Dst, $"open|{Token}|inst|");

        (await Commands(kit).ReleaseAsync(kit.Group, mirror, Confirm, Ct)).Should().Be(ClaimCommandOutcome.Refused);

        (await ReadAsync(kit, RecordSide.Dst)).Should().Be(mirror);
    }

    [Fact]
    public async Task A_mirror_of_a_later_move_than_the_settled_authority_stays()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await WriteAsync(kit, RecordSide.Src, $"idle|{Token}|inst|7:S0");
        var mirror = await WriteAsync(kit, RecordSide.Dst, $"open|{Next}|inst|");

        (await Commands(kit).ReleaseAsync(kit.Group, mirror, Confirm, Ct)).Should().Be(ClaimCommandOutcome.Refused);

        (await ReadAsync(kit, RecordSide.Dst)).Should().Be(mirror);
    }

    [Fact]
    public async Task A_mirror_written_after_the_authority_read_survives_the_drop()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await WriteAsync(kit, RecordSide.Src, $"idle|{Token}|inst|7:S0");
        var shown = await WriteAsync(kit, RecordSide.Dst, $"open|{Token}|inst|");
        var later = $"open|{Next}|inst|";
        var src = kit.Conns.Claim(RecordSide.Src, kit.Placement, kit.SrcCapabilities);
        var commands = new InstanceMirrorCommands(
            async () =>
            {
                var authority = await src.ReadAsync();
                await WriteAsync(kit, RecordSide.Dst, later);
                return authority;
            },
            kit.Conns.Claim(RecordSide.Dst, kit.Placement, kit.DstCapabilities));

        (await commands.ReleaseAsync(kit.Group, shown, Confirm, Ct)).Should().Be(ClaimCommandOutcome.Changed);

        (await ReadAsync(kit, RecordSide.Dst)).Should().Be(later);
    }

    [Theory]
    [InlineData("open|" + Next + "|inst|", "Refused")]
    [InlineData("closed|" + Token + "|inst|7:S0", "Changed")]
    [InlineData("not a claim", "Refused")]
    public async Task A_wrong_expected_value_leaves_the_mirror(string expected, string outcome)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await WriteAsync(kit, RecordSide.Src, $"idle|{Token}|inst|7:S0");
        var mirror = await WriteAsync(kit, RecordSide.Dst, $"open|{Token}|inst|");

        (await Commands(kit).ReleaseAsync(kit.Group, expected, Confirm, Ct)).Should().Be(Enum.Parse<ClaimCommandOutcome>(outcome));

        (await ReadAsync(kit, RecordSide.Dst)).Should().Be(mirror);
    }

    [Fact]
    public async Task An_instance_move_refuses_to_certify_its_mirror()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await WriteAsync(kit, RecordSide.Src, $"open|{Token}|inst|");
        var mirror = await WriteAsync(kit, RecordSide.Dst, $"open|{Token}|inst|");

        (await Commands(kit).CertifyAsync(kit.Group, mirror, Confirm, Ct)).Should().Be(ClaimCommandOutcome.Refused);

        (await ReadAsync(kit, RecordSide.Dst)).Should().Be(mirror);
    }

    private static InstanceMirrorCommands Commands(TwoServerKit kit) =>
        new(kit.Conns.Claim(RecordSide.Src, kit.Placement, kit.SrcCapabilities).ReadAsync, kit.Conns.Claim(RecordSide.Dst, kit.Placement, kit.DstCapabilities));

    private static string Field(TwoServerKit kit, RecordSide side) => (side == RecordSide.Src ? "im:" : "imd:") + kit.Group;

    private static IDatabase Raw(TwoServerKit kit, RecordSide side) => side == RecordSide.Src ? kit.RawSrc : kit.RawDst;

    private static async Task<string> WriteAsync(TwoServerKit kit, RecordSide side, string value)
    {
        await Raw(kit, side).HashSetAsync(kit.Placement.Claim(side).Key, Field(kit, side), value);
        return value;
    }

    private static async Task<string?> ReadAsync(TwoServerKit kit, RecordSide side) =>
        await Raw(kit, side).HashGetAsync(kit.Placement.Claim(side).Key, Field(kit, side));
}
