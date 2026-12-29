using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The end of the last instance move sets an expiry on the marks of both servers, and deletes none: a next move may have read them.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class MarkLifecycleTests(TwoServerFixture fixture)
{
    private const string SecondToken = "fedcba9876543210fedcba9876543210";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_marks_expire_with_the_last_move_and_not_while_another_one_is_open(bool onSource)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await kit.SeedAsync();
        var marks = Marks(kit);
        var steps = Steps(rk, marks);
        (await rk.SeedPendAsync(kit.Group, InstanceRecoveryKit.Token, "inst", null, Ct)).Should().Be(ClaimOutcome.Done);
        await RaiseAsync(marks);
        var second = kit.Group + "b";
        var other = new ClaimValue(ClaimGrammar.Pending, SecondToken, InstanceMoveClaim.Descriptor, string.Empty).Text;
        await (onSource ? kit.RawSrc.HashSetAsync(rk.SrcClaimKey, "im:" + second, other) : kit.RawDst.HashSetAsync(rk.DstClaimKey, "imd:" + second, other));

        (await steps.ReleaseIdleAsync(kit.Group, InstanceRecoveryKit.Token, null, Ct)).Should().Be(ClaimOutcome.Done);

        (await ExpiringAsync(kit)).Should().Equal(false, false);

        await kit.RawSrc.HashSetAsync(rk.SrcClaimKey, "im:" + second, other);
        await kit.RawDst.HashSetAsync(rk.DstClaimKey, "imd:" + second, other);
        (await steps.ReleaseIdleAsync(second, SecondToken, null, Ct)).Should().Be(ClaimOutcome.Done);

        (await ExpiringAsync(kit)).Should().Equal(true, true);
    }

    [Fact]
    public async Task A_pend_that_is_given_back_lets_the_marks_expire()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        await rk.Kit.SeedAsync();
        var marks = Marks(rk.Kit);
        (await rk.SeedPendAsync(rk.Kit.Group, InstanceRecoveryKit.Token, "inst", null, Ct)).Should().Be(ClaimOutcome.Done);
        await RaiseAsync(marks);

        (await Steps(rk, marks).ReleasePendAsync(rk.Kit.Group, InstanceRecoveryKit.Token, Ct)).Should().BeTrue();

        (await ExpiringAsync(rk.Kit)).Should().Equal(true, true);
    }

    [Fact]
    public async Task The_upkeep_of_a_settled_claim_sets_no_expiry()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var marks = Marks(rk.Kit);
        await RaiseAsync(marks);

        await Steps(rk, marks).RemoveReplicaModesAsync(rk.Kit.Group, Ct);

        (await ExpiringAsync(rk.Kit)).Should().Equal(false, false);
    }

    [Fact]
    public async Task A_next_move_that_read_the_mark_before_the_last_one_ended_keeps_its_generation()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        await rk.Kit.SeedAsync();
        var marks = Marks(rk.Kit);
        IGenerationSource next = new MarkedGenerationSource(side => marks[side == RecordSide.Src ? 0 : 1], "n1", rk.Kit.Time);
        (await rk.SeedPendAsync(rk.Kit.Group, InstanceRecoveryKit.Token, "inst", null, Ct)).Should().Be(ClaimOutcome.Done);
        var before = await next.ReadPairAsync(Ct);

        (await Steps(rk, marks).ReleaseIdleAsync(rk.Kit.Group, InstanceRecoveryKit.Token, null, Ct)).Should().Be(ClaimOutcome.Done);

        (await ExpiringAsync(rk.Kit)).Should().Equal(true, true);
        (await next.ReadPairAsync(Ct)).Should().Be(before).And.NotBeNull();
        (await ExpiringAsync(rk.Kit)).Should().Equal(false, false);
    }

    private static MarkRecord[] Marks(TwoServerKit kit) =>
        [new(kit.RawSrc, kit.Placement.Names(RecordSide.Src).Mark), new(kit.RawDst, kit.Placement.Names(RecordSide.Dst).Mark)];

    private static AdmissionRecordingClaim Steps(InstanceRecoveryKit rk, MarkRecord[] marks) =>
        new(rk.Claim, TwoServerKit.App, rk.Kit.Generations, rk.Baselines, _ => rk.SrcClaim.ReadAsync(), null, rk.Tokens, rk.Modes) { Marks = marks };

    private static async Task RaiseAsync(MarkRecord[] marks)
    {
        foreach (var mark in marks)
        {
            var owner = await mark.OwnerAsync(Ct);
            (await mark.RaiseAsync(owner!, "run1", null, Ct)).Should().NotBeNull();
        }
    }

    // Per side, whether the mark has the expiry of one hour; null when it is gone.
    private static async Task<bool?[]> ExpiringAsync(TwoServerKit kit)
    {
        var states = new List<bool?>();
        foreach (var (database, side) in new[] { (kit.RawSrc, RecordSide.Src), (kit.RawDst, RecordSide.Dst) })
        {
            var key = kit.Placement.Names(side).Mark;
            var life = await database.KeyTimeToLiveAsync(key);
            states.Add(await database.KeyExistsAsync(key) ? life is { } left && left > TimeSpan.FromMinutes(59) && left <= TimeSpan.FromHours(1) : null);
        }

        return [.. states];
    }
}
