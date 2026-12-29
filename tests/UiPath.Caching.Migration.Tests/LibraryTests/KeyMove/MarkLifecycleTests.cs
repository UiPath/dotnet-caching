using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The end of the last instance move removes the marks of both servers.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class MarkLifecycleTests(TwoServerFixture fixture)
{
    private const string SecondToken = "fedcba9876543210fedcba9876543210";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_marks_go_with_the_last_move_and_stay_while_another_one_is_open(bool onSource)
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

        (await CountAsync(marks)).Should().Be(2);

        await kit.RawSrc.HashSetAsync(rk.SrcClaimKey, "im:" + second, other);
        await kit.RawDst.HashSetAsync(rk.DstClaimKey, "imd:" + second, other);
        (await steps.ReleaseIdleAsync(second, SecondToken, null, Ct)).Should().Be(ClaimOutcome.Done);

        (await CountAsync(marks)).Should().Be(0);
    }

    [Fact]
    public async Task A_pend_that_is_given_back_removes_the_marks()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        await rk.Kit.SeedAsync();
        var marks = Marks(rk.Kit);
        (await rk.SeedPendAsync(rk.Kit.Group, InstanceRecoveryKit.Token, "inst", null, Ct)).Should().Be(ClaimOutcome.Done);
        await RaiseAsync(marks);

        (await Steps(rk, marks).ReleasePendAsync(rk.Kit.Group, InstanceRecoveryKit.Token, Ct)).Should().BeTrue();

        (await CountAsync(marks)).Should().Be(0);
    }

    [Fact]
    public async Task The_upkeep_of_a_settled_claim_leaves_the_mark_to_the_reads_of_the_next_start()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var marks = Marks(rk.Kit);
        await RaiseAsync(marks);

        await Steps(rk, marks).RemoveReplicaModesAsync(rk.Kit.Group, Ct);

        (await CountAsync(marks)).Should().Be(2);
        foreach (var mark in marks)
        {
            await mark.RemoveAsync(Ct);
        }
    }

    private static MarkRecord[] Marks(TwoServerKit kit) =>
        [new(kit.RawSrc, kit.Placement.Names(RecordSide.Src).Mark), new(kit.RawDst, kit.Placement.Names(RecordSide.Dst).Mark)];

    private static AdmissionRecordingClaim Steps(InstanceRecoveryKit rk, MarkRecord[] marks) =>
        new(rk.Claim, TwoServerKit.App, rk.Kit.Generations, rk.Baselines, _ => rk.SrcClaim.ReadAsync(), null, rk.Tokens, rk.Modes) { Marks = marks };

    private static async Task RaiseAsync(MarkRecord[] marks)
    {
        foreach (var mark in marks)
        {
            (await mark.RaiseAsync("run1", null, null, Ct)).Should().NotBeNull();
        }
    }

    private static async Task<int> CountAsync(MarkRecord[] marks)
    {
        var times = await Task.WhenAll(marks.Select(mark => mark.RaisedAtAsync(Ct)));
        return times.Count(time => !time.IsNull);
    }
}
