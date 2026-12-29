using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The leader's look at the marks after a move: they get their expiry while no group moves, and again after each later read of a generation.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class MarkExpiryTests(TwoServerFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task The_mark_of_a_key_move_expires_only_while_no_group_moves()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var (db, names, group) = (rk.Kit.RawDst, rk.Kit.Placement.Names(RecordSide.Dst), rk.Kit.Group);
        var mark = new MarkRecord(db, names.Mark);
        var store = new ClaimStore(db, names.Claim(group), true, new Version(7, 0));
        var alerts = new List<string>();
        var claim = new RouterMoveClaim(store, db, rk.Tokens, new KeyMoveStateOptions(), rk.Kit.Time, alert => alerts.Add(alert.Code)) { Marks = [mark] };

        await CheckAsync(
            claim,
            group,
            [mark],
            (moved, value) => value is null ? db.HashDeleteAsync(store.Key, "rt:" + moved) : db.HashSetAsync(store.Key, "rt:" + moved, value),
            "fmt:a>b",
            async () => [await db.KeyTimeToLiveAsync(names.Mark)]);

        await RaiseAsync([mark]);
        await db.KeyDeleteAsync(store.Key);
        await db.StringSetAsync(store.Key, "wrong-type");
        (await claim.ExpireMarksAsync(group, Ct)).Should().BeFalse("nobody knows whether the group still moves");
        alerts.Should().Equal("mark_expiry_failed");
        await db.KeyDeleteAsync(store.Key);
    }

    [Fact]
    public async Task The_marks_of_an_instance_move_expire_only_while_no_group_moves()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        MarkRecord[] marks = [new(kit.RawSrc, kit.Placement.Names(RecordSide.Src).Mark), new(kit.RawDst, kit.Placement.Names(RecordSide.Dst).Mark)];
        var alerts = new List<string>();
        var claim = new AdmissionRecordingClaim(rk.Claim, TwoServerKit.App, kit.Generations, rk.Baselines, _ => rk.SrcClaim.ReadAsync(), (_, reason, _) => alerts.Add(reason), rk.Tokens, rk.Modes) { Marks = marks };

        await CheckAsync(
            claim,
            kit.Group,
            marks,
            (moved, value) => value is null ? kit.RawSrc.HashDeleteAsync(rk.SrcClaimKey, "im:" + moved) : kit.RawSrc.HashSetAsync(rk.SrcClaimKey, "im:" + moved, value),
            InstanceMoveClaim.Descriptor,
            async () => [await kit.RawSrc.KeyTimeToLiveAsync(kit.Placement.Names(RecordSide.Src).Mark), await kit.RawDst.KeyTimeToLiveAsync(kit.Placement.Names(RecordSide.Dst).Mark)]);

        alerts.Should().BeEmpty();
    }

    private static async Task CheckAsync(IMoveClaim claim, string group, MarkRecord[] marks, Func<string, string?, Task> setAsync, string descriptor, Func<Task<TimeSpan?[]>> lifeAsync)
    {
        var open = new ClaimValue(ClaimGrammar.Pending, MoveScripts.NewNonce(), descriptor, string.Empty).Text;
        await RaiseAsync(marks);
        await setAsync(group, open);
        (await claim.ExpireMarksAsync(group, Ct)).Should().BeFalse("the claim of the group stands");
        (await lifeAsync()).Should().OnlyContain(life => life == null);

        await setAsync(group, null);
        await setAsync(group + "b", open);
        (await claim.ExpireMarksAsync(group, Ct)).Should().BeTrue("only the other group moves");
        (await lifeAsync()).Should().OnlyContain(life => life == null);

        await setAsync(group + "b", null);
        for (var read = 0; read < 2; read++)
        {
            (await claim.ExpireMarksAsync(group, Ct)).Should().BeTrue();
            (await lifeAsync()).Should().OnlyContain(life => life > TimeSpan.FromMinutes(59) && life <= TimeSpan.FromHours(1));
            await RaiseAsync(marks);
            (await lifeAsync()).Should().OnlyContain(life => life == null, "a read of a generation keeps the mark");
        }
    }

    private static async Task RaiseAsync(MarkRecord[] marks)
    {
        foreach (var mark in marks)
        {
            (await mark.RaiseAsync((await mark.OwnerAsync(Ct))!, "run1", null, Ct)).Should().NotBeNull();
        }
    }
}
