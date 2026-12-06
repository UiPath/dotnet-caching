using StackExchange.Redis;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Tests.KeyMove;

public sealed partial class InstancePromotionTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_marker_runs_the_writers_cleanup_through_the_source_and_publishes_nothing(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "marked";
        var dst = Records(kit, RecordSide.Dst, logical);
        var src = Records(kit, RecordSide.Src, logical);
        await kit.RawSrc.StringSetAsync(src.Effect.Data, "old");
        await kit.RawDst.StringSetAsync(dst.Effect.Data, "written");
        await kit.RawDst.StringSetAsync(dst.Effect.Marker, "m1");
        var witness = Witness(kit);

        (await witness.PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.MarkerCleaned);

        (await kit.RawSrc.KeyExistsAsync(src.Effect.Data)).Should().BeFalse();
        (await kit.RawDst.KeyExistsAsync(dst.Effect.Marker)).Should().BeFalse();
        (await kit.RawDst.StringGetAsync(dst.Effect.Data)).Should().Be((RedisValue)"written");
        (await kit.RawDst.SetLengthAsync(dst.Effect.Tokens)).Should().Be(0);
        var cleanup = (await kit.RawSrc.SetMembersAsync(src.Effect.Tokens)).Should().ContainSingle().Which;
        (await kit.RawDst.SetContainsAsync(dst.PeerWitnesses, cleanup)).Should().BeTrue();
        (await witness.ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"written");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_marker_that_changes_or_lacks_its_value_keeps_the_source_copy(bool replaced)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "kept";
        var dst = Records(kit, RecordSide.Dst, logical);
        await kit.RawSrc.StringSetAsync(L(kit, logical), "old");
        await kit.RawDst.StringSetAsync(dst.Effect.Marker, "m1");
        if (replaced)
        {
            await kit.RawDst.StringSetAsync(dst.Effect.Data, "written");
        }

        var cut = At(kit.RawDst, CaptureStep, after: () => replaced ? kit.RawDst.StringSetAsync(dst.Effect.Marker, "m2") : Task.CompletedTask);

        (await Witness(kit, dst: cut).PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.MarkerKept);

        (await kit.RawSrc.StringGetAsync(L(kit, logical))).Should().Be((RedisValue)"old");
        (await kit.RawDst.StringGetAsync(dst.Effect.Marker)).Should().Be((RedisValue)(replaced ? "m2" : "m1"));
        (await kit.RawSrc.SetLengthAsync(Records(kit, RecordSide.Src, logical).Effect.Tokens)).Should().Be(0);
    }

    [Theory]
    [InlineData(KeyMoveStates.Copied, "fwd", true)]
    [InlineData(KeyMoveStates.Copying, MoverPasses.Reverse, false)]
    public async Task The_sweeper_cleans_a_marker_only_in_the_forward_two_copy_states(string stage, string direction, bool cleans)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())! with { State = stage, Direction = direction };
        var logical = kit.LibraryPrefix + "swept";
        var dst = Records(kit, RecordSide.Dst, logical);
        await kit.RawSrc.StringSetAsync(L(kit, logical), "old");
        await kit.RawDst.StringSetAsync(dst.Effect.Data, "written");
        await kit.RawDst.StringSetAsync(dst.Effect.Marker, "m1");

        (await Witness(kit).CleanMarkerAsync(kit.Group, logical, state, "m1", null, Ct))
            .Should().Be(cleans ? InstancePromotionOutcome.MarkerCleaned : InstancePromotionOutcome.Refused);

        (await kit.RawSrc.KeyExistsAsync(L(kit, logical))).Should().Be(!cleans);
        (await kit.RawDst.KeyExistsAsync(dst.Effect.Marker)).Should().Be(!cleans);
    }

    [Fact]
    public async Task A_failover_of_the_source_during_the_cleanup_keeps_the_marker_and_reports_it()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "clean-failover";
        var dst = Records(kit, RecordSide.Dst, logical);
        await kit.RawSrc.StringSetAsync(L(kit, logical), "old");
        await kit.RawDst.StringSetAsync(dst.Effect.Data, "written");
        await kit.RawDst.StringSetAsync(dst.Effect.Marker, "m1");
        var restore = await ImageAsync(kit, RecordSide.Src, logical);
        var reported = new List<RecordSide>();
        var witness = Witness(kit, src: At(kit.RawSrc, EffectStep, after: restore), report: (_, _, side) => reported.Add(side));

        (await witness.PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Unknown);

        reported.Should().Equal(RecordSide.Src);
        (await kit.RawDst.StringGetAsync(dst.Effect.Marker)).Should().Be((RedisValue)"m1");
        (await witness.ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"written");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_connection_change_before_the_cleanup_delete_abandons_it(bool sweeper)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "clean-reconnected";
        var dst = Records(kit, RecordSide.Dst, logical);
        await kit.RawSrc.StringSetAsync(L(kit, logical), "old");
        await kit.RawDst.StringSetAsync(dst.Effect.Data, "written");
        await kit.RawDst.StringSetAsync(dst.Effect.Marker, "m1");

        // The Src snapshot of the cleanup is its first Src call; the connection changes right after it, before CLEAN1.
        var src = AtCall(kit.RawSrc, 1, after: () =>
        {
            kit.Views.Changes.Observe(RecordSide.Dst);
            return Task.CompletedTask;
        });
        var witness = Witness(kit, src: src);
        var outcome = sweeper
            ? await witness.CleanMarkerAsync(kit.Group, logical, state, "m1", kit.Views.Changes, Ct)
            : await witness.PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        outcome.Should().Be(InstancePromotionOutcome.Abandoned);
        (await kit.RawSrc.StringGetAsync(L(kit, logical))).Should().Be((RedisValue)"old");
        (await kit.RawDst.StringGetAsync(dst.Effect.Marker)).Should().Be((RedisValue)"m1");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_marker_a_writer_replaces_after_the_cleanup_delete_is_reported_apart(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "clean-replaced";
        var dst = Records(kit, RecordSide.Dst, logical);
        await kit.RawSrc.StringSetAsync(L(kit, logical), "old");
        await kit.RawDst.StringSetAsync(dst.Effect.Data, "written");
        await kit.RawDst.StringSetAsync(dst.Effect.Marker, "m1");

        // Src calls of the cleanup: 1 snapshot, 2 CLEAN1. The writer replaces the marker right after CLEAN1.
        var src = AtCall(kit.RawSrc, 2, after: () => kit.RawDst.StringSetAsync(dst.Effect.Marker, "m2"));

        (await Witness(kit, src: src).PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.MarkerReplaced);

        (await kit.RawSrc.KeyExistsAsync(L(kit, logical))).Should().BeFalse();
        (await kit.RawDst.StringGetAsync(dst.Effect.Marker)).Should().Be((RedisValue)"m2");
    }

    [Fact]
    public async Task A_connection_change_between_watched_attempts_of_the_cleanup_delete_abandons_it()
    {
        await using var kit = await OpenAsync(scripts: false);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "clean-retried";
        var dst = Records(kit, RecordSide.Dst, logical);
        await kit.RawSrc.StringSetAsync(L(kit, logical), "old");
        await kit.RawDst.StringSetAsync(dst.Effect.Data, "written");
        await kit.RawDst.StringSetAsync(dst.Effect.Marker, "m1");

        // Src calls of the cleanup: 1 snapshot, 2 CLEAN1. The first CLEAN1 attempt aborts, and the connection changes with it.
        var src = AbortingOnce(kit.RawSrc, 2, L(kit, logical), () => kit.Views.Changes.Observe(RecordSide.Src));
        var promotion = Witness(kit, src: src).PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        // The retry waits on the injected clock before its next attempt.
        await kit.Time.WaitForTimerAsync(Ct);
        kit.Time.Advance(TimeSpan.FromMilliseconds(1));

        (await promotion).Should().Be(InstancePromotionOutcome.Abandoned);
        (await kit.RawSrc.StringGetAsync(L(kit, logical))).Should().Be((RedisValue)"old");
        (await kit.RawDst.StringGetAsync(dst.Effect.Marker)).Should().Be((RedisValue)"m1");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_connection_change_during_the_proof_of_the_cleanup_delete_keeps_the_marker(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "clean-proof-reconnected";
        var dst = Records(kit, RecordSide.Dst, logical);
        await kit.RawSrc.StringSetAsync(L(kit, logical), "old");
        await kit.RawDst.StringSetAsync(dst.Effect.Data, "written");
        await kit.RawDst.StringSetAsync(dst.Effect.Marker, "m1");

        // Dst calls of the cleanup: 1 CAP, 2 TCH, 3 WIT of CLEAN1, 4 CLEAN2. The connection changes with the witness of CLEAN1.
        var cut = AtCall(kit.RawDst, 3, after: () =>
        {
            kit.Views.Changes.Observe(RecordSide.Dst);
            return Task.CompletedTask;
        });

        (await Witness(kit, dst: cut).PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Abandoned);

        (await kit.RawSrc.KeyExistsAsync(L(kit, logical))).Should().BeFalse();
        (await kit.RawDst.StringGetAsync(dst.Effect.Marker)).Should().Be((RedisValue)"m1");
    }
}
