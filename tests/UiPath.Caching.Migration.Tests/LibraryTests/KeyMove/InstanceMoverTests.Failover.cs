using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using InstanceWitness = UiPath.Caching.Migration.KeyMove.InstanceWitness;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceMoverTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_failover_of_the_scanned_instance_restarts_the_confirmation_and_never_serves_an_older_value(bool reverse)
    {
        await using var kit = await OpenAsync(scripts: true, reverse);
        var state = await AcknowledgeAsync(kit);
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        var a = kit.LibraryPrefix + "a";
        var b = kit.LibraryPrefix + "b";
        await Raw(kit, source).StringSetAsync(Data(kit, source, a), "v-a");
        await Raw(kit, source).StringSetAsync(Data(kit, source, b), "v-b");
        var beforeMove = await ImageAsync(kit, source, a);
        var run = Run(kit);
        (await run.UntilAsync(InstanceMoverStepKind.PassEnded))[^1].Ended!.Moved.Should().Be(2);
        var before = await GenerationsAsync(kit);

        // The scanned instance fails over to an image that still holds the source copy of a, before its delete was proven.
        await beforeMove();
        kit.Generations.Change(source);
        kit.Views.Changes.Observe(source);
        var failed = await run.PassesAsync(2);

        run.Reports.Where(report => report.Kind == InstanceMover.RestartedAlert).Select(report => report.Detail)
            .Should().Equal($"{kit.Group}:{InstanceMover.ConnectionRestart}", $"{kit.Group}:{InstanceMover.RolledRestart}");
        failed.Select(step => step.Ended!).Should().OnlyContain(pass => pass.Failed == 1);
        run.Mover.Certificate.Should().BeNull();
        (await Witness(kit).ReadAsync(kit.Group, a, state, Ct)).Should().Be((RedisValue)"v-a");

        // The leader's repair flushes the rolled copy and clears the witness the other instance held for it.
        await Raw(kit, source).KeyDeleteAsync([Data(kit, source, a), Records(kit, source, a).Effect.Tokens]);
        await Raw(kit, target).KeyDeleteAsync(Records(kit, target, a).PeerWitnesses);
        await run.UntilAsync(InstanceMoverStepKind.Drained);

        var after = await GenerationsAsync(kit);
        after.Should().NotBe(before);
        run.Mover.Certificate!.Generations.Should().Be(after);
        run.Mover.Certificate.IsCurrent(state, before, run.Mover.ScanPlan, run.Mover.Certificate.AllowedSignature).Should().BeFalse();
        (await Witness(kit).ReadAsync(kit.Group, a, state, Ct)).Should().Be((RedisValue)"v-a");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_failover_of_the_target_instance_withdraws_the_certificate_and_its_lost_key_reads_as_a_miss(bool reverse)
    {
        await using var kit = await OpenAsync(scripts: true, reverse);
        var state = await AcknowledgeAsync(kit);
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        var a = kit.LibraryPrefix + "a";
        await Raw(kit, source).StringSetAsync(Data(kit, source, a), "v-a");
        var beforeMove = await ImageAsync(kit, target, a);
        var run = Run(kit);
        await run.UntilAsync(InstanceMoverStepKind.Drained);
        var first = run.Mover.Certificate!;

        // The target fails over to an image from before the publish: the moved value is gone, and the source holds the witness of its publish.
        await beforeMove();
        kit.Generations.Change(target);
        kit.Views.Changes.Observe(target);
        var next = await run.Mover.RunOnceAsync(Ct);

        next.Kind.Should().Be(InstanceMoverStepKind.Moving);
        run.Mover.Certificate.Should().BeNull();
        var now = await GenerationsAsync(kit);
        first.IsCurrent(state, now, run.Mover.ScanPlan, first.AllowedSignature).Should().BeFalse();

        await run.UntilAsync(InstanceMoverStepKind.Drained);

        run.Mover.Certificate!.Generations.Should().Be(now);
        (await Raw(kit, target).KeyExistsAsync(Data(kit, target, a))).Should().BeFalse();
        (await Witness(kit).ReadAsync(kit.Group, a, state, Ct)).IsNull.Should().BeTrue();
    }

    [Fact]
    public async Task A_generation_that_changed_by_the_end_of_a_pass_starts_it_again_with_no_connection_event()
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        await kit.RawSrc.StringSetAsync(kit.LibraryPrefix + "a", "v-a");
        var run = Run(kit);
        await run.UntilAsync(InstanceMoverStepKind.PassEnded);
        var before = await GenerationsAsync(kit);

        // A restart the connection never reported: only the generation read at the end of the pass shows it.
        kit.Generations.Change(RecordSide.Src);
        await run.UntilAsync(InstanceMoverStepKind.Drained);

        run.Reports.Should().ContainSingle(report => report.Kind == InstanceMover.RestartedAlert).Which.Detail.Should().Be($"{kit.Group}:{InstanceMover.GenerationRestart}");
        run.Mover.Certificate!.Generations.Should().NotBe(before).And.Be(await GenerationsAsync(kit));
        run.Mover.Certificate.Restarts.Should().Be(1);
    }

    [Fact]
    public async Task A_confirming_pass_that_moves_a_key_is_no_certificate_and_the_next_one_confirms()
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        await kit.RawSrc.StringSetAsync(kit.LibraryPrefix + "a", "v-a");
        var run = Run(kit);
        await run.UntilAsync(InstanceMoverStepKind.PassEnded);

        // A key the first pass did not see appears before the confirming pass reaches it.
        await kit.RawSrc.StringSetAsync(kit.LibraryPrefix + "late", "v-late");
        var steps = await run.UntilAsync(InstanceMoverStepKind.Drained);

        var confirming = steps.Where(step => step.Ended is { Confirming: true }).Select(step => step.Ended!).ToList();
        confirming[0].Moved.Should().Be(1);
        steps.Count(step => step.Kind == InstanceMoverStepKind.PassEnded).Should().Be(1, "the confirming pass that moved a key ends without a certificate");
        confirming[^1].Should().Be(new InstanceMoverPass(Confirming: true, Counted: true, Restarts: 0, Moved: 0, Failed: 0));
        (await kit.RawDst.StringGetAsync(kit.LibraryPrefix + "late")).Should().Be((RedisValue)"v-late");
    }

    [Fact]
    public async Task The_mover_pauses_while_the_destination_lacks_headroom_and_reads_it_once_per_interval()
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        var logical = kit.LibraryPrefix + "waits";
        await kit.RawSrc.StringSetAsync(logical, "v1");
        var endpoint = new DnsEndPoint("dst", 1);
        IReadOnlyList<PrimaryMemory> reading = [new PrimaryMemory(endpoint, 990L << 20, 1L << 30)];
        var run = Run(kit, headroom: _ => reading);
        var interval = new InstanceMoverOptions(new InstancePromotionOptions(TimeSpan.FromHours(1), TimeSpan.FromSeconds(1))).HeadroomInterval;

        (await run.Mover.RunOnceAsync(Ct)).Should().Be(InstanceMoverStep.Waiting(InstanceHeadroomGuard.LowHeadroom));
        reading = [new PrimaryMemory(endpoint, 1L << 20, 1L << 30)];
        kit.Time.Advance(interval - TimeSpan.FromTicks(1));
        (await run.Mover.RunOnceAsync(Ct)).Should().Be(InstanceMoverStep.Waiting(InstanceHeadroomGuard.LowHeadroom));

        run.HeadroomReads.Should().Be(1);
        run.ScanArguments.Should().BeEmpty();
        (await kit.RawSrc.StringGetAsync(logical)).Should().Be((RedisValue)"v1");
        run.Reports.Should().ContainSingle(report => report.Kind == InstanceHeadroomGuard.PausedAlert).Which.Detail.Should().Contain("free_bytes=35651584,reserve_bytes=67108864");

        kit.Time.Advance(TimeSpan.FromTicks(1));
        await run.UntilAsync(InstanceMoverStepKind.Drained);

        run.HeadroomReads.Should().Be(2);
        run.Reports.Should().ContainSingle(report => report.Kind == InstanceHeadroomGuard.ResumedAlert);
        (await kit.RawDst.StringGetAsync(logical)).Should().Be((RedisValue)"v1");
    }

    private static InstanceWitness Witness(TwoServerKit kit) => new(
        kit.Placement,
        side => side == RecordSide.Src ? kit.SrcCapabilities.MoveScriptsOn(kit.RawSrc, "src") : kit.DstCapabilities.MoveScriptsOn(kit.RawDst, "dst"),
        kit.Generations,
        kit.Time);

    // The image a failover restores: every per-key record of one side, as it was when the image was taken.
    private static async Task<Func<Task>> ImageAsync(TwoServerKit kit, RecordSide side, string logical)
    {
        var db = Raw(kit, side);
        var records = Records(kit, side, logical);
        RedisKey[] keys = [records.Effect.Data, records.Effect.Fence, records.Effect.Marker, records.Effect.Tokens, records.PeerWitnesses, records.TokenDigest, records.PeerDigest];
        var image = new List<(RedisKey Key, byte[]? Dump, TimeSpan? Ttl)>();
        foreach (var key in keys)
        {
            image.Add((key, await db.KeyDumpAsync(key), await db.KeyTimeToLiveAsync(key)));
        }

        return async () =>
        {
            foreach (var (key, dump, ttl) in image)
            {
                await db.KeyDeleteAsync(key);
                if (dump is not null)
                {
                    await db.KeyRestoreAsync(key, dump, ttl);
                }
            }
        };
    }
}
