using StackExchange.Redis;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.Support;
using UiPath.Caching.Tests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveClientTests(TwoServerFixture fixture)
{
    private const string Written = "v1";

    private static readonly TimeSpan Settle = InstanceMoveRig.Settle;

    public static TheoryData<string, bool> Stages
    {
        get
        {
            var data = new TheoryData<string, bool>();
            foreach (var stage in new[] { KeyMoveStates.Off, KeyMoveStates.Preparing, KeyMoveStates.Switching, KeyMoveStates.Copying, KeyMoveStates.Copied, KeyMoveStates.Done, InstanceMoveRig.DoneSwept })
            {
                data.Add(stage, false);
            }

            foreach (var stage in new[] { KeyMoveStates.Preparing, KeyMoveStates.Copying, KeyMoveStates.Copied })
            {
                data.Add(stage, true);
            }

            return data;
        }
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [MemberData(nameof(Stages))]
    public async Task A_value_set_through_the_client_is_read_back_and_a_removed_one_is_absent(string stage, bool reverse)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var client = rig.Client;

        (await client.SetAsync("k", new Item(Written), null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        var read = await client.ReadAsync("k", Ct);

        read.Kind.Should().Be(ReadOutcome.Found);
        read.Value.Should().Be(new Item(Written));
        read.Expiration.Should().BeNull();
        (await client.RemoveAsync("k", Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await client.ReadAsync("k", Ct)).Kind.Should().Be(ReadOutcome.Absent);
    }

    [Theory]
    [MemberData(nameof(Stages))]
    public async Task A_fill_is_written_where_one_side_holds_the_cache_or_before_the_copy_and_refused_while_both_copies_are_live(string stage, bool reverse)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        var state = await rig.UseAsync(stage, reverse);
        var refused = InstanceWritePrograms.Moving(state) && (reverse || stage is not (KeyMoveStates.Preparing or KeyMoveStates.Switching));

        var fill = await rig.Client.FillAsync("k", new Item(Written), null, null, Ct);

        fill.Outcome.Should().Be(refused ? WriteOutcome.NotSent : WriteOutcome.Committed);
        var read = await rig.Client.ReadAsync("k", Ct);
        read.Kind.Should().Be(refused ? ReadOutcome.Absent : ReadOutcome.Found);
        if (refused)
        {
            (await rig.Kit.RawSrc.KeyExistsAsync(rig.Data(RecordSide.Src, "k"))).Should().BeFalse();
            (await rig.Kit.RawDst.KeyExistsAsync(rig.Data(RecordSide.Dst, "k"))).Should().BeFalse();
        }
    }

    [Fact]
    public async Task A_state_that_is_not_known_reads_unavailable_and_writes_nothing()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        rig.Runtime.Current = null;
        var client = rig.Client;

        (await client.ReadAsync("k", Ct)).Kind.Should().Be(ReadOutcome.Unavailable);
        (await client.SetAsync("k", new Item(Written), null, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
        (await client.RemoveAsync("k", Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
        client.Moving.Should().BeFalse();
    }

    [Fact]
    public async Task An_open_breaker_makes_a_source_read_of_a_cache_with_no_origin_unavailable_and_a_write_that_touches_the_source_not_sent()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { NoOrigin = true, Breaker = Breaker() });
        await rig.UseAsync(KeyMoveStates.Preparing);
        rig.Breaker.Failed();

        (await rig.Client.ReadAsync("k", Ct)).Kind.Should().Be(ReadOutcome.Unavailable);
        (await rig.Client.SetAsync("k", new Item(Written), null, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
        (await rig.Kit.RawSrc.KeyExistsAsync(rig.Data(RecordSide.Src, "k"))).Should().BeFalse();
        rig.Runtime.Current = InstanceMoveRig.At(rig.Runtime.Current!, KeyMoveStates.Done);
        (await rig.Client.SetAsync("k", new Item(Written), null, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
    }

    [Fact]
    public async Task An_open_breaker_makes_a_source_read_of_a_cache_with_an_origin_a_miss_and_caps_the_origin_loads()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { Breaker = Breaker(originCap: 2) });
        await rig.UseAsync(KeyMoveStates.Preparing);
        var client = rig.Client;

        client.TryEnterOrigin(out var countedWhileClosed).Should().BeTrue();
        countedWhileClosed.Should().BeFalse();
        rig.Breaker.Failed();

        (await client.ReadAsync("k", Ct)).Kind.Should().Be(ReadOutcome.Absent);
        client.TryEnterOrigin(out var first).Should().BeTrue();
        client.TryEnterOrigin(out var second).Should().BeTrue();
        client.TryEnterOrigin(out var third).Should().BeFalse();
        new[] { first, second, third }.Should().Equal(true, true, false);
        client.ExitOrigin();
        client.TryEnterOrigin(out _).Should().BeTrue();
    }

    [Fact]
    public async Task A_write_the_writer_cannot_settle_is_unknown_within_the_settle_window()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(KeyMoveStates.Preparing);
        await rig.Kit.RawDst.HashSetAsync(rig.Records(RecordSide.Dst, "k").Effect.Control, StateFields.Id, "newer");

        var result = await rig.Client.SetAsync("k", new Item(Written), null, Ct);

        result.Should().Be(WriteResult.UnknownWithin(Settle));
    }

    [Fact]
    public async Task A_deadline_sets_the_life_from_the_clock_and_a_deadline_that_has_passed_removes_the_key()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(KeyMoveStates.Off);
        var time = rig.Kit.Time;
        var data = rig.Data(RecordSide.Src, "k");
        var deadline = time.GetUtcNow().AddSeconds(10);
        time.Advance(TimeSpan.FromSeconds(4));

        (await rig.Client.SetAsync("k", new Item(Written), deadline, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        var life = (await rig.Kit.RawSrc.KeyTimeToLiveAsync(data))!.Value;
        life.Should().BeGreaterThan(TimeSpan.Zero).And.BeLessThanOrEqualTo(TimeSpan.FromSeconds(6));
        time.Advance(TimeSpan.FromSeconds(7));
        (await rig.Client.SetAsync("k", new Item("late"), deadline, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await rig.Kit.RawSrc.KeyExistsAsync(data)).Should().BeFalse();
    }

    [Fact]
    public async Task The_client_is_moving_from_the_first_state_after_off_until_a_forward_move_is_done_and_has_no_fallback_then()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        var copying = (await rig.Kit.ReadStateAsync())!;
        var client = rig.Client;

        rig.Runtime.Current = InstanceMoveRig.At(copying, KeyMoveStates.Off);
        (client.Moving, client.NoFallback).Should().Be((false, false));
        rig.Runtime.Current = InstanceMoveRig.At(copying, KeyMoveStates.Preparing);
        (client.Moving, client.NoFallback).Should().Be((true, true));
        client.SettleWithin.Should().Be(Settle);
        rig.Runtime.Current = InstanceMoveRig.At(copying, KeyMoveStates.Done);
        (client.Moving, client.NoFallback).Should().Be((false, false));
        rig.Runtime.Current = copying with { State = KeyMoveStates.Done, Direction = MoverPasses.Reverse };
        (client.Moving, client.NoFallback).Should().Be((true, true));
    }

    private static InstanceSourceBreaker Breaker(int originCap = 64) =>
        new(new InstanceSourceBreakerOptions { SrcDownBreaker = 1, SrcDownOriginCap = originCap }, new ManualTimeProvider(DateTimeOffset.UnixEpoch), _ => Task.CompletedTask);
}
