using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.Support;
using UiPath.Caching.Tests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveClientFillTests(TwoServerFixture fixture)
{
    private const string Loaded = "loaded";
    private const string Existing = "existing";

    public static TheoryData<string, bool> RefusedStages
    {
        get
        {
            var data = new TheoryData<string, bool>();
            foreach (var stage in new[] { KeyMoveStates.Off, KeyMoveStates.Copying, KeyMoveStates.Copied, KeyMoveStates.Done, InstanceMoveRig.DoneSwept })
            {
                data.Add(stage, false);
            }

            foreach (var stage in new[] { KeyMoveStates.Preparing, KeyMoveStates.Copying, KeyMoveStates.Copied, KeyMoveStates.Done })
            {
                data.Add(stage, true);
            }

            return data;
        }
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(KeyMoveStates.Preparing)]
    [InlineData(KeyMoveStates.Switching)]
    public async Task A_fill_before_the_copy_writes_the_source_under_its_identity_and_a_read_returns_it(string stage)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(stage);

        var result = await rig.Client.FillAsync("k", new Item(Loaded), null, null, Ct);

        result.Outcome.Should().Be(WriteOutcome.Committed);
        (await rig.Raw(RecordSide.Src).KeyExistsAsync(rig.Data(RecordSide.Src, "k"))).Should().BeTrue();
        (await rig.Client.ReadAsync("k", Ct)).Value.Should().Be(new Item(Loaded));
    }

    [Theory]
    [InlineData(KeyMoveStates.Preparing)]
    [InlineData(KeyMoveStates.Switching)]
    public async Task A_fill_leaves_a_value_that_is_already_there_and_a_passed_deadline_writes_and_deletes_nothing(string stage)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(stage);
        await rig.Client.SetAsync("k", new Item(Existing), null, Ct);

        var lost = await rig.Client.FillAsync("k", new Item(Loaded), null, null, Ct);
        var late = await rig.Client.FillAsync("k", new Item(Loaded), rig.Kit.Time.GetUtcNow().AddSeconds(-1), null, Ct);

        lost.Outcome.Should().Be(WriteOutcome.NotSent);
        late.Outcome.Should().Be(WriteOutcome.NotSent);
        (await rig.Client.ReadAsync("k", Ct)).Value.Should().Be(new Item(Existing));
    }

    [Fact]
    public async Task A_fill_takes_its_life_from_the_deadline()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(KeyMoveStates.Preparing);

        await rig.Client.FillAsync("k", new Item(Loaded), rig.Kit.Time.GetUtcNow().AddSeconds(10), null, Ct);

        var life = (await rig.Raw(RecordSide.Src).KeyTimeToLiveAsync(rig.Data(RecordSide.Src, "k")))!.Value;
        life.Should().BeGreaterThan(TimeSpan.Zero).And.BeLessThanOrEqualTo(TimeSpan.FromSeconds(10));
    }

    [Theory]
    [MemberData(nameof(RefusedStages))]
    public async Task A_fill_is_not_sent_while_both_copies_are_live_and_where_the_cache_lives_on_one_side(string stage, bool reverse)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);

        var result = await rig.Client.FillAsync("k", new Item(Loaded), null, null, Ct);

        result.Outcome.Should().Be(WriteOutcome.NotSent);
        (await rig.Raw(RecordSide.Src).KeyExistsAsync(rig.Data(RecordSide.Src, "k"))).Should().BeFalse();
        (await rig.Raw(RecordSide.Dst).KeyExistsAsync(rig.Data(RecordSide.Dst, "k"))).Should().BeFalse();
    }

    [Fact]
    public async Task A_fill_of_a_cache_with_no_origin_is_closed_in_switching()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { NoOrigin = true, Durable = true });
        await rig.UseAsync(KeyMoveStates.Switching);

        var result = await rig.Client.FillAsync("k", new Item(Loaded), null, null, Ct);

        result.Outcome.Should().Be(WriteOutcome.NotSent);
        (await rig.Raw(RecordSide.Src).KeyExistsAsync(rig.Data(RecordSide.Src, "k"))).Should().BeFalse();
    }

    [Fact]
    public async Task A_fill_is_not_sent_while_the_source_breaker_is_open()
    {
        var breaker = new InstanceSourceBreaker(new InstanceSourceBreakerOptions { SrcDownBreaker = 1 }, new ManualTimeProvider(DateTimeOffset.UnixEpoch), _ => Task.CompletedTask);
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { Breaker = breaker });
        await rig.UseAsync(KeyMoveStates.Preparing);
        breaker.Failed();

        var result = await rig.Client.FillAsync("k", new Item(Loaded), null, null, Ct);

        result.Outcome.Should().Be(WriteOutcome.NotSent);
        (await rig.Raw(RecordSide.Src).KeyExistsAsync(rig.Data(RecordSide.Src, "k"))).Should().BeFalse();
    }

    [Fact]
    public async Task A_fill_holds_the_epoch_gate_until_it_ends()
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task Hold()
        {
            entered.TrySetResult();
            return release.Task;
        }

        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { EffectsOnSrc = database => DatabaseHooks.BeforeFirst(database, Hold) });
        var state = await rig.UseAsync(KeyMoveStates.Preparing);
        var gate = rig.Runtime.Gate;

        var running = rig.Client.FillAsync("k", new Item(Loaded), null, null, Ct).AsTask();
        (await Task.WhenAny(entered.Task, running)).Should().BeSameAs(entered.Task);
        gate.Switch(rig.Kit.Group, state.Ep + 1, "next");

        gate.OlderUnits(rig.Kit.Group).Should().Be(1);
        release.SetResult();
        await running;
        gate.OlderUnits(rig.Kit.Group).Should().Be(0);
    }
}
