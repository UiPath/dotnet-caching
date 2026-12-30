using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// Writes and deletes that meet a stage change, between two servers held in memory: they wait for the new state and run again.
public sealed class InstanceMoveWriteWaitTests
{
    private const string Key = "k";
    private const string Data = MemoryMoveRig.LibraryPrefix + Key;
    private const string Remove = "remove";
    private const string HashRemove = "hash remove";

    // As long as a catch-up reuses a state read.
    private static readonly TimeSpan Poll = InstanceMoveHost.ReadCatchUpReuse;

    private static readonly HashWriteOptions Replace = new(HashCacheSetOption.KeyReplace, null);
    private static readonly HashWriteOptions Merge = new(HashCacheSetOption.HashReplace, null);

    private static readonly Dictionary<string, Func<MemoryMoveRig, CancellationToken, ValueTask<WriteResult>>> Operations = new()
    {
        ["set"] = (rig, token) => rig.Client.SetAsync(Key, new Item("v"), null, token),
        [Remove] = (rig, token) => rig.Client.RemoveAsync(Key, token),
        ["hash set"] = (rig, token) => rig.HashClient.SetAsync(Key, Fields, Replace, token),
        ["hash merge"] = (rig, token) => rig.HashClient.SetAsync(Key, Fields, Merge, token),
        ["hash field removal"] = (rig, token) => rig.HashClient.RemoveFieldsAsync(Key, ["a"], token),
        [HashRemove] = (rig, token) => rig.HashClient.RemoveAsync(Key, token),
    };

    private static readonly StateRecord Preparing = MemoryMoveRig.State(KeyMoveStates.Preparing);
    private static readonly StateRecord PendingSwitching = MemoryMoveRig.Pending(KeyMoveStates.Switching, Preparing);
    private static readonly StateRecord Switching = PendingSwitching with { Durable = true };

    private readonly ManualTimeProvider _clock = new();

    public static TheoryData<string> Names => [.. Operations.Keys];

    public static TheoryData<string, bool> NamesAndGate
    {
        get
        {
            var data = new TheoryData<string, bool>();
            foreach (var name in Operations.Keys)
            {
                data.Add(name, false);
                data.Add(name, true);
            }

            return data;
        }
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static Dictionary<string, Item?> Fields => new() { ["a"] = new Item("v") };

    [Theory]
    [MemberData(nameof(Names))]
    public async Task A_write_refused_for_an_identity_the_node_has_not_read_runs_again_under_the_state_it_reads(string name)
    {
        var rig = Rig(Preparing, serverHolds: Switching);
        var units = -1;
        rig.Runtime.CatchingUp = () =>
        {
            units = Units(rig);
            rig.Runtime.Current = Switching;
            return Task.CompletedTask;
        };
        using var meters = new MeterCollector("items");

        var result = await Operations[name](rig, Ct);

        result.Outcome.Should().Be(WriteOutcome.Committed);
        rig.Src.Commands.Select(sent => sent.Split(' ')[^1]).Should().Equal(Preparing.Id, Switching.Id);
        rig.Runtime.CatchUps.Should().Be(1);
        units.Should().Be(0, "a write that waits holds no unit, so the node acknowledges the new state");
        Units(rig).Should().Be(0);
        meters.Count(RouterTelemetry.KeyMoveIdentityRerun).Should().Be(1);
    }

    // The gate shows the identity the pending state leaves, or already the pending one.
    [Theory]
    [MemberData(nameof(NamesAndGate))]
    public async Task A_write_that_meets_a_pending_state_sends_nothing_and_holds_no_unit_until_the_state_is_durable(string name, bool gateShowsPending)
    {
        var rig = Rig(PendingSwitching, serverHolds: Switching, gate: gateShowsPending ? PendingSwitching : Preparing);

        var write = Operations[name](rig, Ct).AsTask();
        await WaitsAsync(write);
        await WaitsAsync(write);
        rig.Src.Commands.Should().BeEmpty();
        Units(rig).Should().Be(0);
        rig.Runtime.Current = Switching;
        _clock.Advance(Poll);

        (await write).Outcome.Should().Be(WriteOutcome.Committed);
        rig.Src.Commands.Should().ContainSingle().Which.Should().EndWith(Switching.Id);
        Units(rig).Should().Be(0);
    }

    [Theory]
    [MemberData(nameof(Names))]
    public async Task A_write_at_a_gate_that_lags_the_adopted_state_catches_up_and_lands(string name)
    {
        var rig = Rig(Switching, serverHolds: Switching, gate: Preparing);

        (await Operations[name](rig, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        rig.Runtime.CatchUps.Should().Be(1);
        rig.Src.Commands.Should().ContainSingle().Which.Should().EndWith(Switching.Id);
    }

    [Theory]
    [MemberData(nameof(NamesAndGate))]
    public async Task A_write_with_no_known_state_reads_it_only_when_the_node_has_not_done_so_yet(string name, bool answered)
    {
        var rig = Rig(null, serverHolds: Switching);
        rig.Runtime.NoAnswer = !answered;
        rig.Runtime.CatchingUp = () =>
        {
            rig.Runtime.Current = Switching;
            return Task.CompletedTask;
        };

        (await Operations[name](rig, Ct)).Outcome.Should().Be(answered ? WriteOutcome.NotSent : WriteOutcome.Committed);

        rig.Runtime.CatchUps.Should().Be(answered ? 0 : 1);
    }

    [Theory]
    [MemberData(nameof(Names))]
    public async Task A_write_whose_wait_reaches_its_limit_is_not_sent(string name)
    {
        var rig = Rig(PendingSwitching, serverHolds: Switching, gate: Preparing);
        rig.Runtime.WaitLeft = 4 * Poll;

        var write = Operations[name](rig, Ct).AsTask();
        for (var i = 0; i < 4; i++)
        {
            await WaitsAsync(write);
        }

        (await write).Outcome.Should().Be(WriteOutcome.NotSent);
        rig.Src.Commands.Should().BeEmpty();
        rig.Runtime.CatchUps.Should().Be(5, "one state read a poll");
    }

    [Fact]
    public async Task A_write_under_a_state_that_has_been_pending_past_the_limit_does_not_wait()
    {
        var rig = Rig(PendingSwitching, serverHolds: Switching, gate: Preparing);
        rig.Runtime.WaitLeft = TimeSpan.Zero;

        (await rig.Client.RemoveAsync(Key, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);

        _clock.TimersCreated.Should().Be(0);
    }

    [Theory]
    [MemberData(nameof(Names))]
    public async Task A_cancelled_token_ends_the_wait_with_nothing_sent(string name)
    {
        var rig = Rig(PendingSwitching, serverHolds: Switching, gate: Preparing);
        using var caller = CancellationTokenSource.CreateLinkedTokenSource(Ct);

        var write = Operations[name](rig, caller.Token).AsTask();
        await WaitsAsync(write);
        await caller.CancelAsync();

        await FluentActions.Awaiting(() => write).Should().ThrowAsync<OperationCanceledException>();
        rig.Src.Commands.Should().BeEmpty();
        Units(rig).Should().Be(0);
    }

    // The identity check on the destination comes after the source effect, so the write may have landed.
    [Theory]
    [MemberData(nameof(Names))]
    public async Task A_write_of_unknown_outcome_is_not_run_again(string name)
    {
        var rig = Rig(Preparing, serverHolds: Preparing);
        rig.Dst.ControlId = Switching.Id;

        (await Operations[name](rig, Ct)).Outcome.Should().Be(WriteOutcome.Unknown);

        rig.Src.Commands.Should().ContainSingle();
        rig.Runtime.CatchUps.Should().Be(0);
    }

    [Theory]
    [InlineData("set", true)]
    [InlineData(Remove, true)]
    [InlineData(HashRemove, true)]
    [InlineData("set", false)]
    [InlineData(Remove, false)]
    [InlineData(HashRemove, false)]
    public async Task A_state_that_closes_a_cache_with_no_origin_refuses_its_writes_at_once(string name, bool durable)
    {
        var rig = Rig(durable ? Switching : PendingSwitching, serverHolds: Switching, gate: durable ? Switching : Preparing, noOrigin: true);

        (await Operations[name](rig, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);

        rig.Src.Commands.Should().BeEmpty();
        _clock.TimersCreated.Should().Be(0);
    }

    [Fact]
    public async Task A_write_refused_for_a_source_that_is_down_is_not_run_again()
    {
        var rig = Rig(Preparing, serverHolds: Preparing);
        rig.Breaker.Failed();
        rig.Breaker.Failed();

        (await rig.Client.RemoveAsync(Key, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);

        rig.Runtime.CatchUps.Should().Be(0);
    }

    // The node reads the same durable state each time, so the records hold an identity no state explains.
    [Fact]
    public async Task A_write_the_server_keeps_refusing_under_the_same_state_gives_up_before_the_limit()
    {
        var rig = Rig(Preparing, serverHolds: Switching);

        var write = rig.Client.RemoveAsync(Key, Ct).AsTask();
        for (var i = 0; i < 3; i++)
        {
            await WaitsAsync(write);
        }

        (await write).Outcome.Should().Be(WriteOutcome.NotSent);
        rig.Src.Commands.Should().HaveCount(4);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_write_that_waited_keeps_its_deadline(bool hash)
    {
        var rig = Rig(PendingSwitching, serverHolds: Switching, gate: Preparing);

        var write = SetUntilAsync(rig, hash, 20 * Poll);
        await WaitsAsync(write);
        await WaitsAsync(write);
        rig.Runtime.Current = Switching;
        _clock.Advance(Poll);

        (await write).Outcome.Should().Be(WriteOutcome.Committed);
        rig.Src.Written[hash ? 1 : 2].Should().Be((RedisValue)(17 * Poll.TotalMilliseconds));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_write_whose_deadline_passed_while_it_waited_deletes_the_key(bool hash)
    {
        var rig = Rig(PendingSwitching, serverHolds: Switching, gate: Preparing);
        rig.Src[Data] = "old";

        var write = SetUntilAsync(rig, hash, Poll);
        await WaitsAsync(write);
        rig.Runtime.Current = Switching;
        _clock.Advance(Poll);

        (await write).Outcome.Should().Be(WriteOutcome.Committed);
        rig.Src.Commands.Should().Equal($"SDEL {Data} {Switching.Id}");
        rig.Src[Data].IsNull.Should().BeTrue();
    }

    [Fact]
    public async Task A_fill_and_a_create_do_not_wait()
    {
        var rig = Rig(PendingSwitching, serverHolds: Switching, gate: Preparing);

        (await rig.Client.FillAsync(Key, new Item("v"), null, null, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
        (await rig.Client.TryCreateAsync(Key, new Item("v"), null, Ct)).Outcome.Should().Be(AddOutcome.NotSent);
        (await rig.HashClient.FillAsync(Key, Fields, Replace, null, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);

        rig.Runtime.CatchUps.Should().Be(0);
    }

    private static int Units(MemoryMoveRig rig) => rig.Runtime.Gate.UnitsOutside(MemoryMoveRig.Group, 0, "none");

    private MemoryMoveRig Rig(StateRecord? state, StateRecord serverHolds, StateRecord? gate = null, bool noOrigin = false)
    {
        var rig = new MemoryMoveRig(_clock, noOrigin: noOrigin);
        rig.Src.ControlId = serverHolds.Id;
        rig.Dst.ControlId = serverHolds.Id;
        rig.Runtime.Current = state;
        rig.Runtime.SwitchesGate = false;
        if ((gate ?? state) is { } shown)
        {
            rig.Runtime.Gate.Switch(MemoryMoveRig.Group, shown.Ep, shown.Id);
        }

        return rig;
    }

    private Task<WriteResult> SetUntilAsync(MemoryMoveRig rig, bool hash, TimeSpan life)
    {
        var deadline = _clock.GetUtcNow() + life;
        return hash
            ? rig.HashClient.SetAsync(Key, Fields, Replace with { Deadline = deadline }, Ct).AsTask()
            : rig.Client.SetAsync(Key, new Item("v"), deadline, Ct).AsTask();
    }

    // The write has started to wait for the next poll, which then comes.
    private async Task WaitsAsync(Task write)
    {
        await Task.WhenAny(write, _clock.WhenTimerScheduledAsync());
        write.IsCompleted.Should().BeFalse("the write waits for the state");
        _clock.HasTimerDueIn(Poll).Should().BeTrue();
        _clock.Advance(Poll);
    }
}
