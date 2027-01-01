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
    private static readonly StateRecord Copied = MemoryMoveRig.State(KeyMoveStates.Copied, epoch: 4);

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

    // A run under the pending state sends nothing, so it is not the one run a write gets under the state at its limit.
    [Theory]
    [MemberData(nameof(NamesAndGate))]
    public async Task A_write_whose_pending_state_turns_durable_at_its_limit_runs_under_it(string name, bool gateShowsPending)
    {
        var rig = Rig(PendingSwitching, serverHolds: Switching, gate: gateShowsPending ? PendingSwitching : Preparing);
        rig.Runtime.WaitLeft = 4 * Poll;

        var write = Operations[name](rig, Ct).AsTask();
        for (var i = 0; i < 3; i++)
        {
            await WaitsAsync(write);
        }

        await Task.WhenAny(write, _clock.WhenTimerScheduledAsync());
        rig.Runtime.Current = Switching;
        _clock.Advance(Poll);

        (await write).Outcome.Should().Be(WriteOutcome.Committed);
        rig.Src.Commands.Should().ContainSingle().Which.Should().EndWith(Switching.Id);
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

    // The check on the destination comes after the source effect. It got no answer, so a command may still be on its way.
    [Theory]
    [MemberData(nameof(Names))]
    public async Task A_write_whose_check_got_no_answer_is_not_run_again(string name)
    {
        var rig = Rig(Preparing, serverHolds: Preparing);
        rig.Dst.CheckFails = new RedisTimeoutException(CommandFlags.DemandMaster, "no answer", CommandStatus.Sent);

        (await Operations[name](rig, Ct)).Outcome.Should().Be(WriteOutcome.Unknown);

        rig.Src.Commands.Should().ContainSingle();
        rig.Runtime.CatchUps.Should().Be(0);
        Units(rig).Should().Be(1, "a command that may still land keeps its unit");
    }

    [Theory]
    [MemberData(nameof(Names))]
    public async Task A_write_that_landed_on_one_side_before_the_stage_changed_runs_again_and_lands(string name)
    {
        var rig = Rig(Preparing, serverHolds: Preparing);
        rig.Dst.ControlId = Switching.Id;
        var units = -1;
        rig.Runtime.CatchingUp = () =>
        {
            units = Units(rig);
            rig.Src.ControlId = Switching.Id;
            rig.Runtime.Current = Switching;
            return Task.CompletedTask;
        };

        (await Operations[name](rig, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        rig.Src.Commands.Select(sent => sent.Split(' ')[^1]).Should().Equal(Preparing.Id, Switching.Id);
        units.Should().Be(0);
        Units(rig).Should().Be(0);
    }

    [Theory]
    [MemberData(nameof(Names))]
    public async Task A_write_that_may_have_landed_is_unknown_when_its_wait_reaches_the_limit(string name)
    {
        var rig = Rig(Preparing, serverHolds: Preparing);
        rig.Dst.ControlId = Switching.Id;
        rig.Runtime.WaitLeft = 2 * Poll;
        rig.Runtime.CatchingUp = () =>
        {
            rig.Runtime.Current = PendingSwitching;
            return Task.CompletedTask;
        };

        var write = Operations[name](rig, Ct).AsTask();
        await WaitsAsync(write);
        await WaitsAsync(write);

        (await write).Should().Be(WriteResult.UnknownWithin(TimeSpan.FromSeconds(30)));
        rig.Src.Commands.Should().ContainSingle();
    }

    // What refuses the second run sent nothing, but the first one may have landed.
    [Theory]
    [InlineData("set", false)]
    [InlineData(HashRemove, false)]
    [InlineData("set", true)]
    [InlineData(HashRemove, true)]
    public async Task A_write_that_may_have_landed_stays_unknown_when_a_later_run_is_refused(string name, bool noState)
    {
        var rig = Rig(Preparing, serverHolds: Preparing);
        rig.Dst.ControlId = Switching.Id;
        rig.Runtime.CatchingUp = () =>
        {
            rig.Runtime.Current = noState ? null : Switching;
            rig.Breaker.Failed();
            rig.Breaker.Failed();
            return Task.CompletedTask;
        };

        (await Operations[name](rig, Ct)).Should().Be(WriteResult.UnknownWithin(TimeSpan.FromSeconds(30)));

        rig.Src.Commands.Should().ContainSingle();
        Units(rig).Should().Be(0, "the refused run has nothing on its way that the node must wait for");
    }

    // The state read hangs: the write that began it leaves at its limit, and the read goes on for the one that came later.
    [Theory(Timeout = 10000)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_state_read_that_does_not_answer_holds_a_write_no_longer_than_its_limit(bool landed)
    {
        var rig = Rig(Preparing, serverHolds: landed ? Preparing : Switching);
        rig.Dst.ControlId = Switching.Id;
        var read = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        rig.Runtime.CatchingUp = () => read.Task;

        var first = rig.Client.RemoveAsync(Key, Ct).AsTask();
        _clock.Advance(TimeSpan.FromSeconds(6));
        var second = rig.HashClient.RemoveAsync(Key, Ct).AsTask();
        _clock.Advance(TimeSpan.FromSeconds(4) - Poll);
        first.IsCompleted.Should().BeFalse();
        _clock.Advance(Poll);

        (await first.WaitAsync(TestContext.Current.CancellationToken)).Outcome.Should().Be(landed ? WriteOutcome.Unknown : WriteOutcome.NotSent);
        rig.Src.Commands.Should().HaveCount(2, "each write ran once, and none after its limit under the state it was refused in");
        second.IsCompleted.Should().BeFalse();
        rig.Src.ControlId = Switching.Id;
        rig.Runtime.Current = Switching;
        read.SetResult();
        (await second).Outcome.Should().Be(WriteOutcome.Committed);
    }

    // The fence stands over a durable state for longer than the reruns under one state would last.
    [Theory]
    [MemberData(nameof(Names))]
    public async Task A_write_behind_an_exit_fence_waits_until_the_state_changes(string name)
    {
        var rig = Rig(Copied, serverHolds: Copied);
        rig.Src.Fenced = true;

        var write = Operations[name](rig, Ct).AsTask();
        for (var i = 0; i < 20; i++)
        {
            await WaitsAsync(write);
        }

        Units(rig).Should().Be(0);
        rig.Src.ControlId = Switching.Id;
        rig.Dst.ControlId = Switching.Id;
        rig.Runtime.Gate.Switch(MemoryMoveRig.Group, Switching.Ep, Switching.Id);
        rig.Runtime.Current = Switching;
        _clock.Advance(Poll);

        (await write).Outcome.Should().Be(WriteOutcome.Committed);
        rig.Src.Commands.Where(sent => sent != MemoryServer.EffectCommand).Should().ContainSingle().Which.Should().EndWith(Switching.Id);
    }

    [Fact]
    public async Task The_writes_of_a_group_share_the_time_behind_a_fence_that_stays_and_a_later_one_is_refused_at_once()
    {
        var rig = Rig(Copied, serverHolds: Copied);
        rig.Src.Fenced = true;
        var first = rig.Client.RemoveAsync(Key, Ct).AsTask();
        await PollAsync(first, TimeSpan.FromSeconds(6));
        var second = rig.HashClient.RemoveAsync(Key, Ct).AsTask();

        await PollAsync(first, TimeSpan.FromSeconds(4));

        (await first).Outcome.Should().Be(WriteOutcome.NotSent);
        (await second).Outcome.Should().Be(WriteOutcome.NotSent);
        var timers = _clock.TimersCreated;
        (await rig.Client.RemoveAsync(Key, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
        _clock.TimersCreated.Should().Be(timers);

        var next = Copied with { Ep = 5, Id = "id5" };
        rig.Runtime.Gate.Switch(MemoryMoveRig.Group, next.Ep, next.Id);
        rig.Runtime.Current = next;
        var third = rig.Client.RemoveAsync(Key, Ct).AsTask();
        await WaitsAsync(third);
        await PollAsync(third, TimeSpan.FromSeconds(10));
        (await third).Outcome.Should().Be(WriteOutcome.NotSent);
    }

    [Fact(Timeout = 10000)]
    public async Task A_write_behind_a_fence_whose_time_is_over_does_not_wait_for_a_state_read_that_does_not_answer()
    {
        var rig = Rig(Copied, serverHolds: Copied);
        rig.Src.Fenced = true;
        var read = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        rig.Runtime.CatchingUp = () => read.Task;
        var first = rig.Client.RemoveAsync(Key, Ct).AsTask();
        _clock.Advance(TimeSpan.FromSeconds(10));
        (await first.WaitAsync(TestContext.Current.CancellationToken)).Outcome.Should().Be(WriteOutcome.NotSent);

        var later = rig.Client.RemoveAsync(Key, Ct).AsTask();

        (await later.WaitAsync(TestContext.Current.CancellationToken)).Outcome.Should().Be(WriteOutcome.NotSent);
        rig.Runtime.CatchUps.Should().Be(2, "it still starts the read that finds the next state");
        read.SetResult();
    }

    // The gate took the identity from the source while the destination could not be read, so a write is admitted under the state that is still pending.
    [Theory(Timeout = 10000)]
    [InlineData("hash merge")]
    [InlineData("hash field removal")]
    public async Task A_field_write_admitted_under_a_pending_state_waits_for_it(string name)
    {
        var pending = MemoryMoveRig.Pending(KeyMoveStates.Copying, Preparing);
        var rig = Rig(pending, serverHolds: pending, noOrigin: true);
        rig.Src[Data] = "copy";

        var write = Operations[name](rig, Ct).AsTask();
        await WaitsAsync(write);

        rig.Src.Commands.Should().BeEmpty();
        var next = Preparing with { Ep = pending.Ep + 1, Id = pending.Id };
        rig.Runtime.Gate.Switch(MemoryMoveRig.Group, next.Ep, next.Id);
        rig.Runtime.Current = next;
        _clock.Advance(Poll);
        (await write.WaitAsync(TestContext.Current.CancellationToken)).Outcome.Should().Be(WriteOutcome.Committed);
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

    // The second server of a write of two copies: a connection that is known to be down stops the write before its first effect, and one that is silent leaves it unknown. No other state would help either.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_write_whose_second_server_does_not_answer_is_not_run_again(bool disconnected)
    {
        var rig = Rig(Copied, serverHolds: Copied);
        rig.Dst.Disconnected = disconnected;
        rig.Dst.ScriptsFail = disconnected
            ? new RedisConnectionException(ConnectionFailureType.UnableToConnect, CommandFlags.None, "down")
            : new RedisTimeoutException(CommandFlags.None, "silent", CommandStatus.Sent);

        var result = await rig.Client.RemoveAsync(Key, Ct);

        result.Outcome.Should().Be(disconnected ? WriteOutcome.NotSent : WriteOutcome.Unknown);
        rig.Src.Commands.Should().Equal(disconnected ? [] : [MemoryServer.EffectCommand]);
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

    // Lets the time pass poll by poll, for every write that waits.
    private async Task PollAsync(Task write, TimeSpan time)
    {
        for (var passed = TimeSpan.Zero; passed < time && !write.IsCompleted; passed += Poll)
        {
            await Task.WhenAny(write, _clock.WhenTimerAsync(() => _clock.HasTimerDueIn(Poll)));
            _clock.Advance(Poll);
        }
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
