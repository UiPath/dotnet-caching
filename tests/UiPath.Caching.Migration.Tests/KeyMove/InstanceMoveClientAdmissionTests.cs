using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveClientAdmissionTests(TwoServerFixture fixture)
{
    private static readonly Dictionary<string, Operation> Operations = new()
    {
        ["a read in off"] = new(KeyMoveStates.Off, true, client => client.ReadAsync("k", Ct).AsTask()),
        ["a two-copy read"] = new(KeyMoveStates.Copying, true, client => client.ReadAsync("k", Ct).AsTask()),
        ["a life read in off"] = new(KeyMoveStates.Off, true, client => client.TimeToLiveAsync("k", Ct).AsTask()),
        ["a write before the copy"] = new(KeyMoveStates.Preparing, false, client => client.SetAsync("k", new Item("v"), null, Ct).AsTask()),
        ["a delete in two-copy states"] = new(KeyMoveStates.Copied, false, client => client.RemoveAsync("k", Ct).AsTask()),
        ["a write after the copy and before the sweep"] = new(KeyMoveStates.Done, false, client => client.SetAsync("k", new Item("v"), null, Ct).AsTask()),
        ["a fill in off"] = new(KeyMoveStates.Off, false, client => client.FillAsync("k", new Item("v"), null, null, Ct).AsTask()),
        ["a create in off"] = new(KeyMoveStates.Off, false, client => client.TryCreateAsync("k", new Item("v"), null, Ct).AsTask()),
        ["a library fill in off"] = new(KeyMoveStates.Off, false, client => client.TryFillAsync("k", new Item("v"), null, Ct).AsTask()),
        ["a refresh in off"] = new(KeyMoveStates.Off, false, client => client.RefreshAsync("k", CacheExpiry.After(TimeSpan.FromMinutes(1)), Ct).AsTask()),
        ["an expire time read in off"] = new(KeyMoveStates.Off, true, client => client.ExpireTimeAsync("k", Ct).AsTask()),
        ["a swap in off"] = new(KeyMoveStates.Off, false, client => client.SetIfChangedAsync("k", new Item("v"), EqualityComparer<Item>.Default, null, Ct).AsTask()),
    };

    public static TheoryData<string> Names => [.. Operations.Keys];

    public static TheoryData<string, bool> UnknownWrites
    {
        get
        {
            var data = new TheoryData<string, bool>();
            foreach (var stage in new[] { KeyMoveStates.Off, InstanceMoveRig.DoneSwept })
            {
                data.Add(stage, false);
                data.Add(stage, true);
            }

            return data;
        }
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [MemberData(nameof(Names))]
    public async Task An_operation_that_touches_the_source_holds_the_epoch_gate_until_it_ends(string name)
    {
        var operation = Operations[name];
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task Hold()
        {
            entered.TrySetResult();
            return release.Task;
        }

        var options = operation.Reads
            ? new InstanceMoveRig.RigOptions { ReadsOnSrc = database => DatabaseHooks.BeforeFirst(database, Hold) }
            : new InstanceMoveRig.RigOptions { EffectsOnSrc = database => DatabaseHooks.BeforeFirst(database, Hold) };
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: options);
        var state = await rig.UseAsync(operation.Stage);
        var gate = rig.Runtime.Gate;

        var running = operation.Run(rig.Client);
        (await Task.WhenAny(entered.Task, running)).Should().BeSameAs(entered.Task);
        gate.Switch(rig.Kit.Group, state.Ep + 1, "next");

        gate.OlderUnits(rig.Kit.Group).Should().Be(1, "a move that shows the next identity waits for the operation");
        release.SetResult();
        await running;
        gate.OlderUnits(rig.Kit.Group).Should().Be(0);
    }

    [Fact]
    public async Task An_operation_whose_gate_holds_another_identity_than_the_adopted_state_sends_nothing()
    {
        var sent = 0;
        IDatabase Count(IDatabase database) => DatabaseHooks.Counting(database, () => Interlocked.Increment(ref sent));
        var options = new InstanceMoveRig.RigOptions { ReadsOnSrc = Count, ReadsOnDst = Count, EffectsOnSrc = Count, EffectsOnDst = Count };
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: options);
        var state = await rig.UseAsync(KeyMoveStates.Copying);
        rig.Runtime.Gate.Switch(rig.Kit.Group, state.Ep + 1, "next");

        var read = await rig.Client.ReadAsync("k", Ct);
        var write = await rig.EndsAsync(rig.Client.SetAsync("k", new Item("v"), null, Ct));

        read.Kind.Should().Be(ReadOutcome.Unavailable);
        write.Outcome.Should().Be(WriteOutcome.NotSent);
        Volatile.Read(ref sent).Should().Be(0);
        rig.Runtime.Gate.OlderUnits(rig.Kit.Group).Should().Be(0);
    }

    [Theory]
    [MemberData(nameof(UnknownWrites))]
    public async Task A_plain_write_that_times_out_keeps_its_unit_counted_until_the_settle_window_has_passed(string stage, bool remove)
    {
        static IDatabase Lost(IDatabase database) => DatabaseHooks.Failing(database, () => new TimeoutException("The reply was lost."));
        var options = new InstanceMoveRig.RigOptions { EffectsOnSrc = Lost, EffectsOnDst = Lost };
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: options);
        var state = await rig.UseAsync(stage);
        var gate = rig.Runtime.Gate;
        var time = rig.Kit.Time;

        var result = remove ? await rig.Client.RemoveAsync("k", Ct) : await rig.Client.SetAsync("k", new Item("v"), null, Ct);
        gate.Switch(rig.Kit.Group, state.Ep + 1, "next");

        result.Should().Be(WriteResult.UnknownWithin(InstanceMoveRig.Settle));
        gate.OlderUnits(rig.Kit.Group).Should().Be(1, "the command may still land, so the next identity waits for it");
        time.Advance(InstanceMoveRig.Settle - TimeSpan.FromSeconds(1));
        gate.OlderUnits(rig.Kit.Group).Should().Be(1);
        time.Advance(TimeSpan.FromSeconds(1));
        gate.OlderUnits(rig.Kit.Group).Should().Be(0);
    }

    [Fact]
    public async Task A_write_that_is_not_sent_holds_no_unit_after_it_returns()
    {
        var breaker = new InstanceSourceBreaker(new InstanceSourceBreakerOptions { SrcDownBreaker = 1 }, new ManualTimeProvider(DateTimeOffset.UnixEpoch), _ => Task.CompletedTask);
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { Breaker = breaker });
        var state = await rig.UseAsync(KeyMoveStates.Off);
        breaker.Failed();

        var result = await rig.Client.SetAsync("k", new Item("v"), null, Ct);
        rig.Runtime.Gate.Switch(rig.Kit.Group, state.Ep + 1, "next");

        result.Outcome.Should().Be(WriteOutcome.NotSent);
        rig.Runtime.Gate.OlderUnits(rig.Kit.Group).Should().Be(0);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_write_runs_only_when_the_gate_shows_the_identity_of_the_state_whichever_was_set_first(bool gateFirst)
    {
        var sent = 0;
        IDatabase Count(IDatabase database) => DatabaseHooks.Counting(database, () => Interlocked.Increment(ref sent));
        var options = new InstanceMoveRig.RigOptions { ReadsOnSrc = Count, ReadsOnDst = Count, EffectsOnSrc = Count, EffectsOnDst = Count };
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: options);
        var state = await rig.UseAsync(KeyMoveStates.Copying);
        var runtime = rig.Runtime;
        runtime.SwitchesGate = false;
        runtime.Gate.Switch(rig.Kit.Group, state.Ep, state.Id);
        var next = state with { Ep = state.Ep + 1, Id = "next" };

        // The node adopts a state before its gate shows the identity, or the gate shows it before the state is adopted: the write waits in both.
        if (gateFirst)
        {
            runtime.Gate.Switch(rig.Kit.Group, next.Ep, next.Id);
        }
        else
        {
            runtime.Current = next;
        }

        var sentEarly = -1;
        runtime.CatchingUp = () =>
        {
            sentEarly = sentEarly < 0 ? Volatile.Read(ref sent) : sentEarly;
            runtime.Gate.Switch(rig.Kit.Group, next.Ep, next.Id);
            runtime.Current = next;
            return Task.CompletedTask;
        };
        await rig.EndsAsync(rig.Client.SetAsync("k", new Item("v"), null, Ct));

        sentEarly.Should().Be(0);
        Volatile.Read(ref sent).Should().BeGreaterThan(0, "once the gate and the state agree the write is admitted");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_read_whose_node_adopted_a_state_its_gate_does_not_show_yet_moves_the_gate_and_answers(bool hash)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        var state = await rig.UseAsync(KeyMoveStates.Copying);
        var runtime = rig.Runtime;
        (await rig.Client.SetAsync("k", new Item("v"), null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await rig.HashClient.SetAsync("h", new Dictionary<string, Item?> { ["a"] = new Item("v") }, new HashWriteOptions(HashCacheSetOption.KeyReplace, null), Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        var lagging = new InstanceMoveRuntimeStub { Witness = runtime.Witness, Writer = runtime.Writer, Breaker = runtime.Breaker, Current = state, SwitchesGate = false };
        lagging.Gate.Switch(rig.Kit.Group, state.Ep - 1, "older");
        var client = new InstanceMoveClient<Item>(rig.Kit.Group, rig.Cache, key => rig.Kit.LibraryPrefix + key, ItemCodec.Instance, lagging, rig.Kit.Time, () => InstanceMoveRig.Settle);
        var hashClient = new InstanceMoveHashClient<Item>(
            rig.Kit.Group, rig.Cache with { MaxHashFields = InstancePromotionOptions.DefaultMaxHashFields }, key => rig.Kit.LibraryPrefix + key, new ItemHashCodec(systemFields: true), lagging, rig.Kit.Time, () => InstanceMoveRig.Settle);

        // The ack tick has not moved the gate to the adopted state: the read moves it, with no state read.
        var found = hash ? (await hashClient.ReadAsync("h", null, Ct)).Kind : (await client.ReadAsync("k", Ct)).Kind;

        found.Should().Be(ReadOutcome.Found);
        lagging.CatchUps.Should().Be(1);
    }

    private sealed record Operation(string Stage, bool Reads, Func<InstanceMoveClient<Item>, Task> Run);
}
