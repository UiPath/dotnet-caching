using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.KeyMove;
using UiPath.Caching.Tests.Redis;
using RedisFixture = UiPath.Caching.Migration.Tests.Support.RedisFixture;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// A recovery keeps the generation of the move, whose markers stay valid, and L may take writes again after it. So it starts another run.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class RecoveredRunTests(RedisFixture fixture, RedisContainerFixture containers)
{
    private static readonly SequenceOptions StopBeforeCommit = new(BeforeCommit: _ => Task.FromResult<TransitionResult?>(new TransitionResult(TransitionOutcome.BarrierStuck, Detail: "stopped before the commit")));

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("S1", "fwd", true)]
    [InlineData("S2", "fwd", true)]
    [InlineData("S3", "fwd", true)]
    [InlineData("S4", "fwd", true)]
    [InlineData("S5", "fwd", true)]
    [InlineData("S1", "rev", true)]
    [InlineData("S1", "fwd", false)]
    [InlineData("S2", "fwd", false)]
    [InlineData("S3", "fwd", false)]
    [InlineData("S4", "fwd", false)]
    [InlineData("S5", "fwd", false)]
    [InlineData("S1", "rev", false)]
    public async Task Every_recovery_starts_a_run_and_keeps_the_generation(string state, string direction, bool recreate)
    {
        await using var kit = await StateKit.StandaloneAsync(containers, useScripts: true);
        var first = await RecoverAsync(kit, 40, state, direction, recreate);
        var second = await RecoverAsync(kit, 50, state, direction, recreate);

        var runs = new[] { ActedState.From(first).Run, ActedState.From(second).Run };

        runs.Should().NotContainNulls().And.NotContain("gen-c").And.OnlyHaveUniqueItems();
        new[] { first, second }.Select(s => direction == "rev" ? s.RetiringGeneration : s.ForwardGeneration).Should().AllBe("gen-c");
    }

    // The run goes on through the stages, back from copied to copying, and into the way back.
    [Fact]
    public async Task The_run_of_a_recovery_lasts_as_the_generation_does()
    {
        await using var kit = await StateKit.StandaloneAsync(containers, useScripts: true);
        var state = await RecoverAsync(kit, 40, "S3", "fwd", recreate: false);
        var run = ActedState.From(state).Run;

        foreach (var (next, direction) in new[] { ("S4", "fwd"), ("S3", "fwd"), ("S4", "fwd"), ("S5", "fwd"), ("S1", "rev") })
        {
            state = await MoveAsync(kit, state, next, direction, direction == "rev" ? BindingChange.Retire : BindingChange.None);
            ActedState.From(state).Run.Should().Be(run, "of {0} {1}", next, direction);
        }

        state = await MoveAsync(kit, state, "S3", "rev", BindingChange.ClearRetiring);
        ActedState.From(state).Run.Should().BeNull();
        state = await MoveAsync(kit, state, "S1", "fwd", BindingChange.Mint);
        ActedState.From(state).Run.Should().NotBeNull().And.NotBe(run);
    }

    // The run may change once too often here, which costs one read of L.
    [Fact]
    public async Task The_abandon_of_a_recovery_does_not_bring_the_run_from_before_it_back()
    {
        await using var kit = await StateKit.StandaloneAsync(containers, useScripts: true);
        var before = ActedState.From(await RecoverAsync(kit, 40, "S3", "fwd", recreate: false)).Run;
        var stopped = await kit.Recovery.ReassertAsync(kit.Group, "state lost", null, null, null, Ct, StopBeforeCommit);
        stopped.Transition!.Outcome.Should().Be(TransitionOutcome.BarrierStuck);

        (await kit.Sequence.AbandonAsync(kit.Group, false, 1, new SequenceOptions(), Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        var restored = (await kit.Store.ReadAsync(kit.Group, Ct))!;

        restored.ForwardGeneration.Should().Be("gen-c");
        ActedState.From(restored).Run.Should().NotBeNull().And.NotBe(before);
    }

    [Theory]
    [InlineData(true, "S1", false)]
    [InlineData(true, "S2", false)]
    [InlineData(true, "S3", false)]
    [InlineData(true, "S2", true)]
    [InlineData(false, "S1", false)]
    [InlineData(false, "S2", false)]
    [InlineData(false, "S3", false)]
    [InlineData(false, "S2", true)]
    public async Task A_fill_whose_read_was_before_a_recovery_loses_to_L(bool hash, string recovered, bool recreate)
    {
        await using var states = await StateKit.StandaloneAsync(containers, useScripts: true);
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await FollowAsync(kit, await RecoverAsync(states, 40, "S3", "fwd", recreate));
        var readIn = hash ? kit.Client.QuietRun : kit.Kit.Client.QuietRun;
        readIn.Should().NotBeNull();

        await RecoverAndWriteAsync(kit, states, recovered, recreate, hash);

        var text = new FillBox<Support.Item> { ReadIn = readIn };
        var fields = new HashFillBox<Support.Item> { ReadIn = readIn };
        var filled = hash
            ? await kit.Client.FillAsync("k", KeyMoveHashKit.Items(("a", "made")), new HashWriteOptions(HashCacheSetOption.KeyReplace, null), fields, Ct)
            : await kit.Kit.Client.FillAsync("k", new Support.Item("made"), null, text, Ct);

        filled.Outcome.Should().Be(WriteOutcome.NotSent);
        (hash ? fields.Stored?["a"]?.Name : text.Stored?.Name).Should().Be("newer");
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    [Theory]
    [InlineData("S1", false)]
    [InlineData("S2", false)]
    [InlineData("S3", false)]
    [InlineData("S2", true)]
    public async Task The_waiting_delete_of_a_fill_from_before_a_recovery_keeps_L(string recovered, bool recreate)
    {
        await using var states = await StateKit.StandaloneAsync(containers, useScripts: true);
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true);
        await kit.Kit.PrepareAsync("k");
        await FollowAsync(kit, await RecoverAsync(states, 40, "S3", "fwd", recreate));
        await kit.SetAsync(kit.L("k"), new Dictionary<string, string> { ["a"] = "1", ["b"] = "junk:x" });
        kit.Kit.Schedule.Hook = (step, _) => step == SchedulePointStep.SourceDelete ? throw new TimeoutException("The command was not sent.") : Task.CompletedTask;
        var box = new HashFillBox<Support.Item> { ObservedUnreadable = true, ReadIn = kit.Client.QuietRun };
        (await kit.Client.FillAsync("k", KeyMoveHashKit.Items(("a", "2")), new HashWriteOptions(HashCacheSetOption.KeyReplace, null), box, Ct)).Outcome.Should().Be(WriteOutcome.Unknown);
        kit.Kit.Schedule.Hook = null;
        await kit.Db.KeyDeleteAsync([kit.L("k"), kit.N("k")]);

        await RecoverAndWriteAsync(kit, states, recovered, recreate, hash: true);
        await kit.Client.Retries.RunDueAsync(all: true);

        (await kit.FieldsAsync(kit.L("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["a"] = "newer" });
        kit.Client.InFlightKeys.Should().BeEmpty();
    }

    // L takes a write in the state the recovery went back to, and the move goes on to copying.
    private static async Task RecoverAndWriteAsync(KeyMoveHashKit kit, StateKit states, string recovered, bool recreate, bool hash)
    {
        var state = await RecoverAsync(states, 50, recovered, "fwd", recreate);
        await FollowAsync(kit, state);
        if (hash)
        {
            await kit.SetAsync(kit.L("k"), new Dictionary<string, string> { ["a"] = "newer" });
        }
        else
        {
            await kit.Db.StringSetAsync(kit.L("k"), "newer");
        }

        if (recovered != "S3")
        {
            await FollowAsync(kit, await MoveAsync(states, state, "S3", "fwd", BindingChange.None));
        }
    }

    private static async Task FollowAsync(KeyMoveHashKit kit, StateRecord state)
    {
        await kit.Kit.AdvanceRecordsAsync("k", state.Ep, state.Id);
        kit.Kit.Adopt(state);
    }

    private static async Task<StateRecord> MoveAsync(StateKit kit, StateRecord from, string state, string direction, BindingChange change)
    {
        var target = StateKit.TargetFrom(from, state, direction, 1);
        var (set, clear) = Generations.Of(change, from, target.Id);
        (await kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(from), target with { Set = set, Clear = clear }, null, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        return (await kit.Store.ReadAsync(kit.Group, Ct))!;
    }

    // The state is lost, and the committed records show a state of the same move.
    private static async Task<StateRecord> RecoverAsync(StateKit kit, long ep, string state, string direction, bool recreate)
    {
        await kit.ControlDb.KeyDeleteAsync(kit.StateKey);
        var id = $"committed-{ep}";
        var record = kit.Names.Control(kit.Group, 0);
        var (fg, rg) = direction == "rev" ? (string.Empty, "gen-c") : ("gen-c", string.Empty);
        await kit.Scripts.ControlSyncAsync(record, new ControlRecord(ep, id, state, direction, "1", "S0", "none", "0", "39", "earlier-id", [("a", "g1")]) { BindingField = "fg", ForwardGeneration = fg, RetiringGeneration = rg });
        await kit.Scripts.ControlCommitAsync(record, ep, id);

        var result = recreate
            ? await kit.Recovery.RecreateAsync(kit.Group, [new PeerIdentity(state, direction, ep, id)], ["a"], null, Ct)
            : await kit.Recovery.ReassertAsync(kit.Group, "state lost", null, null, null, Ct);
        result.Transition!.Outcome.Should().Be(TransitionOutcome.Completed);
        return (await kit.Store.ReadAsync(kit.Group, Ct))!;
    }
}
