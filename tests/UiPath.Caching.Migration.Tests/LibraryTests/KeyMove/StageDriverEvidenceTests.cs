using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The leader writes the failover evidence of a move into its state, works only on a move of its own mode, and takes the field away when the move is over.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class StageDriverEvidenceTests(RedisContainerFixture fixture)
{
    private const string Field = "fe";
    private static readonly TimeSpan Ten = TimeSpan.FromSeconds(10);
    private static readonly EvidenceAnswer Lacks = new(true, "INFO has no master_replid");

    private StateRecord? _seen;

    [Fact]
    public async Task A_simple_start_writes_the_mode_with_the_state_and_every_step_keeps_it_until_the_end()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.Claims = true;
        kit.Mover.Report = FakeMoverStatus.Drained();
        await kit.SetLeaseFenceAsync();
        await kit.PrepareAsync();
        var driver = kit.CreateDriver(completeSweep: (_, _, _, _) => Task.FromResult(true), evidence: new WiredEvidence(Mode(kit, FailoverEvidence.Simple), true, true));
        var modes = new List<(string State, string Mode)>();
        var done = await StepUntilAsync(kit, driver, state => state is { State: "S5", Durable: true }, modes);
        await StepAsync(kit, driver);
        (await kit.StateAsync()).Field(Field).Should().Be("s", "the sweep of the done state still proves its deletes");
        kit.Claim.Calls.SkipWhile(call => call != "open").Should().NotBeEmpty().And.NotContain("expire-marks", "the marks have no expiry while a group moves");

        await kit.Kit.Db.HashSetAsync(kit.Kit.StateKey, StateFields.Swept, done.Id);
        kit.Claim.ExpireMarks = ClaimOutcome.Failed;
        await StepAsync(kit, driver);
        await StepAsync(kit, driver);
        (await kit.StateAsync()).Field(Field).Should().Be("s", "the claim of the group still stands, and its end takes proofs too");

        kit.Claim.ExpireMarks = ClaimOutcome.Done;
        await StepUntilAsync(kit, driver, state => state.Field(Field).Length == 0);

        modes.Where(mode => mode.State != "S0").Should().OnlyContain(mode => mode.Mode == "s");
        modes.Select(mode => mode.State).Distinct().Should().Equal("S0", "S1", "S3", "S4", "S5");
        (await kit.StateAsync()).MoveFinished.Should().BeTrue();
        kit.Claim.Calls.Should().EndWith("expire-marks");
    }

    [Fact]
    public async Task A_strong_start_writes_no_mode_and_removes_one_that_an_earlier_move_left()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        await kit.Kit.Db.HashSetAsync(kit.Kit.StateKey, Field, "old");
        var mode = Mode(kit, FailoverEvidence.Strong);
        await AnswerAsync(mode, EvidenceAnswer.Given);
        var driver = kit.CreateDriver(evidence: new WiredEvidence(mode, false, true));

        await StepUntilAsync(kit, driver, state => state.State == "S1");

        (await kit.Kit.Db.HashExistsAsync(kit.Kit.StateKey, Field)).Should().BeFalse();
        kit.Claim.Calls.Should().NotContain("expire-marks");
    }

    [Fact]
    public async Task A_running_strong_move_is_held_while_the_server_lacks_the_evidence_and_goes_on_by_itself()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        var mode = Mode(kit, FailoverEvidence.Strong);
        await AnswerAsync(mode, EvidenceAnswer.Given);
        var driver = kit.CreateDriver(evidence: new WiredEvidence(mode, false, true));
        var before = await StepUntilAsync(kit, driver, state => state is { State: "S1", Durable: true });

        await AnswerAsync(mode, Lacks);
        await StepAsync(kit, driver);
        await StepAsync(kit, driver);

        var held = await kit.StateAsync();
        held.HoldAuto.Should().Be("instance_evidence_lost");
        held.Identity.Should().Be(before.Identity);
        kit.Alerts.Where(alert => alert.Code == "held").Should().Equal(("held", "auto:instance_evidence_lost"));

        await AnswerAsync(mode, EvidenceAnswer.Given);
        var next = await StepUntilAsync(kit, driver, state => state is { State: "S3", Durable: true });
        next.HoldAuto.Should().BeEmpty();
        next.Field(Field).Should().BeEmpty();
    }

    [Theory]
    [InlineData("S1", false)]
    [InlineData("S5", true)]
    public async Task The_hold_goes_when_the_evidence_is_back_in_a_pending_transition_and_in_an_unswept_done_state(string stage, bool durable)
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.Claims = true;
        kit.Mover.Report = FakeMoverStatus.Drained();
        await kit.SetLeaseFenceAsync();
        await kit.PrepareAsync();
        var mode = Mode(kit, FailoverEvidence.Strong);
        await AnswerAsync(mode, EvidenceAnswer.Given);
        var driver = kit.CreateDriver(completeSweep: (_, _, _, _) => Task.FromResult(false), evidence: new WiredEvidence(mode, false, true));
        await StepUntilAsync(kit, driver, state => state.State == stage && state.Durable);
        await kit.Kit.Db.HashSetAsync(kit.Kit.StateKey, StateFields.Durable, durable ? 1 : 0);
        await AnswerAsync(mode, Lacks);
        await StepAsync(kit, driver);
        (await kit.StateAsync()).HoldAuto.Should().Be("instance_evidence_lost");

        await AnswerAsync(mode, EvidenceAnswer.Given);
        await StepAsync(kit, driver);

        var after = await kit.StateAsync();
        after.HoldAuto.Should().BeEmpty();
        after.State.Should().Be(stage);
    }

    [Theory]
    [InlineData("S1", true)]
    [InlineData("S1", false)]
    [InlineData("S5", true)]
    public async Task A_new_leader_keeps_the_hold_until_its_servers_answered(string stage, bool durable)
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.Claims = true;
        kit.Mover.Report = FakeMoverStatus.Drained();
        await kit.SetLeaseFenceAsync();
        await kit.PrepareAsync();
        var mode = Mode(kit, FailoverEvidence.Strong);
        await AnswerAsync(mode, EvidenceAnswer.Given);
        var driver = kit.CreateDriver(completeSweep: (_, _, _, _) => Task.FromResult(false), evidence: new WiredEvidence(mode, false, true));
        await StepUntilAsync(kit, driver, state => state.State == stage && state.Durable);
        await kit.Kit.Db.HashSetAsync(kit.Kit.StateKey, [new StackExchange.Redis.HashEntry(StateFields.Durable, durable ? 1 : 0), new StackExchange.Redis.HashEntry(StateFields.HoldAuto, EvidenceMode.LostHold)]);
        var unanswered = Mode(kit, FailoverEvidence.Strong);
        var next = kit.CreateDriver(completeSweep: (_, _, _, _) => Task.FromResult(false), evidence: new WiredEvidence(unanswered, false, true));

        await StepAsync(kit, next);
        (await kit.StateAsync()).Should().Match<StateRecord>(state => state.HoldAuto == EvidenceMode.LostHold && state.State == stage);

        await AnswerAsync(unanswered, EvidenceAnswer.Given);
        await StepAsync(kit, next);
        (await kit.StateAsync()).HoldAuto.Should().BeEmpty();
    }

    [Fact]
    public async Task The_step_that_lifts_the_hold_goes_no_further()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        var mode = Mode(kit, FailoverEvidence.Strong);
        await AnswerAsync(mode, EvidenceAnswer.Given);
        var driver = kit.CreateDriver(evidence: new WiredEvidence(mode, false, true));
        await StepUntilAsync(kit, driver, state => state is { State: "S1", Durable: true });
        for (var step = 0; step < 5; step++)
        {
            // Every other condition of the next transition is met meanwhile.
            await kit.Kit.Db.HashSetAsync(kit.Kit.StateKey, StateFields.HoldAuto, EvidenceMode.LostHold);
            await StepAsync(kit, driver);
            (await kit.StateAsync()).Should().Match<StateRecord>(state => state.HoldAuto.Length == 0 && state.State == "S1", "the pause of an instance move looks at the servers before the next transition");
        }

        await StepAsync(kit, driver);
        (await kit.StateAsync()).State.Should().Be("S3");
    }

    [Fact]
    public async Task The_hold_stays_while_the_group_has_another_reason_to_stop()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        var mode = Mode(kit, FailoverEvidence.Strong);
        await AnswerAsync(mode, EvidenceAnswer.Given);
        var driver = kit.CreateDriver(evidence: new WiredEvidence(mode, false, true));
        await StepUntilAsync(kit, driver, state => state is { State: "S1", Durable: true });
        await kit.Kit.Db.HashSetAsync(kit.Kit.StateKey, StateFields.HoldAuto, EvidenceMode.LostHold);
        kit.Fleet.Nodes[1].Km = false;

        await StepAsync(kit, driver);

        (await kit.StateAsync()).HoldAuto.Should().Be(EvidenceMode.LostHold);
        kit.Fleet.Nodes[1].Km = true;
        await StepAsync(kit, driver);
        (await kit.StateAsync()).HoldAuto.Should().BeEmpty();
    }

    [Fact]
    public async Task A_blocked_start_asks_the_servers_again()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        kit.Fleet.Nodes[1].FormatSettled = false;
        var mode = Mode(kit, FailoverEvidence.Strong);
        await AnswerAsync(mode, EvidenceAnswer.Given);
        var driver = kit.CreateDriver(evidence: new WiredEvidence(mode, false, true));

        await StepAsync(kit, driver);

        kit.Alerts.Should().Contain(("start_blocked", "start.format_settled:n2"));
        mode.ShouldAsk().Should().BeTrue("a server that changed can show only as a gate that stays closed");
    }

    [Fact]
    public async Task A_leader_in_the_strong_mode_leaves_a_simple_move_alone_until_it_has_changed()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.Claims = true;
        await kit.PrepareAsync();
        var simple = kit.CreateDriver(evidence: new WiredEvidence(Mode(kit, FailoverEvidence.Simple), true, true));
        await StepUntilAsync(kit, simple, state => state is { State: "S1", Durable: true });
        var mode = Mode(kit, FailoverEvidence.Strong);
        await AnswerAsync(mode, EvidenceAnswer.Given);
        var stored = await kit.Kit.Db.HashGetAllAsync(kit.Kit.StateKey);
        var claims = kit.Claim.Calls.Count;

        var strong = kit.CreateDriver(evidence: new WiredEvidence(mode, false, true));
        await StepAsync(kit, strong);
        await StepAsync(kit, strong);

        (await kit.Kit.Db.HashGetAllAsync(kit.Kit.StateKey)).Should().BeEquivalentTo(stored);
        kit.Claim.Calls.Should().HaveCount(claims);
        mode.WantsSimple().Should().BeTrue("the node builds its services again for the mode of the move");
    }

    [Fact]
    public async Task An_exit_takes_the_mode_away_once_the_off_state_is_durable()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.Claims = true;
        await kit.PrepareAsync();
        var driver = kit.CreateDriver(evidence: new WiredEvidence(Mode(kit, FailoverEvidence.Simple), true, true));
        await StepUntilAsync(kit, driver, state => state is { State: "S1", Durable: true });
        kit.Fleet.All(node => node.Fl = 0);

        var off = await StepUntilAsync(kit, driver, state => state is { State: "S0", Durable: true } && state.Field(Field).Length == 0);

        off.Ep.Should().BeGreaterThan(1);
        kit.Claim.Calls.Should().EndWith("expire-marks");
    }

    [Fact]
    public async Task The_abandon_of_a_finished_move_names_the_mode_again_until_its_purge_is_over()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.Claims = true;
        kit.Facts.AcceptRefill = true;
        kit.Mover.Report = FakeMoverStatus.Drained();
        await kit.SetLeaseFenceAsync();
        await kit.PrepareAsync();
        var driver = kit.CreateDriver(completeSweep: (_, _, _, _) => Task.FromResult(true), evidence: new WiredEvidence(Mode(kit, FailoverEvidence.Simple), true, true));
        var done = await StepUntilAsync(kit, driver, state => state is { State: "S5", Durable: true });
        await kit.Kit.Db.HashSetAsync(kit.Kit.StateKey, StateFields.Swept, done.Id);
        await StepUntilAsync(kit, driver, state => state.Field(Field).Length == 0);

        (await kit.Commands.AbandonAsync(kit.Group, ApprovalKinds.ConfirmTexts[ApprovalKinds.Abandon], "op", CancellationToken.None)).Should().Be(ApproveResult.Stored);
        var flipped = await StepUntilAsync(kit, driver, state => state.State == "S0");
        flipped.Field(Field).Should().Be("s");
        kit.Fleet.All(node => node.Recycles = true);

        var off = await StepUntilAsync(kit, driver, state => state.State == "S0" && state.Field(Field).Length == 0);

        off.Field(StateFields.ColdStart).Should().BeEmpty("the purge proves its deletes in the mode of the state");
    }

    private static Task AnswerAsync(EvidenceMode mode, EvidenceAnswer answer) => mode.AskAsync([("server", _ => Task.FromResult(answer))], CancellationToken.None);

    private EvidenceMode Mode(DriverKit kit, FailoverEvidence setting) => new(setting, [kit.Group], _ => _seen, null, kit.Kit.Time);

    private async Task StepAsync(DriverKit kit, StageDriver driver)
    {
        _seen = await kit.StateAsync();
        await driver.StepAsync(kit.Group, CancellationToken.None);
        kit.Kit.Time.Advance(Ten);
        _seen = await kit.StateAsync();
    }

    private async Task<StateRecord> StepUntilAsync(DriverKit kit, StageDriver driver, Func<StateRecord, bool> reached, List<(string State, string Mode)>? modes = null)
    {
        for (var step = 0; step < 80; step++)
        {
            var state = await kit.StateAsync();
            modes?.Add((state.State, state.Field(Field)));
            if (reached(state))
            {
                return state;
            }

            await StepAsync(kit, driver);
        }

        var last = await kit.StateAsync();
        throw new Xunit.Sdk.XunitException($"The group stopped at {last.State} {last.Direction}, durable {last.Durable}. Alerts: {string.Join(" ", kit.Alerts.TakeLast(6).Select(a => $"{a.Code}{{{a.Detail}}}"))}");
    }
}
