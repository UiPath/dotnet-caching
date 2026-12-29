using UiPath.Caching.Migration.KeyMove;
using static UiPath.Caching.Migration.Tests.LibraryTests.KeyMove.PlannerKit;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>Every node uses the mode the move was started in; without a move the setting decides, then what the servers give.</summary>
public sealed class EvidenceModeTests
{
    private const string Other = "g2";

    private readonly ManualTimeProvider _time = new(DateTimeOffset.UnixEpoch);
    private readonly Dictionary<string, StateRecord?> _states = [];
    private readonly List<KeyMoveAlert> _alerts = [];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("S1", true, "", false)]
    [InlineData("S1", true, "s", true)]
    [InlineData("S3", false, "", false)]
    [InlineData("S3", false, "s", true)]
    [InlineData("S0", true, "", null)]
    [InlineData("S0", true, "s", true)]
    [InlineData("S5", true, "", null)]
    [InlineData("S5", true, "s", true)]
    public void A_state_binds_the_nodes_to_the_mode_it_names_until_its_move_is_over(string state, bool durable, string field, bool? simple) =>
        EvidenceMode.Of(Stored(state, field, durable)).Should().Be(simple switch
        {
            true => FailoverEvidence.Simple,
            false => FailoverEvidence.Strong,
            null => null,
        });

    [Fact]
    public void A_done_state_binds_until_its_sweep_is_over() => EvidenceMode.Of(State("S5")).Should().Be(FailoverEvidence.Strong);

    [Fact]
    public void An_off_state_binds_until_its_sweep_of_the_destination_is_over()
    {
        EvidenceMode.Of(State().With((StateFields.DestinationSweepPending, "id10"))).Should().Be(FailoverEvidence.Strong);
        EvidenceMode.Of(State().With((StateFields.DestinationSweepPending, "id9"))).Should().BeNull("the mark of an older state asks for nothing");
    }

    [Fact]
    public void An_off_state_binds_while_the_exit_is_not_durable_and_not_when_a_group_was_only_enrolled()
    {
        EvidenceMode.Of(State(durable: false, prev: "S1:fwd:0:9:id9")).Should().Be(FailoverEvidence.Strong);
        EvidenceMode.Of(State(durable: false, prev: "S0:none:0:10:id10")).Should().BeNull();
        EvidenceMode.Of(State().With((StateFields.ColdStart, "1"))).Should().Be(FailoverEvidence.Strong, "a cold start is a move that skips the copy");
    }

    [Fact]
    public async Task A_node_whose_servers_give_the_strong_evidence_uses_it_and_never_asks_again()
    {
        var mode = Mode();
        mode.ShouldAsk().Should().BeTrue();
        mode.StrongGiven.Should().BeNull();

        await AskAsync(mode, EvidenceAnswer.Given, EvidenceAnswer.Given);
        _time.Advance(TimeSpan.FromHours(1));

        mode.StrongGiven.Should().BeTrue();
        mode.WantsSimple().Should().BeFalse();
        mode.ShouldAsk().Should().BeFalse();
        _alerts.Should().BeEmpty();
    }

    [Fact]
    public async Task One_side_that_lacks_the_evidence_gives_the_simple_mode_for_both_and_one_alert_with_the_reason()
    {
        var mode = Mode();

        await AskAsync(mode, EvidenceAnswer.Given, Lacks("INFO has no master_replid"));
        await AskAsync(mode, EvidenceAnswer.Given, Lacks("INFO has no master_replid"));

        mode.WantsSimple().Should().BeTrue();
        _alerts.Select(alert => (alert.Group, alert.Code, alert.Detail)).Should().Equal(("", "instance_evidence_fallback", "dst: INFO has no master_replid"));
    }

    [Fact]
    public async Task Each_side_that_lacks_the_evidence_has_its_own_alert()
    {
        await AskAsync(Mode(), Lacks("one"), Lacks("two"));

        _alerts.Select(alert => alert.Detail).Should().Equal("src: one", "dst: two");
    }

    [Fact]
    public async Task A_side_without_an_answer_chooses_nothing_and_is_asked_again_after_two_seconds()
    {
        var mode = Mode();

        await AskAsync(mode, EvidenceAnswer.Given, EvidenceAnswer.None);

        mode.StrongGiven.Should().BeNull();
        mode.WantsSimple().Should().BeFalse();
        mode.ShouldAsk().Should().BeFalse();
        _time.Advance(EvidenceMode.AskAgainAfter);
        mode.ShouldAsk().Should().BeTrue();
        _alerts.Should().BeEmpty();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_side_that_stops_answering_keeps_what_it_said(bool given)
    {
        var mode = Mode();
        await AskAsync(mode, EvidenceAnswer.Given, given ? EvidenceAnswer.Given : Lacks("no field"));

        await AskAsync(mode, EvidenceAnswer.None, EvidenceAnswer.None);

        mode.StrongGiven.Should().Be(given);
    }

    [Fact]
    public async Task A_failed_proof_asks_the_servers_again_at_most_every_ten_seconds()
    {
        var mode = Mode();
        await AskAsync(mode, EvidenceAnswer.Given, EvidenceAnswer.Given);

        mode.Doubt();
        mode.ShouldAsk().Should().BeFalse();
        _time.Advance(EvidenceMode.DoubtAfter);
        mode.ShouldAsk().Should().BeTrue();

        await AskAsync(mode, EvidenceAnswer.Given, EvidenceAnswer.Given);
        _time.Advance(EvidenceMode.DoubtAfter);
        mode.ShouldAsk().Should().BeFalse("the doubt went with the answer");
    }

    [Fact]
    public void The_setting_forces_the_simple_mode_without_a_question_or_an_alert()
    {
        var mode = Mode(FailoverEvidence.Simple);

        mode.Simple.Should().BeTrue();
        mode.WantsSimple().Should().BeTrue();
        mode.ShouldAsk().Should().BeFalse();
        _alerts.Should().BeEmpty();
    }

    [Fact]
    public async Task A_running_simple_move_takes_a_node_with_strong_servers_along_until_it_is_over()
    {
        var mode = Mode();
        await AskAsync(mode, EvidenceAnswer.Given, EvidenceAnswer.Given);

        _states[Group] = Stored("S2", "s");
        mode.WantsSimple().Should().BeTrue();
        mode.MovesInSimple().Should().BeTrue();
        mode.Judge(_states[Group]!, simple: false).Should().Be(EvidenceVerdict.Wait);
        mode.Judge(_states[Group]!, simple: true).Should().Be(EvidenceVerdict.Go);

        _states[Group] = Stored("S5", "");
        mode.WantsSimple().Should().BeFalse();
        mode.MovesInSimple().Should().BeFalse();
    }

    [Fact]
    public async Task A_lost_state_keeps_the_mode_of_its_move()
    {
        var mode = Mode();
        await AskAsync(mode, EvidenceAnswer.Given, EvidenceAnswer.Given);
        _states[Group] = Stored("S2", "s");
        mode.WantsSimple().Should().BeTrue();

        _states[Group] = null;

        mode.WantsSimple().Should().BeTrue("a state that is not there says nothing about the move");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_running_strong_move_is_held_while_a_server_lacks_the_evidence_and_goes_on_when_it_gives_it(bool forced)
    {
        var mode = Mode(forced ? FailoverEvidence.Simple : FailoverEvidence.Strong);
        _states[Group] = Stored("S2", "");

        mode.WantsSimple().Should().BeFalse("the two forms are never mixed in one move");
        await AskAsync(mode, EvidenceAnswer.Given, Lacks("no field"));
        mode.WantsSimple().Should().BeFalse();
        mode.Judge(_states[Group]!, simple: false).Should().Be(EvidenceVerdict.Lost);

        _time.Advance(EvidenceMode.AskAgainAfter);
        mode.ShouldAsk().Should().BeTrue("a held move waits for the server");
        await AskAsync(mode, EvidenceAnswer.Given, EvidenceAnswer.Given);
        mode.Judge(_states[Group]!, simple: false).Should().Be(EvidenceVerdict.Go);
    }

    [Fact]
    public async Task A_strong_move_next_to_a_simple_one_is_held_until_the_simple_one_is_over()
    {
        var mode = Mode();
        await AskAsync(mode, EvidenceAnswer.Given, EvidenceAnswer.Given);
        _states[Group] = Stored("S2", "");
        _states[Other] = Stored("S2", "s");

        mode.WantsSimple().Should().BeTrue();
        mode.Judge(_states[Group]!, simple: true).Should().Be(EvidenceVerdict.Lost);

        _states[Other] = Stored("S5", "");
        mode.WantsSimple().Should().BeFalse();
        mode.Judge(_states[Group]!, simple: true).Should().Be(EvidenceVerdict.Wait, "the services are about to be built again");
        mode.Judge(_states[Group]!, simple: false).Should().Be(EvidenceVerdict.Go);
    }

    [Fact]
    public async Task A_state_without_a_move_lets_every_mode_work_on_it()
    {
        var mode = Mode();
        await AskAsync(mode, Lacks("no field"), EvidenceAnswer.Given);

        mode.Judge(State(), simple: true).Should().Be(EvidenceVerdict.Go);
        mode.Judge(Stored("S5", ""), simple: false).Should().Be(EvidenceVerdict.Go);
    }

    [Fact]
    public async Task A_start_is_unsettled_until_every_side_gives_the_strong_evidence_or_the_node_uses_the_simple_mode()
    {
        var mode = Mode();
        var strong = new WiredEvidence(mode, Simple: false, OneSlot: true);

        strong.Start.Unsettled.Should().Be("server_unanswered");
        await AskAsync(mode, EvidenceAnswer.Given, Lacks("no field"));
        strong.Start.Unsettled.Should().Be("instance_evidence_lost");
        (strong with { Simple = true }).Start.Unsettled.Should().BeNull();
        await AskAsync(mode, EvidenceAnswer.Given, EvidenceAnswer.Given);
        strong.Start.Unsettled.Should().BeNull();
    }

    private static EvidenceAnswer Lacks(string reason) => new(true, reason);

    private static StateRecord Stored(string state, string field, bool durable = true)
    {
        var stored = State(state, durable: durable, prev: "S1:fwd:0:9:id9", swept: state == "S5" ? "id10" : "");
        return field.Length == 0 ? stored : stored.With((StateFields.FailoverEvidence, field));
    }

    private static Task AskAsync(EvidenceMode mode, EvidenceAnswer src, EvidenceAnswer dst) =>
        mode.AskAsync([("src", _ => Task.FromResult(src)), ("dst", _ => Task.FromResult(dst))], Ct);

    private EvidenceMode Mode(FailoverEvidence setting = FailoverEvidence.Strong) => new(setting, [Group, Other], group => _states.GetValueOrDefault(group), _alerts.Add, _time);
}
