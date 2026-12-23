using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The Dst availability table for an instance group, driven through the monitor with a reader whose Dst can go down.</summary>
public sealed class InstanceGroupRulesTests
{
    private const string Group = "g1";

    private readonly InstanceReader _reader = new();
    private readonly ManualTimeProvider _time = new(DateTimeOffset.UnixEpoch);
    private readonly KeyMoveStateOptions _options = new();
    private readonly List<(string Group, string Code, string Detail)> _detailed = [];
    private readonly List<(string Group, string Code)> _plain = [];

    [Fact]
    public async Task A_dst_that_is_down_keeps_the_last_known_rules_with_home_on_the_src_and_the_node_stays_ready()
    {
        var monitor = await MonitorAtAsync(State("S1", 5, nPop: 0));
        _reader.DstDown = true;

        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);

        var rules = monitor.RulesFor(Group);
        rules.Should().Match<GroupRules>(r => r.Reads == ReadRule.Follow && r.Writes == WriteRule.Follow && r.Ready && !r.WithdrawAcks);
        rules.Alerts.Should().Equal("dst_unreachable");
        rules.Acting.Should().Be(new ActedState("S1", "fwd", 5, "id", 0, false));
    }

    [Fact]
    public async Task A_stale_dst_with_npop_zero_keeps_the_rules_and_a_single_server_group_still_goes_through_the_stale_row()
    {
        var instance = await MonitorAtAsync(State("S1", 5, nPop: 0));
        var plain = Monitor(instance: false);
        _reader.DstDown = false;
        await plain.StepAsync(Group, TestContext.Current.CancellationToken);
        _reader.DstDown = true;
        await instance.StepAsync(Group, TestContext.Current.CancellationToken);
        await plain.StepAsync(Group, TestContext.Current.CancellationToken);
        _time.Advance(TimeSpan.FromSeconds(70));

        instance.RulesFor(Group).Alerts.Should().Equal("dst_unreachable");
        instance.RulesFor(Group).Writes.Should().Be(WriteRule.Follow);
        plain.RulesFor(Group).Alerts.Should().Equal(["snapshot_stale"], "the single-server table is unchanged");
    }

    [Fact]
    public async Task A_state_that_holds_data_on_the_dst_fails_closed_when_the_dst_is_stale()
    {
        var monitor = await MonitorAtAsync(State("S3", 5, nPop: 1));
        _reader.DstDown = true;

        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);

        monitor.RulesFor(Group).Should().Match<GroupRules>(r => r.Reads == ReadRule.UnionStandardFirst && r.Writes == WriteRule.FailClosed && r.WithdrawAcks);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_closed_group_still_fails_closed_during_a_dst_outage(bool startup)
    {
        var monitor = startup ? Monitor(instance: true) : await MonitorAtAsync(State("S5", 5, nPop: 1));
        _reader.SampledRecord = Sample(5, "id", "S5", durable: true, np: 1);
        _reader.DstDown = true;

        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);

        var rules = monitor.RulesFor(Group);
        rules.Writes.Should().Be(WriteRule.FailClosed);
        rules.Alerts.Should().Contain("dst_unreachable");
    }

    [Fact]
    public async Task A_src_sample_with_a_different_identity_at_the_same_epoch_fails_closed_during_a_dst_outage()
    {
        var monitor = await MonitorAtAsync(State("S1", 5, nPop: 0));
        _reader.SampledRecord = Sample(5, "other", "S1", durable: true, np: 0);
        _reader.DstDown = true;

        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);

        var rules = monitor.RulesFor(Group);
        rules.Writes.Should().Be(WriteRule.FailClosed);
        rules.Alerts.Should().Contain("identity_conflict");
    }

    [Theory]
    [InlineData(0, true, "Follow", "Follow")]
    [InlineData(1, true, "UnionStandardFirst", "FailClosed")]
    public async Task A_newer_src_sample_with_dur_one_is_adopted_for_np_zero_and_closed_for_np_one(int np, bool durable, string reads, string writes)
    {
        var monitor = await MonitorAtAsync(State("S0", 5, nPop: 0, direction: "none"));
        _reader.DstDown = true;
        _reader.SampledRecord = Sample(6, "n", np == 0 ? "S1" : "S3", durable, np);

        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);

        var rules = monitor.RulesFor(Group);
        rules.Reads.ToString().Should().Be(reads);
        rules.Writes.ToString().Should().Be(writes);
        if (np == 0)
        {
            rules.Acting.Should().Be(new ActedState("S1", "fwd", 6, "n", 0, false), "the exact identity of the Src record");
        }
        else
        {
            rules.Acting!.Ep.Should().Be(5, "np=1 keeps the old identity in view");
        }
    }

    [Fact]
    public async Task A_newer_src_sample_with_dur_zero_waits_the_transition_wait_then_fails_closed_while_reads_follow_the_last_known_identity()
    {
        var monitor = await MonitorAtAsync(State("S0", 5, nPop: 0, direction: "none"));
        _reader.DstDown = true;
        _reader.SampledRecord = Sample(6, "n", "S3", durable: false, np: 1);

        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);

        var waiting = monitor.RulesFor(Group);
        waiting.Should().Match<GroupRules>(r => r.Reads == ReadRule.Follow && r.Writes == WriteRule.WaitThenFailClosed);
        waiting.WriteWait.Should().BeCloseTo(_options.TransitionWait, TimeSpan.FromSeconds(1));
        waiting.Acting!.Ep.Should().Be(5);

        _time.Advance(_options.TransitionWait + TimeSpan.FromSeconds(1));

        monitor.RulesFor(Group).Should().Match<GroupRules>(r => r.Reads == ReadRule.Follow && r.Writes == WriteRule.FailClosed);
    }

    [Theory]
    [InlineData(false, true, 0, false)]
    [InlineData(true, false, 0, false)]
    [InlineData(true, true, 1, false)]
    [InlineData(true, true, -1, false)]
    [InlineData(true, true, 0, true)]
    public void The_np_zero_src_fallback_needs_a_src_sample_dur_one_and_np_zero(bool srcHome, bool srcDurable, int np, bool allowed)
    {
        var sample = new ControlSample(6, "n", "S1", "fwd", true, NPop: np, SrcHome: srcHome, SrcDurable: srcDurable);

        GroupRuleEvaluator.SrcFallbackAdopts(sample, new ActedState("S0", "none", 5, "id", 0, false)).Should().Be(allowed);
    }

    [Fact]
    public void The_fallback_is_refused_for_records_that_disagree_and_for_an_identity_that_is_not_newer()
    {
        var sample = new ControlSample(6, "n", "S1", "fwd", true, NPop: 0, SrcHome: true, SrcDurable: true);

        GroupRuleEvaluator.SrcFallbackAdopts(sample with { Conflicting = true }, null).Should().BeFalse();
        GroupRuleEvaluator.SrcFallbackAdopts(sample, new ActedState("S1", "fwd", 6, "n", 0, false)).Should().BeFalse();
        GroupRuleEvaluator.SrcFallbackAdopts(sample, null).Should().BeTrue();
    }

    [Fact]
    public async Task A_sample_whose_identity_only_the_dst_holds_leaves_the_last_known_rules_in_force()
    {
        var monitor = await MonitorAtAsync(State("S0", 5, nPop: 0, direction: "none"));
        _reader.DstDown = true;
        _reader.SampledRecord = new ControlSample(6, "n", "S1", "fwd", false, NPop: 0);

        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);

        monitor.RulesFor(Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.Follow && r.Acting!.Ep == 5);
    }

    [Fact]
    public async Task Startup_with_no_dst_and_no_record_on_the_src_is_s0_and_with_a_blind_src_fails_closed()
    {
        var monitor = Monitor(instance: true);
        _reader.DstDown = true;

        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);
        monitor.RulesFor(Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.Follow && r.Acting == null && r.Ready);
        monitor.RulesFor(Group).Alerts.Should().Equal("dst_unreachable");

        var blind = Monitor(instance: true);
        _reader.SrcDown = true;
        await blind.StepAsync(Group, TestContext.Current.CancellationToken);
        blind.RulesFor(Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.FailClosed && r.Alerts.Contains("no_snapshot"));
    }

    [Fact]
    public async Task Startup_with_no_dst_and_no_last_known_state_adopts_a_matching_durable_src_record()
    {
        var monitor = Monitor(instance: true);
        _reader.DstDown = true;
        _reader.SampledRecord = Sample(6, "n", "S1", durable: true, np: 0);

        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);

        monitor.RulesFor(Group).Should().Match<GroupRules>(r => r.Reads == ReadRule.Follow && r.Writes == WriteRule.Follow && r.Acting!.Ep == 6);
    }

    [Fact]
    public async Task A_node_that_never_read_a_state_follows_off_while_the_dst_has_no_record_and_the_src_shows_no_move()
    {
        var monitor = Monitor(instance: true);
        monitor.Unanswered(Group).Should().BeTrue();

        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);

        var rules = monitor.RulesFor(Group);
        rules.Should().Match<GroupRules>(r => r.Reads == ReadRule.Follow && r.Writes == WriteRule.Follow && r.Acting == null && r.Ready);
        rules.Alerts.Should().BeEmpty();
        monitor.FollowedState(Group).Should().Match<StateRecord>(s => s.State == KeyMoveStates.Off && s.Durable);
        monitor.Unanswered(Group).Should().BeFalse();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_node_that_never_read_a_state_fails_closed_while_the_record_is_absent_and_the_src_shows_a_move_or_cannot_be_read(bool srcDown)
    {
        var monitor = Monitor(instance: true);
        _reader.SampledRecord = srcDown ? null : Sample(6, "n", "S1", durable: true, np: 0);
        _reader.SrcDown = srcDown;

        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);

        monitor.RulesFor(Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.FailClosed && r.Alerts.Contains("state_missing"));
        monitor.FollowedState(Group).Should().BeNull();
    }

    [Fact]
    public async Task A_node_that_never_read_a_state_follows_off_over_a_finished_format_moves_record_and_checks_it_once_per_identity()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.SampledRecord = Sample(3, "fmt", KeyMoveStates.Done, durable: true, np: 0);
        _reader.FormatResult = FormatMoveCheck.Finished;

        await monitor.StepAsync(Group, ct);
        await monitor.StepAsync(Group, ct);

        monitor.RulesFor(Group).Should().Match<GroupRules>(r => r.Reads == ReadRule.Follow && r.Writes == WriteRule.Follow && r.Acting == null && r.Alerts.Count == 0);
        monitor.FollowedState(Group).Should().Match<StateRecord>(s => s.State == KeyMoveStates.Off && s.Durable);
        _reader.FormatChecks.Should().Be(1);

        _reader.SampledRecord = Sample(4, "fmt2", KeyMoveStates.Done, durable: true, np: 0);
        _reader.FormatResult = FormatMoveCheck.Other;
        await monitor.StepAsync(Group, ct);

        _reader.FormatChecks.Should().Be(2);
        monitor.RulesFor(Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.FailClosed && r.Alerts.Contains("state_missing"));
        monitor.FollowedState(Group).Should().BeNull();
    }

    [Fact]
    public async Task A_failed_check_of_a_finished_format_moves_record_fails_closed_and_is_checked_again_at_the_next_poll()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.SampledRecord = Sample(3, "fmt", KeyMoveStates.Done, durable: true, np: 0);
        _reader.FormatResult = FormatMoveCheck.Finished;
        _reader.FormatCheckFails = true;

        await monitor.StepAsync(Group, ct);
        monitor.FollowedState(Group).Should().BeNull();

        _reader.FormatCheckFails = false;
        await monitor.StepAsync(Group, ct);

        monitor.FollowedState(Group).Should().Match<StateRecord>(s => s.State == KeyMoveStates.Off);
        _reader.FormatChecks.Should().Be(2);
    }

    [Theory]
    [InlineData(KeyMoveStates.Done, true)]
    [InlineData("S1", false)]
    public async Task After_a_finished_format_moves_record_a_sample_of_another_identity_that_is_not_done_or_whose_check_fails_fails_closed(string state, bool checkFails)
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.SampledRecord = Sample(3, "fmt", KeyMoveStates.Done, durable: true, np: 0);
        _reader.FormatResult = FormatMoveCheck.Finished;
        await monitor.StepAsync(Group, ct);
        monitor.FollowedState(Group).Should().NotBeNull();

        _reader.SampledRecord = Sample(4, "n", state, durable: true, np: 0);
        _reader.FormatCheckFails = checkFails;
        await monitor.StepAsync(Group, ct);

        monitor.RulesFor(Group).Writes.Should().Be(WriteRule.FailClosed);
        monitor.FollowedState(Group).Should().BeNull();
    }

    [Fact]
    public async Task An_unfinished_format_move_is_checked_at_each_poll_and_followed_once_it_finishes()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.SampledRecord = Sample(3, "fmt", KeyMoveStates.Done, durable: true, np: 0);
        _reader.FormatResult = FormatMoveCheck.Unfinished;
        await monitor.StepAsync(Group, ct);
        await monitor.StepAsync(Group, ct);
        monitor.FollowedState(Group).Should().BeNull();

        _reader.FormatResult = FormatMoveCheck.Finished;
        await monitor.StepAsync(Group, ct);
        await monitor.StepAsync(Group, ct);

        monitor.FollowedState(Group).Should().Match<StateRecord>(s => s.State == KeyMoveStates.Off);
        _reader.FormatChecks.Should().Be(3);
    }

    [Fact]
    public async Task No_format_check_runs_while_a_state_record_exists_or_once_the_node_has_a_last_known_state()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.StoredState = State(KeyMoveStates.Done, 5, nPop: 1);
        _reader.SampledRecord = Sample(5, "id", KeyMoveStates.Done, durable: true, np: 1);
        _reader.FormatResult = FormatMoveCheck.Finished;
        await monitor.StepAsync(Group, ct);
        _reader.FormatChecks.Should().Be(0);

        _reader.StoredState = null;
        await monitor.StepAsync(Group, ct);

        _reader.FormatChecks.Should().Be(0);
        monitor.FollowedState(Group).Should().Match<StateRecord>(s => s.State == KeyMoveStates.Done && s.Ep == 5);
    }

    [Theory]
    [InlineData(KeyMoveStates.Off, "none", "")]
    [InlineData(KeyMoveStates.Done, "fwd", "")]
    [InlineData(KeyMoveStates.Done, "fwd", "id")]
    public async Task A_node_whose_last_known_off_or_done_record_goes_absent_follows_that_state(string state, string direction, string swept)
    {
        var monitor = await MonitorAtAsync(FakeStateReader.Record(state, 5, direction: direction, nPop: state == KeyMoveStates.Done ? 1 : 0, swept: swept));
        _reader.StoredState = null;

        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);

        monitor.RulesFor(Group).Should().Match<GroupRules>(r => r.Reads == ReadRule.Follow && r.Writes == WriteRule.Follow);
        monitor.FollowedState(Group).Should().Match<StateRecord>(s =>
            s.State == state && s.Direction == direction && s.Ep == 5 && s.Id == "id" && s.Durable && s.Swept == swept);
    }

    [Fact]
    public async Task A_record_that_goes_absent_again_under_a_newer_last_known_state_stands_for_the_newer_one()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = await MonitorAtAsync(FakeStateReader.Record(KeyMoveStates.Off, 5, direction: "none"));
        _reader.StoredState = null;
        await monitor.StepAsync(Group, ct);
        monitor.FollowedState(Group)!.Ep.Should().Be(5);

        _reader.StoredState = FakeStateReader.Record(KeyMoveStates.Done, 6, id: "n", nPop: 1);
        await monitor.StepAsync(Group, ct);
        _reader.StoredState = null;
        await monitor.StepAsync(Group, ct);

        monitor.FollowedState(Group).Should().Match<StateRecord>(s => s.State == KeyMoveStates.Done && s.Ep == 6 && s.Id == "n");
    }

    [Fact]
    public async Task A_done_record_swept_between_two_absences_stands_for_the_swept_state()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = await MonitorAtAsync(FakeStateReader.Record(KeyMoveStates.Done, 5, nPop: 1));
        _reader.StoredState = null;
        await monitor.StepAsync(Group, ct);
        monitor.FollowedState(Group)!.Swept.Should().BeEmpty();

        _reader.StoredState = FakeStateReader.Record(KeyMoveStates.Done, 5, nPop: 1, swept: "id");
        await monitor.StepAsync(Group, ct);
        _reader.StoredState = null;
        await monitor.StepAsync(Group, ct);

        monitor.FollowedState(Group)!.Swept.Should().Be("id");
    }

    [Theory]
    [InlineData(KeyMoveStates.Off, "none")]
    [InlineData(KeyMoveStates.Done, "fwd")]
    public async Task A_node_whose_last_known_record_goes_absent_while_the_records_show_a_newer_epoch_has_no_state_to_follow(string state, string direction)
    {
        var monitor = await MonitorAtAsync(FakeStateReader.Record(state, 5, direction: direction, nPop: state == KeyMoveStates.Done ? 1 : 0));
        _reader.StoredState = null;
        _reader.SampledRecord = Sample(6, "n", "S1", durable: true, np: 0);

        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);

        monitor.FollowedState(Group).Should().BeNull("the node missed a move the records show");
    }

    [Fact]
    public async Task A_node_whose_last_known_moving_record_goes_absent_has_no_state_to_follow()
    {
        var monitor = await MonitorAtAsync(State("S3", 5, nPop: 1));
        _reader.StoredState = null;

        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);

        monitor.RulesFor(Group).Writes.Should().Be(WriteRule.FailClosed);
        monitor.FollowedState(Group).Should().BeNull();
    }

    [Fact]
    public async Task A_node_whose_first_dst_read_failed_is_no_longer_unanswered()
    {
        var monitor = Monitor(instance: true);
        _reader.DstDown = true;

        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);

        monitor.Unanswered(Group).Should().BeFalse("a failed read is retried by the poll, not by every cache read");
    }

    [Fact]
    public async Task A_fresh_dst_read_with_a_lower_ep_than_the_sample_stays_identity_conflict()
    {
        var monitor = Monitor(instance: true);
        _reader.StoredState = State("S1", 5, nPop: 0);
        _reader.SampledRecord = Sample(9, "other", "S1", durable: true, np: 0);

        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);

        monitor.RulesFor(Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.FailClosed && r.Alerts.Contains("identity_conflict"));
    }

    [Fact]
    public async Task An_initial_enrollment_older_than_a_finished_key_move_reports_instance_state_before_key_move_and_fails_closed()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.StoredState = InitialOff(5);
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        _reader.FormatResult = FormatMoveCheck.Finished;

        await monitor.StepAsync(Group, ct);
        await monitor.StepAsync(Group, ct);

        var rules = monitor.RulesFor(Group);
        rules.Should().Match<GroupRules>(r => r.Writes == WriteRule.FailClosed && r.Alerts.Contains("instance_state_before_key_move") && !r.Alerts.Contains("identity_conflict"));
        _reader.FormatChecks.Should().Be(1, "the key move is read once per identity");
        monitor.ConflictDetail(Group).Should().Contain(Group).And.Contain("ep 5, id id").And.Contain("ep 9, id km")
            .And.Contain("may predate").And.Contain("docs/how-to/key-move.md").And.NotContain("remove").And.NotContain("delete");
        monitor.ConflictDetail("unknown group").Should().BeNull();
        _detailed.Should().ContainSingle().Which.Should().Match<(string Group, string Code, string Detail)>(a => a.Group == Group && a.Code == "instance_state_before_key_move" && a.Detail.Contains("ep 9, id km"));
    }

    [Theory]
    [InlineData(7, "dst", false)]
    [InlineData(5, "other", false)]
    [InlineData(5, "id", true)]
    [InlineData(3, "dst", true)]
    public async Task A_destination_record_that_is_newer_or_conflicting_leaves_the_plain_conflict_whatever_the_source_key_move_says(long destinationEp, string destinationId, bool reported)
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.StoredState = InitialOff(5);
        _reader.DestinationRecord = Sample(destinationEp, destinationId, KeyMoveStates.Copying, durable: true, np: 1);
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        _reader.FormatResult = FormatMoveCheck.Finished;

        await monitor.StepAsync(Group, ct);
        await monitor.StepAsync(Group, ct);

        monitor.RulesFor(Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.FailClosed && r.Alerts.Contains("instance_state_before_key_move") == reported && r.Alerts.Contains("identity_conflict") == !reported);
        _reader.FormatChecks.Should().Be(reported ? 1 : 0, "a key move is read only for a conflict that both servers support");
        _detailed.Should().HaveCount(reported ? 1 : 0);
    }

    [Fact]
    public async Task Destination_slots_that_disagree_at_the_enrollments_epoch_leave_the_plain_conflict_below_a_higher_source_record()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.StoredState = InitialOff(5);
        _reader.DestinationRecord = Sample(5, "id", KeyMoveStates.Off, durable: true, np: 0) with { Conflicting = true };
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        _reader.FormatResult = FormatMoveCheck.Finished;

        await monitor.StepAsync(Group, ct);

        monitor.RulesFor(Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.FailClosed && r.Alerts.Contains("identity_conflict") && !r.Alerts.Contains("instance_state_before_key_move"));
        _reader.FormatChecks.Should().Be(0);
    }

    [Fact]
    public async Task An_answer_for_a_view_that_was_replaced_during_the_read_is_thrown_away()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.StoredState = InitialOff(5);
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        var stall = new TaskCompletionSource<FormatMoveCheck>(TaskCreationOptions.RunContinuationsAsynchronously);
        _reader.FormatHang = stall;
        var step = monitor.StepAsync(Group, ct);
        await _reader.FormatCheckStarted.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);

        // A catch-up reads another enrollment while the key move is being read.
        _reader.StoredState = InitialOff(5, "replacement");
        await monitor.CatchUpAsync(Group, TimeSpan.Zero, ct);
        stall.SetResult(FormatMoveCheck.Finished);
        await step.WaitAsync(TimeSpan.FromSeconds(10), ct);

        monitor.RulesFor(Group).Alerts.Should().Contain("identity_conflict").And.NotContain("instance_state_before_key_move", "the answer was read for an enrollment that is gone");
        _detailed.Should().BeEmpty();
        _plain.Should().BeEmpty("the replacement has not been diagnosed yet");

        await monitor.StepAsync(Group, ct);

        monitor.RulesFor(Group).Alerts.Should().Contain("instance_state_before_key_move");
        _detailed.Should().ContainSingle().Which.Detail.Should().Contain("id replacement");
        _plain.Should().BeEmpty();
    }

    [Fact]
    public async Task A_refused_write_does_not_tell_the_plain_conflict_while_the_key_move_is_being_read()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.StoredState = InitialOff(5);
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        var stall = new TaskCompletionSource<FormatMoveCheck>(TaskCreationOptions.RunContinuationsAsynchronously);
        _reader.FormatHang = stall;
        var step = monitor.StepAsync(Group, ct);
        await _reader.FormatCheckStarted.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);

        await monitor.CatchUpAsync(Group, TimeSpan.Zero, ct);
        stall.SetResult(FormatMoveCheck.Finished);
        await step.WaitAsync(TimeSpan.FromSeconds(10), ct);

        _plain.Should().NotContain(a => a.Code == "identity_conflict");
        _detailed.Should().ContainSingle().Which.Code.Should().Be("instance_state_before_key_move");
    }

    [Fact]
    public async Task The_steps_of_a_closed_group_keep_the_plain_conflict_back_while_its_cause_is_being_read_and_tell_it_after()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.StoredState = InitialOff(5);
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        _reader.FormatResult = FormatMoveCheck.Unfinished;
        var stall = new TaskCompletionSource<FormatMoveCheck>(TaskCreationOptions.RunContinuationsAsynchronously);
        _reader.FormatHang = stall;
        IReadOnlyList<StageAlert> wait = [new StageAlert("identity_conflict", Group), new StageAlert("flag_below_closed", "x")];
        var step = monitor.StepAsync(Group, ct);
        await _reader.FormatCheckStarted.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);

        var during = monitor.WithoutPendingConflict(Group, wait);
        monitor.RulesFor(Group).Writes.Should().Be(WriteRule.FailClosed, "the group stays closed on the conflict");
        stall.SetResult(FormatMoveCheck.Unfinished);
        await step.WaitAsync(TimeSpan.FromSeconds(10), ct);
        var after = monitor.WithoutPendingConflict(Group, wait);

        during.Should().ContainSingle().Which.Code.Should().Be("flag_below_closed");
        after.Should().HaveCount(2, "once the key move was read the plain conflict stands");
        monitor.WithoutPendingConflict("unknown group", wait).Should().HaveCount(2);
    }
    [Theory]
    [InlineData("replacement")]
    [InlineData("outage")]
    public async Task A_conflict_that_comes_back_waits_for_a_diagnosis_of_its_own_before_it_is_told(string comesBackAfter)
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.StoredState = InitialOff(5);
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        _reader.FormatResult = FormatMoveCheck.Unfinished;
        await monitor.StepAsync(Group, ct);
        _plain.Should().ContainSingle().Which.Code.Should().Be("identity_conflict");

        // The conflict goes away, with no enrollment to conflict or with a source that cannot be read, and then comes back.
        _reader.StoredState = comesBackAfter == "replacement" ? null : _reader.StoredState;
        _reader.SrcDown = comesBackAfter == "outage";
        await monitor.StepAsync(Group, ct);
        _reader.SrcDown = false;
        var returned = comesBackAfter == "replacement" ? InitialOff(6, "replacement") : InitialOff(5);
        _reader.StoredState = returned;
        _reader.FormatResult = FormatMoveCheck.Finished;
        await monitor.CatchUpAsync(Group, TimeSpan.Zero, ct);

        _plain.Count(alert => alert.Code == "identity_conflict").Should().Be(1, "the returning conflict has not been diagnosed yet, so it is not told");
        await monitor.StepAsync(Group, ct);

        _plain.Count(alert => alert.Code == "identity_conflict").Should().Be(1);
        _detailed.Should().ContainSingle().Which.Detail.Should().Contain($"id {returned.Id}");
    }
    [Fact]
    public async Task The_leaders_alerts_hold_back_a_plain_conflict_that_is_pending_or_was_upgraded_since_the_step_was_planned()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        var told = new List<KeyMoveAlert>();
        var driver = new StageDriver(new StageDriverServices(null!, null!, null!, null!, null!, null!, null!, null!, null!, null!, null!, _ => true, monitor, Alert: told.Add), new StageDriverOptions(), new KeyMoveStateOptions(), null!, new ViewStability(_time), _time);
        IReadOnlyList<StageAlert> planned = [new StageAlert("identity_conflict", Group)];
        _reader.StoredState = InitialOff(5);
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        var stall = new TaskCompletionSource<FormatMoveCheck>(TaskCreationOptions.RunContinuationsAsynchronously);
        _reader.FormatHang = stall;
        var step = monitor.StepAsync(Group, ct);
        await _reader.FormatCheckStarted.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);

        driver.RaiseStepAlerts(Group, planned);
        stall.SetResult(FormatMoveCheck.Finished);
        await step.WaitAsync(TimeSpan.FromSeconds(10), ct);
        driver.RaiseStepAlerts(Group, planned);

        told.Should().BeEmpty("the plain conflict was pending while the key move was read, and is the specific one since");
        monitor.WithoutPendingConflict(Group, planned).Should().BeEmpty();
    }

    [Fact]
    public async Task The_leaders_plain_conflict_is_told_once_the_key_move_was_read_and_is_not_finished()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        var told = new List<KeyMoveAlert>();
        var driver = new StageDriver(new StageDriverServices(null!, null!, null!, null!, null!, null!, null!, null!, null!, null!, null!, _ => true, monitor, Alert: told.Add), new StageDriverOptions(), new KeyMoveStateOptions(), null!, new ViewStability(_time), _time);
        _reader.StoredState = InitialOff(5);
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        _reader.FormatResult = FormatMoveCheck.Unfinished;

        await monitor.StepAsync(Group, ct);
        driver.RaiseStepAlerts(Group, [new StageAlert("identity_conflict", Group)]);

        told.Should().ContainSingle().Which.Code.Should().Be("identity_conflict");
    }
    [Fact]
    public async Task An_answer_for_a_conflict_that_cleared_and_came_back_during_the_read_is_thrown_away()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.StoredState = InitialOff(5);
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        var stall = new TaskCompletionSource<FormatMoveCheck>(TaskCreationOptions.RunContinuationsAsynchronously);
        _reader.FormatHang = stall;
        var step = monitor.StepAsync(Group, ct);
        await _reader.FormatCheckStarted.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);

        _reader.SrcDown = true;
        await monitor.CatchUpAsync(Group, TimeSpan.Zero, ct);
        _reader.SrcDown = false;
        await monitor.CatchUpAsync(Group, TimeSpan.Zero, ct);
        stall.SetResult(FormatMoveCheck.Finished);
        await step.WaitAsync(TimeSpan.FromSeconds(10), ct);

        monitor.RulesFor(Group).Alerts.Should().Contain("identity_conflict").And.NotContain("instance_state_before_key_move", "the answer was read for the conflict that cleared");
        _detailed.Should().BeEmpty();

        await monitor.StepAsync(Group, ct);

        monitor.RulesFor(Group).Alerts.Should().Contain("instance_state_before_key_move");
    }

    [Fact]
    public async Task An_answer_for_an_identity_that_changed_and_came_back_during_the_read_is_thrown_away()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.StoredState = InitialOff(5);
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        var stall = new TaskCompletionSource<FormatMoveCheck>(TaskCreationOptions.RunContinuationsAsynchronously);
        _reader.FormatHang = stall;
        var step = monitor.StepAsync(Group, ct);
        await _reader.FormatCheckStarted.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);

        _reader.SampledRecord = Sample(9, "km2", KeyMoveStates.Done, durable: true, np: 0);
        await monitor.CatchUpAsync(Group, TimeSpan.Zero, ct);
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        await monitor.CatchUpAsync(Group, TimeSpan.Zero, ct);
        stall.SetResult(FormatMoveCheck.Other);
        await step.WaitAsync(TimeSpan.FromSeconds(10), ct);

        _reader.FormatHang = null;
        _reader.FormatResult = FormatMoveCheck.Finished;
        await monitor.StepAsync(Group, ct);

        monitor.RulesFor(Group).Alerts.Should().Contain("instance_state_before_key_move", "the answer was read while another identity was visible, so the identity is read again");
    }

    [Fact]
    public async Task The_leader_filter_reads_the_pending_diagnosis_and_the_view_together()
    {
        var ct = TestContext.Current.CancellationToken;
        var time = new HookedTime();
        var monitor = new GroupStateMonitor(_reader, _options, time);
        var tracker = monitor.Register([new GroupRegistration(Group, false, true, InstanceMove: true)]).Single();
        _reader.StoredState = InitialOff(5);
        _reader.SampledRecord = Sample(5, "id", KeyMoveStates.Off, durable: true, np: 0);
        await monitor.StepAsync(Group, ct);

        // The conflict arrives while the filter is looking at the group.
        time.Once = () => tracker.Probed(Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0));
        var told = monitor.WithoutPendingConflict(Group, [new StageAlert("identity_conflict", Group)]);

        told.Should().BeEmpty("the conflict the filter sees has not been diagnosed yet");
    }

    [Theory]
    [InlineData("conflicting sample")]
    [InlineData("regressed state")]
    public async Task The_leaders_alerts_keep_a_conflict_that_the_outage_rules_report(string conflict)
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        if (conflict == "regressed state")
        {
            _reader.StoredState = State("S0", 7, nPop: 0, direction: "none");
            await monitor.StepAsync(Group, ct);
            _reader.StoredState = InitialOff(5);
            _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
            _reader.FormatResult = FormatMoveCheck.Unfinished;
        }
        else
        {
            _reader.SampledRecord = Sample(5, "id", KeyMoveStates.Off, durable: true, np: 0) with { Conflicting = true };
        }

        await monitor.StepAsync(Group, ct);
        _reader.DstDown = true;
        await monitor.StepAsync(Group, ct);

        monitor.RulesFor(Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.FailClosed && r.Alerts.Contains("identity_conflict"));
        monitor.WithoutPendingConflict(Group, [new StageAlert("identity_conflict", Group)]).Should().ContainSingle();
    }

    [Fact]
    public async Task A_destination_that_holds_the_same_done_identity_leaves_the_plain_conflict()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.StoredState = InitialOff(5);
        _reader.DestinationRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        _reader.FormatResult = FormatMoveCheck.Finished;

        await monitor.StepAsync(Group, ct);

        monitor.RulesFor(Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.FailClosed && r.Alerts.Contains("identity_conflict") && !r.Alerts.Contains("instance_state_before_key_move"));
        _reader.FormatChecks.Should().Be(0);
    }

    [Fact]
    public async Task The_specialized_alert_replaces_the_plain_one_instead_of_following_it()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.StoredState = InitialOff(5);
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        _reader.FormatResult = FormatMoveCheck.Finished;

        await monitor.StepAsync(Group, ct);
        await monitor.StepAsync(Group, ct);

        _plain.Should().NotContain(a => a.Code == "identity_conflict");
        _detailed.Should().ContainSingle().Which.Code.Should().Be("instance_state_before_key_move");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_key_move_that_is_not_finished_gives_the_plain_alert_once(bool unfinished)
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.StoredState = InitialOff(5);
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        _reader.FormatResult = unfinished ? FormatMoveCheck.Unfinished : FormatMoveCheck.Other;

        await monitor.StepAsync(Group, ct);
        await monitor.StepAsync(Group, ct);

        _plain.Should().ContainSingle().Which.Code.Should().Be("identity_conflict");
        _detailed.Should().BeEmpty();
    }

    [Fact]
    public async Task The_plain_alert_waits_for_a_key_move_read_that_stalls_and_is_raised_when_it_is_given_up()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.StoredState = InitialOff(5);
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        _reader.FormatHang = new TaskCompletionSource<FormatMoveCheck>(TaskCreationOptions.RunContinuationsAsynchronously);
        var step = monitor.StepAsync(Group, ct);
        await _reader.FormatCheckStarted.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);

        monitor.RulesFor(Group).Writes.Should().Be(WriteRule.FailClosed, "the snapshot is available while the key move is read");
        _plain.Should().BeEmpty("the alert is raised once, after the read, with the reason it ends with");
        _time.Advance(_options.RetryInterval + TimeSpan.FromMilliseconds(1));
        await step.WaitAsync(TimeSpan.FromSeconds(10), ct);

        _plain.Should().ContainSingle().Which.Code.Should().Be("identity_conflict");
    }

    [Theory]
    [InlineData(KeyMoveStates.Copying, 1)]
    [InlineData(KeyMoveStates.Copied, 1)]
    [InlineData(KeyMoveStates.Preparing, 0)]
    [InlineData(KeyMoveStates.Done, 1)]
    public async Task A_state_that_is_past_its_initial_enrollment_stays_identity_conflict_whatever_the_key_move_says(string state, int nPop)
    {
        var monitor = Monitor(instance: true);
        _reader.StoredState = State(state, 5, nPop: nPop);
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        _reader.FormatResult = FormatMoveCheck.Finished;

        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);

        monitor.RulesFor(Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.FailClosed && r.Alerts.Contains("identity_conflict") && !r.Alerts.Contains("instance_state_before_key_move"));
        monitor.ConflictDetail(Group).Should().BeNull();
        _reader.FormatChecks.Should().Be(0, "no key move is read for a state the delete advice would harm");
    }

    [Fact]
    public async Task An_off_state_that_is_not_the_initial_enrollment_stays_identity_conflict()
    {
        var monitor = Monitor(instance: true);
        _reader.StoredState = InitialOff(5) with { Values = new Dictionary<string, string>() };
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        _reader.FormatResult = FormatMoveCheck.Finished;

        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);

        monitor.RulesFor(Group).Alerts.Should().Contain("identity_conflict").And.NotContain("instance_state_before_key_move");
        _reader.FormatChecks.Should().Be(0);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_initial_enrollment_older_than_a_record_that_is_no_finished_key_move_stays_identity_conflict(bool unfinished)
    {
        var monitor = Monitor(instance: true);
        _reader.StoredState = InitialOff(5);
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        _reader.FormatResult = unfinished ? FormatMoveCheck.Unfinished : FormatMoveCheck.Other;

        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);

        monitor.RulesFor(Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.FailClosed && r.Alerts.Contains("identity_conflict") && !r.Alerts.Contains("instance_state_before_key_move"));
        monitor.ConflictDetail(Group).Should().BeNull();
    }

    [Fact]
    public async Task A_failed_key_move_read_leaves_the_plain_conflict_and_is_read_again_at_the_next_poll()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.StoredState = InitialOff(5);
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        _reader.FormatResult = FormatMoveCheck.Finished;
        _reader.FormatCheckFails = true;

        await monitor.StepAsync(Group, ct);

        monitor.RulesFor(Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.FailClosed && r.Alerts.Contains("identity_conflict"));

        _reader.FormatCheckFails = false;
        await monitor.StepAsync(Group, ct);

        monitor.RulesFor(Group).Alerts.Should().Contain("instance_state_before_key_move");
    }

    [Fact]
    public async Task A_diagnosis_of_a_conflict_is_no_evidence_for_a_state_that_later_disappears()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.StoredState = InitialOff(5);
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        _reader.FormatResult = FormatMoveCheck.Finished;
        await monitor.StepAsync(Group, ct);
        monitor.RulesFor(Group).Alerts.Should().Contain("instance_state_before_key_move");

        // The source claim has since reopened: the normal check of the absent state is what decides, and it is made at the first absent snapshot.
        _reader.StoredState = null;
        _reader.FormatResult = FormatMoveCheck.Unfinished;
        await monitor.StepAsync(Group, ct);

        _reader.FormatChecks.Should().Be(2);
        monitor.RulesFor(Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.FailClosed && r.Alerts.Contains("state_missing"));
    }

    [Fact]
    public async Task A_refused_write_is_answered_while_the_diagnosis_of_the_conflict_is_still_reading()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.StoredState = InitialOff(5);
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        _reader.FormatHang = new TaskCompletionSource<FormatMoveCheck>(TaskCreationOptions.RunContinuationsAsynchronously);
        var poll = monitor.StepAsync(Group, ct);
        await _reader.FormatCheckStarted.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);

        await monitor.CatchUpAsync(Group, TimeSpan.Zero, ct).WaitAsync(TimeSpan.FromSeconds(10), ct);

        poll.IsCompleted.Should().BeFalse("only the poll waits for the diagnosis");
        monitor.RulesFor(Group).Writes.Should().Be(WriteRule.FailClosed);
        _reader.FormatChecks.Should().Be(1, "a catch-up makes no diagnosis of its own");
    }

#pragma warning disable xUnit1031 // The handler is a synchronous event and has to run the nested poll to completion.
    [Fact]
    public async Task An_alert_carries_the_text_of_the_snapshot_that_raised_it_whatever_the_view_becomes_before_it_is_sent()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.StoredState = InitialOff(5);
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        _reader.FormatResult = FormatMoveCheck.Finished;
        var changes = 0;
        monitor.ViewChanged += _ =>
        {
            // The second change is the one that upgrades the reason; a later read moves the state on before that alert is sent.
            if (++changes == 2)
            {
                _reader.StoredState = State("S1", 6, 1);
                monitor.StepAsync(Group, ct).GetAwaiter().GetResult();
            }
        };

        await monitor.StepAsync(Group, ct);

        _detailed.Should().ContainSingle().Which.Should().Match<(string Group, string Code, string Detail)>(a => a.Code == "instance_state_before_key_move" && a.Detail.Contains("ep 9, id km"));
        _plain.Should().NotContain(a => a.Code == "instance_state_before_key_move");
    }
#pragma warning restore xUnit1031

    [Fact]
    public async Task A_key_move_read_that_stalls_never_holds_back_the_closed_writes_and_only_upgrades_the_reason()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.StoredState = InitialOff(5);
        await monitor.StepAsync(Group, ct);
        monitor.RulesFor(Group).Writes.Should().Be(WriteRule.Follow, "the node last saw Off with no source record");

        var stall = new TaskCompletionSource<FormatMoveCheck>(TaskCreationOptions.RunContinuationsAsynchronously);
        _reader.FormatHang = stall;
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        var step = monitor.StepAsync(Group, ct);
        await _reader.FormatCheckStarted.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);

        step.IsCompleted.Should().BeFalse("the diagnostic read has not answered");
        monitor.RulesFor(Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.FailClosed && r.Alerts.Contains("identity_conflict"));

        stall.SetResult(FormatMoveCheck.Finished);
        await step;

        monitor.RulesFor(Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.FailClosed && r.Alerts.Contains("instance_state_before_key_move") && !r.Alerts.Contains("identity_conflict"));
    }

    [Fact]
    public async Task A_key_move_read_that_never_answers_is_given_up_after_the_retry_interval_and_leaves_the_plain_conflict()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.StoredState = InitialOff(5);
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        _reader.FormatHang = new TaskCompletionSource<FormatMoveCheck>(TaskCreationOptions.RunContinuationsAsynchronously);
        var step = monitor.StepAsync(Group, ct);
        await _reader.FormatCheckStarted.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);

        _time.Advance(_options.RetryInterval + TimeSpan.FromMilliseconds(1));
        await step.WaitAsync(TimeSpan.FromSeconds(10), ct);

        monitor.RulesFor(Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.FailClosed && r.Alerts.Contains("identity_conflict") && !r.Alerts.Contains("instance_state_before_key_move"));
    }

    [Fact]
    public async Task A_slow_source_read_for_an_absent_state_keeps_its_evidence_however_long_it_takes()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.SampledRecord = Sample(3, "fmt", KeyMoveStates.Done, durable: true, np: 0);
        var slow = new TaskCompletionSource<FormatMoveCheck>(TaskCreationOptions.RunContinuationsAsynchronously);
        _reader.FormatHang = slow;
        var step = monitor.StepAsync(Group, ct);
        await _reader.FormatCheckStarted.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);

        _time.Advance(_options.RetryInterval * 3);
        step.IsCompleted.Should().BeFalse("only the diagnostic read of an existing state is given up");
        slow.SetResult(FormatMoveCheck.Finished);
        await step.WaitAsync(TimeSpan.FromSeconds(10), ct);

        monitor.RulesFor(Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.Follow && r.Alerts.Count == 0);
        monitor.FollowedState(Group).Should().Match<StateRecord>(s => s.State == KeyMoveStates.Off);
    }

    [Fact]
    public async Task A_state_that_is_not_older_than_a_finished_key_move_is_no_conflict_and_reads_no_key_move()
    {
        var monitor = Monitor(instance: true);
        _reader.StoredState = InitialOff(9, "km");
        _reader.SampledRecord = Sample(9, "km", KeyMoveStates.Done, durable: true, np: 0);
        _reader.FormatResult = FormatMoveCheck.Finished;

        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);

        _reader.FormatChecks.Should().Be(0);
        monitor.RulesFor(Group).Alerts.Should().NotContain(["identity_conflict", "instance_state_before_key_move"]);
    }
    [Fact]
    public async Task The_dst_coming_back_replaces_the_adopted_identity_with_its_own_state()
    {
        var monitor = await MonitorAtAsync(State("S0", 5, nPop: 0, direction: "none"));
        _reader.DstDown = true;
        _reader.SampledRecord = Sample(6, "n", "S1", durable: true, np: 0);
        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);

        _reader.DstDown = false;
        _reader.StoredState = State("S1", 6, nPop: 0, id: "n");
        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);

        monitor.RulesFor(Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.Follow && r.Alerts.Count == 0 && r.Acting!.Ep == 6);
    }

    [Fact]
    public async Task A_dst_that_answers_but_cannot_be_sampled_keeps_the_npop_zero_rules_and_probes_the_src()
    {
        var monitor = await MonitorAtAsync(State("S1", 5, nPop: 0));
        await FailDstSampleAfterOutageAsync(monitor);

        var rules = monitor.RulesFor(Group);
        rules.Should().Match<GroupRules>(r => r.Reads == ReadRule.Follow && r.Writes == WriteRule.Follow && r.Ready && !r.WithdrawAcks);
        rules.Alerts.Should().Equal("dst_unreachable");
        _reader.SrcProbes.Should().Be(2, "the failed Dst read and the failed Dst sample each probe the Src");
    }

    [Fact]
    public async Task A_dst_that_answers_but_cannot_be_sampled_still_fails_closed_once_it_holds_data()
    {
        var monitor = await MonitorAtAsync(State("S3", 5, nPop: 1));
        await FailDstSampleAfterOutageAsync(monitor);

        monitor.RulesFor(Group).Should().Match<GroupRules>(r => r.Reads == ReadRule.UnionStandardFirst && r.Writes == WriteRule.FailClosed && r.WithdrawAcks);
    }

    [Fact]
    public async Task Startup_with_a_dst_that_cannot_be_sampled_adopts_a_durable_src_record_like_a_dst_outage()
    {
        var monitor = Monitor(instance: true);
        _reader.StoredState = State("S1", 6, nPop: 0, id: "n");
        _reader.DstSampleDown = true;
        _reader.SampledRecord = Sample(6, "n", "S1", durable: true, np: 0);

        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);

        monitor.RulesFor(Group).Should().Match<GroupRules>(r => r.Writes == WriteRule.Follow && r.Acting!.Ep == 6 && r.Alerts.Contains("dst_unreachable"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_src_sample_failure_keeps_the_dst_state_fresh_and_retries_the_src(bool startup)
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = Monitor(instance: true);
        _reader.StoredState = State("S1", 5, nPop: 0);
        if (!startup)
        {
            await monitor.StepAsync(Group, ct);
            _reader.StoredState = null;
            await monitor.StepAsync(Group, ct);
        }

        _reader.SrcDown = true;
        _reader.StoredState = State("S3", 6, nPop: 1, id: "new");
        _time.Advance(TimeSpan.FromMinutes(10));
        (await monitor.StepAsync(Group, ct)).Should().Be(_options.RetryInterval);

        var rules = monitor.RulesFor(Group);
        rules.Acting!.Ep.Should().Be(6, "the Dst state was read, so it is fresh");
        rules.Alerts.Should().Contain("src_unreachable").And.NotContain("dst_unreachable");

        _reader.SrcDown = false;
        await monitor.StepAsync(Group, ct);
        monitor.RulesFor(Group).Alerts.Should().NotContain("src_unreachable");
    }

    [Fact]
    public async Task An_unsupported_src_probe_is_reported_once_as_unsupported()
    {
        var ct = TestContext.Current.CancellationToken;
        var alerts = new List<string>();
        var monitor = new GroupStateMonitor(_reader, _options, _time, (_, code) => alerts.Add(code));
        monitor.Register([new GroupRegistration(Group, false, true, InstanceMove: true)]);
        _reader.DstDown = true;
        _reader.SrcProbeUnsupported = true;

        await monitor.StepAsync(Group, ct);
        await monitor.StepAsync(Group, ct);

        alerts.Count(code => code == "src_probe_unsupported").Should().Be(1);
        monitor.RulesFor(Group).Writes.Should().Be(WriteRule.FailClosed);
    }

    [Fact]
    public async Task A_retired_group_keeps_s5_reads_on_the_dst_and_stops_probing_the_src()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = await MonitorAtAsync(FakeStateReader.Record("S5", 5, nPop: 1, swept: "id") with { Release = "released" });
        var srcCalls = _reader.SrcCalls;

        _reader.DstDown = true;
        await monitor.StepAsync(Group, ct);
        _reader.DstDown = false;
        await monitor.StepAsync(Group, ct);

        _reader.SrcCalls.Should().Be(srcCalls, "a group that finished its sweep and release no longer reads the Src");
        monitor.RulesFor(Group).Reads.Should().Be(ReadRule.Follow);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_src_that_refuses_the_probe_is_reported_as_unsupported_not_unreachable(bool dstDown)
    {
        var monitor = Monitor(instance: true);
        _reader.StoredState = State("S1", 5, nPop: 0);
        _reader.DstDown = dstDown;
        _reader.SrcRefuses = true;

        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);

        monitor.RulesFor(Group).Alerts.Should().Contain("src_probe_unsupported").And.NotContain("src_unreachable");
    }

    [Fact]
    public async Task A_retired_group_whose_reader_has_no_instance_sides_reports_it_as_unsupported()
    {
        var ct = TestContext.Current.CancellationToken;
        var monitor = await MonitorAtAsync(FakeStateReader.Record("S5", 5, nPop: 1, swept: "id") with { Release = "released" });
        _reader.DstDown = true;
        await monitor.StepAsync(Group, ct);
        _reader.DstDown = false;
        _reader.NoInstanceSides = true;

        await monitor.StepAsync(Group, ct);

        monitor.RulesFor(Group).Alerts.Should().Contain("src_probe_unsupported");
    }

    private static StateRecord State(string state, long ep, int nPop, string id = "id", string direction = "fwd") =>
        FakeStateReader.Record(state, ep, id, direction: direction, nPop: nPop);

    // The durable Off an enrollment starts in, as the bootstrap wrote it.
    private static StateRecord InitialOff(long ep, string id = "id") =>
        FakeStateReader.Record(KeyMoveStates.Off, ep, id, direction: "none", nPop: 0) with
        {
            Prev = StateRecord.FormatPrev(KeyMoveStates.Off, "none", 0, ep, id),
            Values = new Dictionary<string, string> { [StateFields.FreshInstance] = id },
        };

    private static ControlSample Sample(long ep, string id, string state, bool durable, int np) =>
        new(ep, id, state, "fwd", durable, NPop: np, SrcHome: true, SrcDurable: durable);

    private async Task<GroupStateMonitor> MonitorAtAsync(StateRecord state)
    {
        var monitor = Monitor(instance: true);
        _reader.StoredState = state;
        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);
        return monitor;
    }

    // A full Dst outage, then a Dst that answers its state read but fails the control sample.
    private async Task FailDstSampleAfterOutageAsync(GroupStateMonitor monitor)
    {
        _reader.DstDown = true;
        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);
        _reader.DstDown = false;
        _reader.DstSampleDown = true;
        await monitor.StepAsync(Group, TestContext.Current.CancellationToken);
    }

    private GroupStateMonitor Monitor(bool instance)
    {
        var monitor = new GroupStateMonitor(_reader, _options, _time, (group, code) => _plain.Add((group, code))) { DetailedAlert = (group, code, detail) => _detailed.Add((group, code, detail)) };
        monitor.Register([new GroupRegistration(Group, false, true, InstanceMove: instance)]);
        return monitor;
    }

    private sealed class HookedTime : TimeProvider
    {
        public Action? Once { get; set; }

        public override long GetTimestamp()
        {
            var once = Once;
            Once = null;
            once?.Invoke();
            return base.GetTimestamp();
        }
    }

    // The Dst state and the Src sample as two servers that fail separately, with the exceptions of TwoServerStateReader.
    private sealed class InstanceReader : IInstanceStateReader
    {
        public StateRecord? StoredState { get; set; }

        public ControlSample? SampledRecord { get; set; }

        public ControlSample? DestinationRecord { get; set; }

        public bool DstDown { get; set; }

        public bool SrcDown { get; set; }

        public bool DstSampleDown { get; set; }

        public bool SrcProbeUnsupported { get; set; }

        public bool SrcRefuses { get; set; }

        public bool NoInstanceSides { get; set; }

        public int SrcProbes { get; private set; }

        public int SrcCalls { get; private set; }

        public FormatMoveCheck FormatResult { get; set; }

        public bool FormatCheckFails { get; set; }

        public int FormatChecks { get; private set; }

        public TaskCompletionSource<FormatMoveCheck>? FormatHang { get; set; }


        public TaskCompletionSource FormatCheckStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task<StateRecord?> ReadAsync(string group, CancellationToken cancellationToken) =>
            DstDown ? Task.FromException<StateRecord?>(new TimeoutException("the Dst is down")) : Task.FromResult(StoredState);

        public Task<ControlSample?> ProbeAsync(string group, CancellationToken cancellationToken) => Merged();

        public Task<ControlSample?> SampleAsync(string group, CancellationToken cancellationToken) => Merged();

        public Task<ControlSample?> ProbeSourceAsync(string group, CancellationToken cancellationToken)
        {
            SrcProbes++;
            SrcCalls++;
            if (SrcProbeUnsupported)
            {
                return Task.FromException<ControlSample?>(new NotSupportedException("the Src side is not wired"));
            }

            if (SrcRefuses)
            {
                return Task.FromException<ControlSample?>(Refusal());
            }

            return SrcDown ? Task.FromException<ControlSample?>(new TimeoutException("the Src is down")) : Task.FromResult(SampledRecord);
        }

        public Task<ControlSample?> SampleDestinationAsync(string group, CancellationToken cancellationToken)
        {
            if (NoInstanceSides)
            {
                return Task.FromException<ControlSample?>(new NotSupportedException("The state reader has no source instance."));
            }

            return DstSampleDown ? Task.FromException<ControlSample?>(new TimeoutException("the Dst control records cannot be sampled")) : Task.FromResult(SampledRecord);
        }

        public Task<FormatMoveCheck> CheckFormatMoveAsync(string group, string id, CancellationToken cancellationToken)
        {
            FormatChecks++;
            FormatCheckStarted.TrySetResult();
            if (FormatHang is { } hang)
            {
                return hang.Task.WaitAsync(cancellationToken);
            }

            return FormatCheckFails ? Task.FromException<FormatMoveCheck>(new TimeoutException("the Src is down")) : Task.FromResult(FormatResult);
        }

        private static RedisServerException Refusal() => new(RedisErrorKind.None, CommandFlags.None, "NOPERM this user has no permissions to run the 'hgetall' command");

        // The Dst records first, then the Src record. A Src failure keeps the Dst part, as the real reader does.
        private Task<ControlSample?> Merged()
        {
            if (DstSampleDown)
            {
                return Task.FromException<ControlSample?>(new TimeoutException("the Dst control records cannot be sampled"));
            }

            SrcCalls++;
            if (SrcRefuses)
            {
                return Task.FromException<ControlSample?>(new TwoServerStateReader.SourceSampleUnavailableException(null, Refusal()));
            }

            return SrcDown
                ? Task.FromException<ControlSample?>(new TwoServerStateReader.SourceSampleUnavailableException(null, new TimeoutException("the Src is down")))
                : Task.FromResult(DestinationRecord is null ? SampledRecord : SampleMerge.Highest(SampledRecord, DestinationRecord));
        }
    }
}
