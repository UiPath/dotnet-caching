using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The leader's automatic hold: failure holds, the failure limit, durable-tier holds and the long-hold alert.
public sealed class InstanceMovePauseTests
{
    private static readonly TimeSpan Soak = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan Window = TimeSpan.FromMinutes(10);
    private static readonly TimeSpan AlertAfter = TimeSpan.FromMinutes(20);
    private static readonly ServerGeneration GenerationA = new("run-a", "repl-a");
    private static readonly ServerGeneration GenerationB = new("run-b", "repl-b");

    private readonly ManualTimeProvider _time = new(DateTimeOffset.UnixEpoch);
    private readonly InstanceMovePause _pause;
    private int _limit = 3;
    private string _hold = string.Empty;

    public InstanceMovePauseTests()
    {
        _pause = new InstanceMovePause(() => new InstanceMovePauseSettings(_limit, Window, Soak, AlertAfter), _time);
    }

    [Fact]
    public void A_source_generation_change_holds_and_the_first_reading_is_only_a_baseline()
    {
        Pass(srcGeneration: GenerationA).Set.Should().BeNull();

        Pass(srcGeneration: GenerationB).Set.Should().Be("failure:src:generation");
    }

    [Fact]
    public void A_destination_generation_change_holds_on_the_destination_side()
    {
        Pass(dstGeneration: GenerationA).Set.Should().BeNull();

        Pass(dstGeneration: GenerationB).Set.Should().Be("failure:dst:generation");
    }

    [Fact]
    public void A_rolled_side_holds_on_that_side() => Pass(rolled: [RecordSide.Dst]).Set.Should().Be("failure:dst:rolled");

    [Fact]
    public void A_failure_hold_stays_while_a_repair_is_pending_and_through_the_soak_then_clears()
    {
        Pass(rolled: [RecordSide.Src]);

        _time.Advance(Soak * 2);
        var pending = Pass(repairPending: true);
        pending.Set.Should().BeNull();
        pending.Clear.Should().BeFalse();

        _time.Advance(Soak - TimeSpan.FromSeconds(1));
        Pass().Clear.Should().BeFalse();

        _time.Advance(TimeSpan.FromSeconds(1));
        var settled = Pass();
        settled.Clear.Should().BeTrue();
        settled.Set.Should().BeNull();
    }

    [Fact]
    public void The_failure_limit_holds_after_the_soak_and_an_operator_resume_forgives_the_count()
    {
        _limit = 2;
        Pass(rolled: [RecordSide.Src]);
        Pass(rolled: [RecordSide.Dst]);

        Pass().Set.Should().Be("failure_limit:2");

        _time.Advance(Soak * 2);
        var held = Pass();
        held.Set.Should().BeNull();
        held.Clear.Should().BeFalse();

        _hold = string.Empty;
        var resumed = Pass();
        resumed.Set.Should().BeNull();
        resumed.Clear.Should().BeFalse();
        Pass().Set.Should().BeNull();
    }

    [Fact]
    public void After_an_operator_resume_the_failures_count_again_from_zero()
    {
        _limit = 2;
        Pass(rolled: [RecordSide.Src]);
        Pass(rolled: [RecordSide.Dst]);
        Pass();
        _hold = string.Empty;
        Pass();

        Pass(rolled: [RecordSide.Src]).Set.Should().Be("failure:src:rolled");

        Pass().Set.Should().BeNull();
    }

    [Fact]
    public void Failures_older_than_the_window_stop_counting()
    {
        _limit = 2;
        Pass(rolled: [RecordSide.Src]);
        _time.Advance(Window + TimeSpan.FromSeconds(1));

        Pass(rolled: [RecordSide.Dst]).Set.Should().Be("failure:dst:rolled");

        var next = Pass();
        next.Set.Should().BeNull();
        next.Clear.Should().BeFalse();
    }

    [Fact]
    public void Lowering_the_limit_below_the_counted_failures_holds_at_the_next_pass()
    {
        Pass(rolled: [RecordSide.Src]);
        Pass(rolled: [RecordSide.Dst]);
        _limit = 2;

        Pass().Set.Should().Be("failure_limit:2");
    }

    [Fact]
    public void A_limit_hold_stays_when_its_failures_leave_the_window_or_the_limit_is_raised()
    {
        _limit = 2;
        Pass(rolled: [RecordSide.Src]);
        Pass(rolled: [RecordSide.Dst]);
        Pass().Set.Should().Be("failure_limit:2");

        _time.Advance(Window + Soak);
        Pass().Clear.Should().BeFalse("the window slid, but only an operator lifts a limit hold");
        _limit = 3;
        Pass().Clear.Should().BeFalse();
        Pass(dstGeneration: GenerationB).Set.Should().BeNull("a new failure does not replace the limit hold");

        _hold = string.Empty;
        Pass(dstGeneration: GenerationB).Set.Should().BeNull();
    }

    [Fact]
    public void A_replica_that_stopped_confirming_holds_on_that_side() => Pass(src: Reading(RecordSide.Src, waitConfirmed: false)).Set.Should().Be("durable:src:wait");

    [Fact]
    public void An_append_only_file_that_stopped_confirming_holds_on_that_side() => Pass(dst: Reading(RecordSide.Dst, appendOnly: false)).Set.Should().Be("durable:dst:aof");

    [Fact]
    public void A_durable_hold_never_clears_while_the_reading_still_fails()
    {
        var failing = Reading(RecordSide.Src, waitConfirmed: false);
        Pass(src: failing);

        _time.Advance(Soak * 5);
        var again = Pass(src: failing);

        again.Set.Should().BeNull();
        again.Clear.Should().BeFalse();
    }

    [Fact]
    public void A_durable_hold_clears_once_both_readings_held_for_the_quiet_time()
    {
        Pass(src: Reading(RecordSide.Src, waitConfirmed: false));

        Pass(src: Reading(RecordSide.Src), dst: Reading(RecordSide.Dst)).Clear.Should().BeFalse("one good reading is not stable yet");
        _time.Advance(Soak);
        var healthy = Pass(src: Reading(RecordSide.Src), dst: Reading(RecordSide.Dst));

        healthy.Clear.Should().BeTrue();
        healthy.Set.Should().BeNull();
    }

    [Fact]
    public void A_durable_hold_that_flaps_stays_and_raises_the_long_hold_alert()
    {
        var failing = Reading(RecordSide.Src, waitConfirmed: false);
        Pass(src: failing);
        for (var pass = 0; pass < 4; pass++)
        {
            _time.Advance(Soak / 2);
            Pass(src: Reading(RecordSide.Src)).Clear.Should().BeFalse();
            _time.Advance(AlertAfter / 8);
            Pass(src: failing).Clear.Should().BeFalse();
        }

        _time.Advance(AlertAfter);
        Pass(src: failing).Alerts.Should().ContainSingle().Which.Detail.Should().Be("durable:src:wait");
    }

    [Fact]
    public void A_reading_that_learned_nothing_about_the_wait_neither_sets_nor_lifts_a_durable_hold()
    {
        Pass(src: Inconclusive(RecordSide.Src)).Set.Should().BeNull();

        Pass(src: Reading(RecordSide.Src, waitConfirmed: false));
        _time.Advance(Soak * 3);
        var unknown = Pass(src: Inconclusive(RecordSide.Src));

        unknown.Clear.Should().BeFalse();
        unknown.Set.Should().BeNull();
        _hold.Should().Be("durable:src:wait");
    }

    [Fact]
    public void A_side_rolled_over_several_passes_counts_once_and_a_new_episode_counts_again()
    {
        _limit = 2;
        Pass(rolled: [RecordSide.Src]);
        Pass(rolled: [RecordSide.Src], repairPending: true);
        Pass(rolled: [RecordSide.Src], repairPending: true).Set.Should().BeNull("one episode of one side is one failure");
        _hold.Should().Be("failure:src:rolled");

        Pass(repairPending: true);
        Pass(rolled: [RecordSide.Src]).Set.Should().BeNull("the episode lasts until its hold lifts");
        _time.Advance(Soak);
        Pass().Clear.Should().BeTrue();
        Pass(rolled: [RecordSide.Src]);
        Pass().Set.Should().Be("failure_limit:2", "a new episode of the side counts again");
    }

    [Fact]
    public void A_generation_change_and_its_late_rolled_report_count_as_one_failure()
    {
        _limit = 2;
        Pass(srcGeneration: GenerationA);
        Pass(srcGeneration: GenerationB).Set.Should().Be("failure:src:generation");
        Pass(srcGeneration: GenerationB);

        Pass(srcGeneration: GenerationB, rolled: [RecordSide.Src]).Set.Should().BeNull();
        Pass(srcGeneration: GenerationB).Set.Should().BeNull("the rolled report belongs to the same episode");
    }

    // The witness can see the older data a pass before the new generation is read.
    [Fact]
    public void A_rolled_report_and_its_late_generation_change_count_as_one_failure()
    {
        _limit = 2;
        Pass(dstGeneration: GenerationA);
        Pass(dstGeneration: GenerationA, rolled: [RecordSide.Dst]).Set.Should().Be("failure:dst:rolled");

        Pass(dstGeneration: GenerationB, rolled: [RecordSide.Dst]).Set.Should().BeNull();
        Pass(dstGeneration: GenerationB).Set.Should().BeNull("the change belongs to the same failover");

        Pass(dstGeneration: GenerationA).Set.Should().Be("failure:dst:generation", "a further change is another failover");
        Pass(dstGeneration: GenerationA).Set.Should().Be("failure_limit:2");
    }

    [Fact]
    public void A_generation_change_after_its_rolled_report_restarts_the_quiet_time()
    {
        Pass(rolled: [RecordSide.Dst]);
        _time.Advance(Soak - TimeSpan.FromSeconds(1));
        Pass(dstGeneration: GenerationB);

        _time.Advance(Soak - TimeSpan.FromSeconds(1));
        Pass(dstGeneration: GenerationB).Clear.Should().BeFalse();

        _time.Advance(TimeSpan.FromSeconds(1));
        Pass(dstGeneration: GenerationB).Clear.Should().BeTrue();
    }

    [Fact]
    public void A_pass_with_a_side_whose_generation_could_not_be_read_is_not_quiet()
    {
        Pass(rolled: [RecordSide.Src]);
        _time.Advance(Soak * 2);
        Pass(unreadable: RecordSide.Src).Clear.Should().BeFalse();
        _time.Advance(Soak * 2);
        Pass(unreadable: RecordSide.Dst).Clear.Should().BeFalse("an unreachable side restarts the quiet time");

        Pass().Clear.Should().BeFalse();
        _time.Advance(Soak);
        Pass().Clear.Should().BeTrue();
    }

    [Fact]
    public void A_reading_older_than_its_age_does_not_lift_a_durable_hold()
    {
        Pass(src: Reading(RecordSide.Src, waitConfirmed: false));
        var old = Reading(RecordSide.Src);
        _time.Advance(new InstanceMovePauseSettings().ReadingAge + TimeSpan.FromSeconds(1));
        Pass(src: old);
        _time.Advance(Soak * 2);

        Pass(src: old).Clear.Should().BeFalse("a stale reading proves nothing about the side now");
    }

    [Fact]
    public void A_reading_that_learned_nothing_restarts_the_quiet_time_of_a_durable_hold()
    {
        Pass(src: Reading(RecordSide.Src, waitConfirmed: false));
        Pass(src: Reading(RecordSide.Src));
        _time.Advance(Soak / 2);
        Pass(src: Inconclusive(RecordSide.Src));
        _time.Advance(Soak / 2);

        Pass(src: Reading(RecordSide.Src)).Clear.Should().BeFalse();
        _time.Advance(Soak);
        Pass(src: Reading(RecordSide.Src)).Clear.Should().BeTrue();
    }

    [Fact]
    public void An_operator_resume_is_kept_when_a_new_failure_comes_in_the_same_pass()
    {
        _limit = 2;
        Pass(rolled: [RecordSide.Src]);
        Pass(rolled: [RecordSide.Dst]);
        Pass().Set.Should().Be("failure_limit:2");

        _hold = string.Empty;
        Pass(dstGeneration: GenerationB).Set.Should().Be("failure:dst:generation", "the resume forgave the count, the new failure counts alone");
        Pass(dstGeneration: GenerationB).Set.Should().BeNull();
    }

    [Theory]
    [InlineData(0, 1, 1, 1, 1)]
    [InlineData(1, 0, 1, 1, 1)]
    [InlineData(1, 1, -1, 1, 1)]
    [InlineData(1, 1, 1, 0, 1)]
    [InlineData(1, 1, 1, 1, 0)]
    public void Settings_that_would_hold_for_ever_or_never_are_refused(int limit, int windowSeconds, int soakSeconds, int alertSeconds, int ageSeconds)
    {
        var create = () => new InstanceMovePauseSettings(
            limit, TimeSpan.FromSeconds(windowSeconds), TimeSpan.FromSeconds(soakSeconds), TimeSpan.FromSeconds(alertSeconds), TimeSpan.FromSeconds(ageSeconds));

        create.Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public void A_hold_write_that_did_not_land_is_not_read_as_an_operator_resume()
    {
        _limit = 2;
        Pass(rolled: [RecordSide.Src], applied: false).Set.Should().Be("failure:src:rolled");

        Pass().Set.Should().Be("failure:src:rolled", "the hold never reached the state, so nothing was resumed");
        Pass(rolled: [RecordSide.Dst]);
        Pass().Set.Should().Be("failure_limit:2", "the first failure still counts");
    }

    [Fact]
    public void A_new_leader_keeps_a_failure_hold_it_finds_while_the_repair_is_pending_and_through_the_soak()
    {
        _hold = "failure:dst:rolled";
        var leader = NewLeader();

        var pending = Pass(repairPending: true, leader: leader);
        pending.Clear.Should().BeFalse();
        _time.Advance(Soak * 2);
        Pass(repairPending: true, leader: leader).Clear.Should().BeFalse();
        Pass(leader: leader).Clear.Should().BeFalse("the quiet time starts after the repair");

        _time.Advance(Soak);
        Pass(leader: leader).Clear.Should().BeTrue();
    }

    [Fact]
    public void A_new_leader_keeps_a_limit_hold_it_finds_until_an_operator_resumes()
    {
        _hold = "failure_limit:3";
        var leader = NewLeader();

        _time.Advance(Soak * 3);
        Pass(leader: leader).Clear.Should().BeFalse();
        Pass(leader: leader).Clear.Should().BeFalse();

        _hold = string.Empty;
        Pass(leader: leader).Set.Should().BeNull();
    }

    [Fact]
    public void A_new_leader_keeps_a_durable_hold_it_finds_until_the_probe_confirmed_for_the_quiet_time()
    {
        _hold = "durable:src:wait";
        var leader = NewLeader();

        Pass(src: Reading(RecordSide.Src), leader: leader).Clear.Should().BeFalse();
        _time.Advance(Soak);

        Pass(src: Reading(RecordSide.Src), leader: leader).Clear.Should().BeTrue();
    }

    [Fact]
    public void An_own_hold_is_never_cleared_while_a_repair_is_pending()
    {
        Pass(src: Reading(RecordSide.Src, waitConfirmed: false));
        _time.Advance(Soak);
        Pass(src: Reading(RecordSide.Src));
        _time.Advance(Soak);

        Pass(src: Reading(RecordSide.Src), repairPending: true).Clear.Should().BeFalse();
    }

    [Theory]
    [InlineData("canary")]
    [InlineData("no_km:x")]
    public void A_hold_of_another_cause_is_never_set_over(string other)
    {
        _hold = other;

        var decision = Pass(rolled: [RecordSide.Src], src: Reading(RecordSide.Src, waitConfirmed: false));

        decision.Set.Should().BeNull();
        decision.Clear.Should().BeFalse();
    }

    [Theory]
    [InlineData("canary")]
    [InlineData("no_km:x")]
    public void A_hold_of_another_cause_is_never_cleared(string other)
    {
        _hold = other;

        _time.Advance(Soak * 5);
        var decision = Pass();

        decision.Set.Should().BeNull();
        decision.Clear.Should().BeFalse();
    }

    [Fact]
    public void A_group_that_is_not_moving_clears_its_own_hold_and_sets_nothing()
    {
        Pass(rolled: [RecordSide.Src]);

        var decision = Pass(State(KeyMoveStates.Off), rolled: [RecordSide.Dst], src: Reading(RecordSide.Src, waitConfirmed: false));

        decision.Clear.Should().BeTrue();
        decision.Set.Should().BeNull();
    }

    [Fact]
    public void A_group_that_is_not_moving_sets_nothing_without_a_hold()
    {
        var decision = Pass(State(KeyMoveStates.Off), rolled: [RecordSide.Dst], src: Reading(RecordSide.Src, waitConfirmed: false));

        decision.Set.Should().BeNull();
        decision.Clear.Should().BeFalse();
    }

    [Fact]
    public void The_long_hold_alert_fires_once_after_the_alert_time()
    {
        Pass(rolled: [RecordSide.Src]).Alerts.Should().BeEmpty();

        _time.Advance(AlertAfter - TimeSpan.FromSeconds(1));
        Pass(repairPending: true).Alerts.Should().BeEmpty();

        _time.Advance(TimeSpan.FromSeconds(1));
        Pass(repairPending: true).Alerts.Should().ContainSingle().Which.Should().Be(new StageAlert("instance_move_hold_long", "failure:src:rolled"));

        _time.Advance(AlertAfter);
        Pass(repairPending: true).Alerts.Should().BeEmpty();
    }

    [Fact]
    public void The_long_hold_alert_fires_again_only_after_the_hold_cleared_and_came_back()
    {
        Pass(rolled: [RecordSide.Src]);
        _time.Advance(AlertAfter);
        Pass(repairPending: true).Alerts.Should().HaveCount(1);

        _time.Advance(Soak);
        Pass().Clear.Should().BeTrue();

        Pass(rolled: [RecordSide.Dst]).Alerts.Should().BeEmpty();
        _time.Advance(AlertAfter);

        Pass(repairPending: true).Alerts.Should().ContainSingle().Which.Detail.Should().Be("failure:dst:rolled");
    }

    private static StateRecord State(string state) =>
        FakeStateReader.Record(state, 1);

    private static string? Reason(bool waitConfirmed, bool appendOnly) => (waitConfirmed, appendOnly) switch
    {
        (false, _) => InstanceDurabilityProbe.WaitUnconfirmed + ":h:1",
        (_, false) => InstanceDurabilityProbe.AppendOnlyOff + ":h:1",
        _ => null,
    };

    private InstanceDurabilityReading Reading(RecordSide side, bool waitConfirmed = true, bool appendOnly = true) =>
        new(side, _time.GetUtcNow(), waitConfirmed, appendOnly, Reason(waitConfirmed, appendOnly), null);

    private InstanceDurabilityReading Inconclusive(RecordSide side) =>
        new(side, _time.GetUtcNow(), false, false, InstanceDurabilityProbe.GenerationUnreadable, null);

    private InstanceMovePause NewLeader() => new(() => new InstanceMovePauseSettings(_limit, Window, Soak, AlertAfter), _time);

    private InstancePauseDecision Pass(
        StateRecord? state = null,
        ServerGeneration? srcGeneration = null,
        ServerGeneration? dstGeneration = null,
        RecordSide[]? rolled = null,
        bool repairPending = false,
        InstanceDurabilityReading? src = null,
        InstanceDurabilityReading? dst = null,
        InstanceMovePause? leader = null,
        bool applied = true,
        RecordSide? unreadable = null)
    {
        var moving = (state ?? State(KeyMoveStates.Copying)) with { HoldAuto = _hold };
        ServerGeneration? srcRead = unreadable == RecordSide.Src ? null : srcGeneration ?? GenerationA;
        ServerGeneration? dstRead = unreadable == RecordSide.Dst ? null : dstGeneration ?? GenerationA;
        var decision = (leader ?? _pause).Evaluate(new InstancePauseInput(moving, srcRead, dstRead, rolled ?? [], repairPending, src, dst));
        if (!applied)
        {
            return decision;
        }

        if (decision.Set is { } set)
        {
            _hold = set;
        }
        else if (decision.Clear)
        {
            _hold = string.Empty;
        }

        return decision;
    }
}
