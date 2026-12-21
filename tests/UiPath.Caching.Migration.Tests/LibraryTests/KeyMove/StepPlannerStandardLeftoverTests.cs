using UiPath.Caching.Migration.KeyMove;
using static UiPath.Caching.Migration.Tests.LibraryTests.KeyMove.PlannerKit;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The start gate over the standard keys that registered caches left behind: a cap of keys with a TTL passes, anything else keeps the refusal.</summary>
public class StepPlannerStandardLeftoverTests
{
    private const string Gate = KeyMoveGateIds.StartStandardEmpty;

    [Fact]
    public async Task With_no_cap_a_single_standard_key_refuses_the_start_as_it_always_did()
    {
        var plan = await DecideAsync(new FakeGroupData { Standard = 1 }, new KeyMoveLeftoverSettings());

        Refused(plan, "standard_keys:1");
    }

    [Fact]
    public async Task A_cap_whose_percent_is_the_only_setting_and_whose_base_is_empty_refuses_the_first_key()
    {
        var plan = await DecideAsync(new FakeGroupData { Standard = 1 }, new KeyMoveLeftoverSettings { MaxStandardPercent = 10 }, summary: "short_ttl=40");

        Refused(plan, "standard_keys:1/0,standard_no_ttl:0");
    }

    [Theory]
    [InlineData(1)]
    [InlineData(5)]
    [InlineData(25)]
    public async Task A_count_cap_passes_that_many_keys_and_refuses_one_more(int cap)
    {
        var settings = new KeyMoveLeftoverSettings { MaxStandardKeys = cap };

        var within = await DecideAsync(new FakeGroupData { Standard = cap }, settings);
        var above = await DecideAsync(new FakeGroupData { Standard = cap + 1 }, settings);

        Tolerated(within, $"standard_keys:{cap}/{cap},standard_no_ttl:0");
        Refused(above, $"standard_keys:{cap + 1}/{cap},standard_no_ttl:0");
    }

    [Theory]
    [InlineData(5, 10, "movable=150,duplicate=50", 20)]
    [InlineData(30, 10, "movable=150,duplicate=50", 30)]
    [InlineData(0, 10, "movable=199", 19)]
    [InlineData(0, 12.5, "movable=40,duplicate=40", 10)]
    [InlineData(3, 100, "movable=7", 7)]
    [InlineData(4, 10, "none", 4)]
    public async Task The_larger_of_the_count_cap_and_the_percent_of_the_keys_the_move_copies_decides(int count, double percent, string summary, int expected)
    {
        var settings = new KeyMoveLeftoverSettings { MaxStandardKeys = count, MaxStandardPercent = (decimal)percent };

        var within = await DecideAsync(new FakeGroupData { Standard = expected }, settings, summary);
        var above = await DecideAsync(new FakeGroupData { Standard = expected + 1 }, settings, summary);

        Tolerated(within, $"standard_keys:{expected}/{expected},standard_no_ttl:0");
        Refused(above, $"standard_keys:{expected + 1}/{expected},standard_no_ttl:0");
    }

    [Fact]
    public async Task A_key_with_no_TTL_refuses_the_start_inside_the_cap_while_expiry_is_required()
    {
        var plan = await DecideAsync(new FakeGroupData { Standard = 2, StandardNoTtl = 1 }, new KeyMoveLeftoverSettings { MaxStandardKeys = 5 });

        Refused(plan, "standard_keys:2/5,standard_no_ttl:1");
    }

    [Fact]
    public async Task A_key_with_no_TTL_passes_when_expiry_is_not_required()
    {
        var settings = new KeyMoveLeftoverSettings { MaxStandardKeys = 5, RequireExpiry = false };

        var plan = await DecideAsync(new FakeGroupData { Standard = 2, StandardNoTtl = 2 }, settings);

        Tolerated(plan, "standard_keys:2/5,standard_no_ttl:2");
    }

    [Fact]
    public async Task Keys_above_the_cap_refuse_the_start_even_when_expiry_is_not_required()
    {
        var plan = await DecideAsync(new FakeGroupData { Standard = 6, StandardNoTtl = 6 }, new KeyMoveLeftoverSettings { MaxStandardKeys = 5, RequireExpiry = false });

        Refused(plan, "standard_keys:6/5,standard_no_ttl:6");
    }

    [Fact]
    public async Task A_foreign_standard_key_refuses_the_start_whatever_the_cap_is()
    {
        var plan = await DecideAsync(new FakeGroupData { Standard = 1, Blocked = true }, new KeyMoveLeftoverSettings { MaxStandardKeys = 5 });

        Refused(plan, "unowned_standard_keys");
    }

    [Fact]
    public async Task No_standard_key_starts_without_an_alert_whatever_the_cap_is()
    {
        var plan = await DecideAsync(new FakeGroupData(), new KeyMoveLeftoverSettings { MaxStandardKeys = 5 });

        Started(plan);
        plan.AlertList.Should().BeEmpty();
        plan.CommitAlertList.Should().BeEmpty();
    }

    [Fact]
    public async Task A_walk_past_the_keys_it_tracks_refuses_the_start_without_giving_its_counts_as_exact()
    {
        var data = new FakeGroupData { Standard = KeyMoveLeftoverSettings.TrackLimit, StandardNoTtl = 0, TrackingExceeded = true };

        var plan = await DecideAsync(data, new KeyMoveLeftoverSettings { MaxStandardKeys = KeyMoveLeftoverSettings.TrackLimit, RequireExpiry = false });

        Refused(plan, $"standard_keys:over_{KeyMoveLeftoverSettings.TrackLimit}/{KeyMoveLeftoverSettings.TrackLimit},standard_no_ttl:unknown");
    }

    [Fact]
    public async Task A_stamp_of_an_older_leader_is_run_again_before_keys_are_tolerated_against_it()
    {
        var input = Input(Off("movable=100", version: 1), data: new FakeGroupData { Standard = 1 });

        var plan = await StepPlanner.DecideAsync(input, Defaults with { Leftovers = new KeyMoveLeftoverSettings { MaxStandardKeys = 5 } });

        plan.Kind.Should().Be(StepKind.RunDryRun);
        plan.AlertList.Should().ContainSingle().Which.Should().Be(new StageAlert("start_blocked", $"{KeyMoveGateIds.StartDryRun}:dry_run_outdated"));
    }

    [Fact]
    public async Task A_stamp_of_an_older_leader_still_serves_a_start_that_tolerates_nothing()
    {
        var input = Input(Off("movable=100", version: 1), data: new FakeGroupData());

        var plan = await StepPlanner.DecideAsync(input, Defaults);

        Started(plan);
    }

    [Fact]
    public async Task A_percent_cap_runs_the_dry_run_again_when_its_counts_are_not_of_distinct_keys()
    {
        var input = Input(Off("movable=100"), data: new FakeGroupData { Standard = 1 });

        var plan = await StepPlanner.DecideAsync(input, Defaults with { Leftovers = new KeyMoveLeftoverSettings { MaxStandardPercent = 10 } });

        plan.Kind.Should().Be(StepKind.RunDryRun);
    }

    [Fact]
    public async Task A_count_cap_needs_no_distinct_keys()
    {
        var plan = await StepPlanner.DecideAsync(Input(Off("movable=100"), data: new FakeGroupData { Standard = 1 }), Defaults with { Leftovers = new KeyMoveLeftoverSettings { MaxStandardKeys = 5 } });

        Started(plan);
    }

    [Fact]
    public async Task A_refused_start_raises_no_commit_alert()
    {
        var plan = await DecideAsync(new FakeGroupData { Standard = 6 }, new KeyMoveLeftoverSettings { MaxStandardKeys = 5 });

        plan.CommitAlertList.Should().BeEmpty();
    }

    [Fact]
    public async Task A_group_on_two_instances_keeps_the_strict_gate()
    {
        var input = Input(Off("movable=10"), facts: new FakeGroupFacts { OnInstances = true }, data: new FakeGroupData { Standard = 1 });

        var plan = await StepPlanner.DecideAsync(input, Defaults with { Leftovers = new KeyMoveLeftoverSettings { MaxStandardKeys = 5 } });

        Refused(plan, "standard_keys:1");
    }

    [Fact]
    public async Task The_alert_of_a_tolerated_start_names_no_key_unless_the_operator_asks()
    {
        var data = new FakeGroupData { Standard = 2, StandardNames = ["app:km:n:cache_1:1", "app:km:n:cache_1:2"] };

        var quiet = await DecideAsync(data, new KeyMoveLeftoverSettings { MaxStandardKeys = 5 });
        var named = await DecideAsync(data, new KeyMoveLeftoverSettings { MaxStandardKeys = 5, LogKeyNames = true });

        Tolerated(quiet, "standard_keys:2/5,standard_no_ttl:0");
        named.CommitAlertList.Should().ContainSingle().Which.Detail.Should().Be("standard_keys:2/5,standard_no_ttl:0,names:[\"app:km:n:cache_1:1\",\"app:km:n:cache_1:2\"]");
        named.CommitAlertList.Should().ContainSingle().Which.RecordedDetail.Should().Be("standard_keys:2/5,standard_no_ttl:0", "the state keeps the counts and no name");
    }

    [Fact]
    public async Task A_refusal_names_no_key_even_when_the_operator_asks_for_names()
    {
        var data = new FakeGroupData { Standard = 6, StandardNames = ["app:km:n:cache_1:1"] };

        var plan = await DecideAsync(data, new KeyMoveLeftoverSettings { MaxStandardKeys = 5, LogKeyNames = true });

        Refused(plan, "standard_keys:6/5,standard_no_ttl:0");
        plan.AlertList.Should().NotContain(a => a.Detail.Contains("names", StringComparison.Ordinal));
    }

    private static StateRecord Off(string summary, int version = DryRunStamp.CurrentVersion) =>
        State(fields: (StateFields.DryRun, new DryRunStamp(DateTimeOffset.UnixEpoch.AddDays(29), 1_000, summary, "id10", version).Encode()));

    // A percent cap needs a report of distinct keys, which the summary of the dry run says.
    private static Task<StepPlan> DecideAsync(FakeGroupData data, KeyMoveLeftoverSettings settings, string summary = "movable=100") =>
        StepPlanner.DecideAsync(Input(Off(settings.MaxStandardPercent > 0 ? $"{summary},{DryRunStamp.DistinctSource}=1" : summary), data: data), Defaults with { Leftovers = settings });

    private static void Started(StepPlan plan) =>
        plan.Should().Match<StepPlan>(p => p.Kind == StepKind.Transit && p.Spec!.Code == "X1");

    private static void Tolerated(StepPlan plan, string detail)
    {
        Started(plan);
        plan.AlertList.Should().BeEmpty("the alert goes out when the start commits, not on every step that plans it");
        plan.CommitAlertList.Should().ContainSingle().Which.Should().Be(new StageAlert(StartGates.StandardTolerated, detail));
    }

    private static void Refused(StepPlan plan, string reason)
    {
        plan.Kind.Should().Be(StepKind.None);
        plan.AlertList.Should().ContainSingle().Which.Should().Be(new StageAlert("start_blocked", $"{Gate}:{reason}"));
    }
}
