using UiPath.Caching.Migration.KeyMove;
using static UiPath.Caching.Migration.Tests.LibraryTests.KeyMove.PlannerKit;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The library caches a node registers must be the set the start approved, kind and prefixes both.
public class StepPlannerLibrarySetTests
{
    private const string Approved = "approved-signature";

    private static readonly StateRecord Preparing = State("S1", ep: 11, prev: "S0:none:0:10:id10");
    private static readonly StateRecord Copying = State("S3", ep: 13, nPop: 1, prev: "S2:fwd:0:12:id12");

    [Fact]
    public async Task A_node_that_switches_a_cache_from_routed_to_library_while_the_move_prepares_holds_the_move()
    {
        var plan = await DecideAsync(WithSignature(Input(Preparing, flag: Verdict(min: 3)), "n2", "sig:a"));

        plan.Kind.Should().Be(StepKind.None);
        plan.AlertList.Should().Contain(a => a.Code == "library_set_changed" && a.Detail == "n2:abort_the_move_and_start_it_again");
        plan.AlertList.Should().Contain(new StageAlert("library_set_drift", "n2"));
    }

    [Fact]
    public async Task A_replacement_leader_with_other_prefixes_holds_a_move_that_is_copying()
    {
        var started = Copying.With((StateFields.LibrarySignature, Approved));

        var plan = await DecideAsync(WithSignature(WithSignature(Input(started, flag: Verdict(min: 3)), "n1", Approved), "n2", "other-prefixes"));

        plan.Kind.Should().Be(StepKind.None);
        plan.AlertList.Should().Contain(a => a.Code == "library_set_changed" && a.Detail == "n2");
    }

    [Fact]
    public async Task Nodes_that_all_carry_the_approved_signature_do_not_hold_the_move()
    {
        var started = Copying.With((StateFields.LibrarySignature, Approved));

        var plan = await DecideAsync(WithSignature(WithSignature(Input(started, flag: Verdict(min: 3)), "n1", Approved), "n2", Approved));

        plan.AlertList.Should().NotContain(a => a.Code == "library_set_changed");
    }

    [Fact]
    public async Task A_move_an_older_version_began_refuses_a_node_with_library_caches_and_names_the_abort()
    {
        var plan = await DecideAsync(WithSignature(Input(Copying, flag: Verdict(min: 3)), "n1", "sig:a"));

        plan.AlertList.Should().Contain(a => a.Code == "library_set_changed" && a.Detail == "n1:abort_the_move_and_start_it_again");
    }

    [Fact]
    public async Task The_abort_stays_open_to_a_move_whose_library_set_changed()
    {
        var plan = await DecideAsync(WithSignature(Input(Preparing, flag: Verdict(min: 3, lowered: 2)), "n2", "sig:a"));

        Takes(plan, "X6", "S0", "none", 0);
        plan.AlertList.Should().NotContain(a => a.Code == "library_set_changed");
    }

    [Fact]
    public async Task A_move_with_no_library_caches_is_not_held()
    {
        var plan = await DecideAsync(Input(Copying, flag: Verdict(min: 3)));

        plan.AlertList.Should().NotContain(a => a.Code == "library_set_changed" || a.Code == "library_set_drift");
    }

    [Fact]
    public void Only_the_start_stores_the_signature_with_the_move_and_a_move_with_none_stores_nothing()
    {
        var start = Target(KeyMoveStates.Off, "none", KeyMoveStates.Preparing, "fwd");
        var copy = Target(KeyMoveStates.Preparing, "fwd", KeyMoveStates.Copying, "fwd", nPop: 1);

        StageDriver.WithLibrarySignature(start, Approved).Set.Should().Contain((StateFields.LibrarySignature, Approved));
        StageDriver.WithLibrarySignature(start, string.Empty).Set.Should().BeNull();
        StageDriver.WithLibrarySignature(copy, Approved).Set.Should().BeNull("the signature is written once, by the start, and kept by every later transition");
    }

    private static Task<StepPlan> DecideAsync(StepInput input) => StepPlanner.DecideAsync(input, Defaults);

    private static void Takes(StepPlan plan, string code, string state, string direction, int nPop) =>
        plan.Should().Match<StepPlan>(p => p.Kind == StepKind.Transit && p.Spec!.Code == code && p.Spec.State == state && p.Spec.Direction == direction && p.Spec.NPop == nPop);

    private static StepInput WithSignature(StepInput input, string node, string signature)
    {
        IReadOnlyList<NodeAdvert> nodes = [.. input.Fresh.Select(a => a.Node == node ? a with { Tokens = [.. a.Tokens, NodeAdvert.LibrarySignature(Group, signature)] } : a)];
        return input with { Fresh = nodes, Advertised = nodes };
    }

    private static StateTarget Target(string from, string fromDirection, string state, string direction, int nPop = 0) =>
        new(state, direction, nPop, 6, "abc", StateRecord.FormatPrev(from, fromDirection, from == KeyMoveStates.Off ? 0 : 1, 5, "old"), 1);
}
