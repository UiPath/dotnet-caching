using UiPath.Caching.Migration.KeyMove;
using static UiPath.Caching.Migration.Tests.LibraryTests.KeyMove.PlannerKit;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The registration traits as the driver reads them: NoOrigin takes the switching barrier, AcceptRefill opens the abandon from done, and the source life bounds the soak.
public class RegisteredTraitsTests
{
    internal const string Library = "lib:";

    [Fact]
    public async Task A_NoOrigin_cache_among_the_managed_ones_makes_the_preparing_group_take_X2_and_without_one_it_takes_X3()
    {
        var state = State("S1", ep: 11, caches: "a+b", prev: "S0:none:0:10:id10");
        var fresh = Fleet(state);

        var withNoOrigin = await StepPlanner.DecideAsync(Input(state, fresh, facts: Facts(noOrigin: "b")), Defaults);
        var without = await StepPlanner.DecideAsync(Input(state, fresh, facts: Facts()), Defaults);
        var unmanaged = await StepPlanner.DecideAsync(Input(state with { Caches = "a", CacheSet = StateRecord.HashOfCaches("a") }, Fleet(state with { Caches = "a" }), facts: Facts(noOrigin: "b")), Defaults);

        withNoOrigin.Spec!.Code.Should().Be("X2");
        without.Spec!.Code.Should().Be("X3");
        unmanaged.Spec!.Code.Should().Be("X3", "a cache outside the stored set does not take part");
    }

    [Fact]
    public async Task X11_opens_only_when_every_managed_cache_accepts_a_refill()
    {
        var done = State("S5", ep: 20, nPop: 1, caches: "a+b", prev: "S4:fwd:1:19:id19").Approved(ApprovalKinds.Abandon);

        (await StepPlanner.DecideAsync(Input(done, facts: Facts(refill: ["a", "b"])), Defaults)).Kind.Should().Be(StepKind.ColdStart);
        var refused = await StepPlanner.DecideAsync(Input(done, facts: Facts(refill: ["a"])), Defaults);
        refused.Kind.Should().Be(StepKind.None);
        refused.AlertList.Should().Contain(new StageAlert("abandon_refused", "a cache does not accept a refill"));
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task An_instance_move_group_is_never_cold_started_from_done(bool approved, bool marked)
    {
        var done = State("S5", ep: 20, nPop: 1, caches: "a", prev: "S4:fwd:1:19:id19");
        done = approved ? done.Approved(ApprovalKinds.Abandon) : done;
        done = marked ? done.With((StateFields.ColdStart, "claim")) : done;

        var plan = await StepPlanner.DecideAsync(Input(done, facts: new FakeGroupFacts { Instance = true, AcceptRefill = true }), Defaults);

        plan.Kind.Should().Be(StepKind.None);
    }

    [Fact]
    public void The_soak_is_bounded_by_the_longest_source_life_only_when_every_cache_states_one()
    {
        var all = new RegisteredGroupFacts([Cache("a", ttl: TimeSpan.FromHours(2)), Cache("b", ttl: TimeSpan.FromHours(5))]);
        var partial = new RegisteredGroupFacts([Cache("a", ttl: TimeSpan.FromHours(2)), Cache("b")]);

        all.LongestSourceTtl("g1").Should().Be(TimeSpan.FromHours(5));
        partial.LongestSourceTtl("g1").Should().BeNull();
        all.LongestSourceTtl("other").Should().BeNull();
    }

    [Fact]
    public void The_defaults_of_facts_no_registration_holds()
    {
        var facts = new RegisteredGroupFacts([Cache("a")]);

        facts.TakesClaim("g1").Should().BeTrue("a router group takes the claim");
        facts.ClaimWired("g1").Should().BeFalse("until a real claim is wired");
        facts.AllAcceptRefill("g1", []).Should().BeFalse("no cache, nothing to accept");
    }

    [Fact]
    public async Task A_group_that_takes_a_claim_cannot_start_until_a_claim_is_wired()
    {
        var cache = new[] { Cache("a") };
        await Refused(new RegisteredGroupFacts(cache), KeyMoveGateIds.StartClaimAvailable);

        var plan = await StepPlanner.DecideAsync(Input(ReadyOff(), facts: new RegisteredGroupFacts(cache, claimWired: true)), Defaults);
        plan.Spec!.TakeClaim.Should().BeTrue();
    }

    internal static KeyMoveCache Cache(string name, string group = "g1", bool noOrigin = false, bool refill = false, TimeSpan? ttl = null) =>
        new(name, group, noOrigin, false, refill, ttl, $"l:{name}:*", k => $"l:{name}:{k}", k => k.StartsWith($"l:{name}:", StringComparison.Ordinal) ? k[(3 + name.Length)..] : null, $"{Library}n:{name}:*", k => $"{Library}n:{name}:{k}", k => k.StartsWith($"{Library}n:{name}:", StringComparison.Ordinal) ? k[($"{Library}n:{name}:".Length)..] : null);

    private static async Task Refused(RegisteredGroupFacts facts, string gate)
    {
        var plan = await StepPlanner.DecideAsync(Input(ReadyOff(), facts: facts), Defaults);

        plan.Kind.Should().Be(StepKind.None);
        plan.AlertList.Should().Contain(a => a.Code == "start_blocked" && a.Detail.Contains(gate, StringComparison.Ordinal));
    }

    private static RegisteredGroupFacts Facts(string? noOrigin = null, string[]? refill = null) =>
        new([Cache("a", noOrigin: noOrigin == "a", refill: refill?.Contains("a") == true), Cache("b", noOrigin: noOrigin == "b", refill: refill?.Contains("b") == true)]);
}
