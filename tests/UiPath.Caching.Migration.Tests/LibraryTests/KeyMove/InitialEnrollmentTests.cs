using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>What marks an instance enrollment as the unused initial Off one, and the conflict reason codes.</summary>
public sealed class InitialEnrollmentTests
{
    [Fact]
    public void The_durable_off_the_bootstrap_wrote_and_nothing_touched_is_the_initial_enrollment() => Initial().IsInitialEnrollment.Should().BeTrue();

    [Theory]
    [InlineData("a transition in flight")]
    [InlineData("a state past Off")]
    [InlineData("a direction")]
    [InlineData("a populated key")]
    [InlineData("a move")]
    [InlineData("an operator hold")]
    [InlineData("an automatic hold")]
    [InlineData("another bootstrap identity")]
    [InlineData("no bootstrap identity")]
    [InlineData("an earlier state")]
    [InlineData("a forced initialization")]
    [InlineData("a pending acquisition")]
    [InlineData("an uncertain acquisition")]
    public void Any_trace_of_use_makes_it_a_different_state(string change)
    {
        var initial = Initial();
        var changed = change switch
        {
            "a transition in flight" => initial with { Durable = false },
            "a state past Off" => initial with { State = KeyMoveStates.Done },
            "a direction" => initial with { Direction = "fwd" },
            "a populated key" => initial with { NPop = 1 },
            "a move" => initial with { MoveId = 3 },
            "an operator hold" => initial with { HoldOp = "hold" },
            "an automatic hold" => initial with { HoldAuto = "hold" },
            "another bootstrap identity" => initial with { Values = new Dictionary<string, string> { [StateFields.FreshInstance] = "other" } },
            "no bootstrap identity" => initial with { Values = null },
            "a pending acquisition" => initial with { Values = new Dictionary<string, string> { [StateFields.FreshInstance] = "id", [StateFields.PendToken] = new string('a', 32) } },
            "an uncertain acquisition" => initial with { Values = new Dictionary<string, string> { [StateFields.FreshInstance] = "id", [StateFields.PendUncertain] = "1" } },
            "a forced initialization" => initial with { Values = new Dictionary<string, string> { [StateFields.FreshInstance] = "id", [StateFields.ForceInitIdentity] = "id" } },
            _ => initial with { Prev = StateRecord.FormatPrev(KeyMoveStates.Done, "fwd", 1, initial.Ep, initial.Id) },
        };

        changed.IsInitialEnrollment.Should().BeFalse(change);
    }

    [Theory]
    [InlineData("identity_conflict", true)]
    [InlineData("instance_state_before_key_move", true)]
    [InlineData("identity_other", false)]
    [InlineData("", false)]
    [InlineData(null, false)]
    public void Both_conflict_codes_are_identity_conflicts_and_nothing_else_is(string? code, bool expected) => KeyMoveGateIds.IsIdentityConflict(code).Should().Be(expected);

    private static StateRecord Initial() =>
        FakeStateReader.Record(KeyMoveStates.Off, 5, "id", direction: "none", nPop: 0) with
        {
            Prev = StateRecord.FormatPrev(KeyMoveStates.Off, "none", 0, 5, "id"),
            Values = new Dictionary<string, string> { [StateFields.FreshInstance] = "id" },
        };
}