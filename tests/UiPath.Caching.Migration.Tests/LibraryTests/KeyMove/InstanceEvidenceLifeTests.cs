using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// A transition closes the writes of its group from the pending state on, so it starts only with evidence that outlives the attempt.
public sealed class InstanceEvidenceLifeTests
{
    [Theory]
    [InlineData(120, 2, 5.1, true)]
    [InlineData(120, 2, 5, false)]
    [InlineData(6, 0, 3.1, true)]
    [InlineData(6, 0, 3, false)]
    [InlineData(6, 2, 4.1, true)]
    [InlineData(6, 2, 4, false)]
    [InlineData(6, 6, 6.1, true)]
    public void An_approval_outlives_an_attempt_or_half_of_the_life_its_adverts_allow(double advertFresh, double bound, double life, bool lasts)
    {
        var gate = InstanceMoveGateTests.Ready();
        var (state, target) = Close(KeyMoveStates.Copying);
        var approval = Approval(state, target, gate.Time, TimeSpan.FromSeconds(life), TimeSpan.FromSeconds(bound));

        StageDriver.LastsForAttempt(approval, target, gate, new StageDriverOptions { AdvertFresh = TimeSpan.FromSeconds(advertFresh) }, gate.Time).Should().Be(lasts);
    }

    // The close checks its gate again past the pending state. A source scan that is too old by then starts a new one, which takes as long as the source has keys.
    [Theory]
    [InlineData(KeyMoveStates.Done, 26, true)]
    [InlineData(KeyMoveStates.Done, 27, false)]
    [InlineData(KeyMoveStates.Copying, 27, true)]
    public void A_close_starts_only_with_a_source_scan_that_still_counts_after_it(string to, double age, bool lasts)
    {
        var gate = InstanceMoveGateTests.Ready();
        var time = (ManualTimeProvider)gate.Time;
        var ended = time.GetTimestamp();
        gate = gate with { Source = gate.Source with { InventorySpan = () => new ScanSpan(ended, ended) } };
        time.Advance(TimeSpan.FromSeconds(age));
        var (state, target) = Close(to);

        StageDriver.LastsForAttempt(Approval(state, target, time, TimeSpan.FromSeconds(60)), target, gate, new StageDriverOptions(), time).Should().Be(lasts);
    }

    internal static InstanceGateApproval Approval(StateRecord state, StateTarget target, TimeProvider time, TimeSpan life, TimeSpan bound = default) =>
        InstanceGateApproval.ForTarget(PlannerKit.Group, state, target, default, time.GetUtcNow() + life, time, bound);

    private static (StateRecord State, StateTarget Target) Close(string to)
    {
        var state = PlannerKit.State(to == KeyMoveStates.Done ? KeyMoveStates.Copied : KeyMoveStates.Preparing);
        return (state, StateKit.TargetFrom(state, to, "fwd", 1));
    }
}
