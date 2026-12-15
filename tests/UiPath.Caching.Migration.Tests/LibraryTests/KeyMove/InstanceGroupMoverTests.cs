using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed class InstanceGroupMoverTests
{
    [Theory]
    [InlineData("page", true)]
    [InlineData("moved", true)]
    [InlineData("unclean", false)]
    [InlineData("uncounted", false)]
    [InlineData("nothing moved", false)]
    [InlineData("drained", false)]
    [InlineData("waiting", false)]
    [InlineData("not leading", false)]
    public void Only_a_page_or_a_pass_that_moved_keys_clean_and_counted_goes_on_without_a_poll(string step, bool goesOn) =>
        InstanceGroupMover.GoesOnAtOnce(Step(step)).Should().Be(goesOn, step);

    private static InstanceMoverStep? Step(string step) => step switch
    {
        "page" => InstanceMoverStep.Moving,
        "moved" => Ended(counted: true, moved: 3, failed: 0),
        "unclean" => Ended(counted: true, moved: 3, failed: 1),
        "uncounted" => Ended(counted: false, moved: 3, failed: 0),
        "nothing moved" => Ended(counted: true, moved: 0, failed: 0),
        "drained" => new InstanceMoverStep(InstanceMoverStepKind.Drained, Ended: new InstanceMoverPass(true, true, 0, 0, 0)),
        "waiting" => InstanceMoverStep.Waiting(InstanceMover.HeldWait),
        _ => null,
    };

    private static InstanceMoverStep Ended(bool counted, long moved, long failed) =>
        new(InstanceMoverStepKind.PassEnded, Ended: new InstanceMoverPass(false, counted, 0, moved, failed));
}
