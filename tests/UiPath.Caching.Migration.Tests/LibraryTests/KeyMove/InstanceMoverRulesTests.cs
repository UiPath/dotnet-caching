using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed class InstanceMoverRulesTests
{
    [Theory]
    [InlineData(0)]
    [InlineData(1, 0)]
    public void Settings_out_of_range_are_refused(int scanCount, int unavailableSteps = 1)
    {
        var options = Options() with
        {
            ScanCount = scanCount,
            UnavailableAlertSteps = unavailableSteps,
        };

        FluentActions.Invoking(options.Validate).Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public void The_roll_watch_counts_each_rolled_key_once_per_group_and_side()
    {
        var watch = new InstanceRollWatch();

        watch.Report("g", "a", RecordSide.Src);
        watch.Report("g", "a", RecordSide.Src);
        watch.Report("g", "b", RecordSide.Src);
        watch.Report("g", "a", RecordSide.Dst);
        watch.Report("h", "a", RecordSide.Dst);

        watch.Count("g", RecordSide.Src).Should().Be(2);
        watch.Count("g", RecordSide.Dst).Should().Be(1);
        watch.Count("h", RecordSide.Dst).Should().Be(1, "a rolled key of another group restarts none of this group's passes");
        watch.Count("h", RecordSide.Src).Should().Be(0);
    }

    [Fact]
    public void A_full_roll_watch_starts_empty_so_a_key_reported_again_counts_as_new()
    {
        var watch = new InstanceRollWatch();
        for (var i = 0; i < InstanceRollWatch.MaxKeys; i++)
        {
            watch.Report("g", "k" + i, RecordSide.Src);
        }

        watch.Report("g", "k0", RecordSide.Src);

        watch.Count("g", RecordSide.Src).Should().Be(InstanceRollWatch.MaxKeys + 1);
    }

    [Theory]
    [InlineData("state")]
    [InlineData("durable")]
    [InlineData("id")]
    [InlineData("move")]
    [InlineData("direction")]
    [InlineData("ack")]
    [InlineData("plan")]
    [InlineData("src")]
    [InlineData("dst")]
    [InlineData("allowed")]
    [InlineData("allowed_missing")]
    public void A_certificate_holds_only_for_its_own_identity_plan_and_generations(string change)
    {
        var generations = new GenerationPair(new ServerGeneration("run-src", "repl-src"), new ServerGeneration("run-dst", "repl-dst"));
        var state = new StateRecord(KeyMoveStates.Copying, MoverPasses.Forward, 3, "id-1", true, 1, string.Empty, 7, string.Empty, string.Empty, "id-1", string.Empty, string.Empty, string.Empty);
        var certificate = new InstanceDrainCertificate("g", "id-1", 7, MoverPasses.Forward, "plan", "AA|BB", generations, 0);
        certificate.IsCurrent(state, generations, "plan", "AA|BB").Should().BeTrue();

        var changed = change switch
        {
            "state" => (state with { State = KeyMoveStates.Copied }, generations, "plan", "AA|BB"),
            "durable" => (state with { Durable = false }, generations, "plan", "AA|BB"),
            "id" => (state with { Id = "id-2", AllAck = "id-2" }, generations, "plan", "AA|BB"),
            "move" => (state with { MoveId = 8 }, generations, "plan", "AA|BB"),
            "direction" => (state with { Direction = MoverPasses.Reverse }, generations, "plan", "AA|BB"),
            "ack" => (state with { AllAck = string.Empty }, generations, "plan", "AA|BB"),
            "plan" => (state, generations, "other", "AA|BB"),
            "allowed" => (state, generations, "plan", "AA,CC|BB"),
            "allowed_missing" => (state, generations, "plan", (string?)null),
            "src" => (state, generations with { Src = new ServerGeneration("run-src-2", "repl-src") }, "plan", "AA|BB"),
            _ => (state, generations with { Dst = new ServerGeneration("run-dst", "repl-dst-2") }, "plan", "AA|BB"),
        };

        certificate.IsCurrent(changed.Item1, changed.Item2, changed.Item3, changed.Item4).Should().BeFalse();        certificate.Evidence.Should().Be("g|id-1|7|fwd|plan|run-src:repl-src|run-dst:repl-dst");
    }

    private static InstanceMoverOptions Options() => new(new InstancePromotionOptions(TimeSpan.FromHours(1), TimeSpan.FromSeconds(5)));
}
