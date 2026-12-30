using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// Tests the driver running a two-copy exit through its publication and confirmation, with a probe sequence over one server.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class StageDriverExitTests(RedisContainerFixture fixture)
{
    private static readonly TimeSpan Soak = TimeSpan.FromSeconds(30);

    [Fact]
    public async Task An_exit_step_publishes_then_confirms_a_clean_settle_and_reaches_done()
    {
        ExitProbeSequence? probe = null;
        await using var kit = await DriverKit.CreateAsync(fixture, wrapSequence: inner => probe = new ExitProbeSequence(inner));
        await ToCopiedAsync(kit);

        var done = await kit.StepUntilAsync("S5", advance: Soak);

        done.Durable.Should().BeTrue();
        probe!.Calls.Should().ContainInConsecutiveOrder("publish", "confirm").And.NotContain("run:S5");
    }

    [Fact]
    public async Task An_open_settle_waits_for_the_resume_and_the_resume_confirms_it_once_clean()
    {
        ExitProbeSequence? probe = null;
        await using var kit = await DriverKit.CreateAsync(fixture, wrapSequence: inner => probe = new ExitProbeSequence(inner));
        await ToCopiedAsync(kit);
        probe!.Settle = new TransitionResult(TransitionOutcome.ExitSettling, Detail: InstanceTransitionSequence.ExitSettleOpen);
        probe.Calls.Clear();

        (await StepUntilCalledAsync(kit, probe, "publish")).Should().Be(probe.Settle);
        probe.Calls.Should().NotContain("confirm");
        (await kit.StateAsync()).Should().Match<StateRecord>(s => s.State == "S5" && !s.Durable);

        probe.ResumeSettle = ExitProbeSequence.Clean;
        var done = await kit.StepUntilAsync("S5", advance: Soak);

        done.Durable.Should().BeTrue();
        probe.Calls.Should().Equal("publish", "resume", "confirm");
    }

    [Fact]
    public async Task An_exit_that_was_not_published_is_returned_without_a_confirmation()
    {
        ExitProbeSequence? probe = null;
        await using var kit = await DriverKit.CreateAsync(fixture, wrapSequence: inner => probe = new ExitProbeSequence(inner));
        var copied = await ToCopiedAsync(kit);
        probe!.Publication = new TransitionResult(TransitionOutcome.ExitNotPublished, Detail: "not published");
        probe.Calls.Clear();

        (await StepUntilCalledAsync(kit, probe, "publish")).Should().Be(probe.Publication);

        probe.Calls.Should().Equal("publish");
        (await kit.StateAsync()).Should().Match<StateRecord>(s => s.Durable && s.Id == copied.Id);
        kit.Alerts.Should().Contain(("exit_not_published", "ExitNotPublished:not published"));
    }

    [Fact]
    public async Task An_exit_step_scans_the_witnesses_once_per_copied_identity_and_gives_each_publication_the_pair()
    {
        ExitProbeSequence? probe = null;
        await using var kit = await DriverKit.CreateAsync(fixture, wrapSequence: inner => probe = new ExitProbeSequence(inner));
        var copied = await ToCopiedAsync(kit);
        var pair = new GenerationPair(new ServerGeneration("src-run", "src-replication"), new ServerGeneration("dst-run", "dst-replication"));
        probe!.Prefence = pair;
        probe.Publication = new TransitionResult(TransitionOutcome.ExitNotPublished, Detail: "not published");
        probe.Calls.Clear();

        await StepUntilCalledAsync(kit, probe, "publish");
        probe.Calls.Clear();
        await StepUntilCalledAsync(kit, probe, "publish");

        probe.Prefenced.Should().Equal(copied.Identity);
        probe.PublishedPrefences.Should().Equal(pair, pair);
    }

    [Fact]
    public async Task An_exit_step_scans_the_witnesses_again_after_a_failover()
    {
        ExitProbeSequence? probe = null;
        await using var kit = await DriverKit.CreateAsync(fixture, wrapSequence: inner => probe = new ExitProbeSequence(inner));
        var copied = await ToCopiedAsync(kit);
        var pair = new GenerationPair(new ServerGeneration("src-run", "src-replication"), new ServerGeneration("dst-run", "dst-replication"));
        var failedOver = pair with { Src = new ServerGeneration("new-run", "new-replication") };
        probe!.Prefence = pair;
        probe.Publication = new TransitionResult(TransitionOutcome.ExitNotPublished, Detail: "not published");
        probe.Calls.Clear();

        await StepUntilCalledAsync(kit, probe, "publish");
        probe.Calls.Clear();
        probe.Prefence = failedOver;
        await StepUntilCalledAsync(kit, probe, "publish");

        probe.Prefenced.Should().Equal(copied.Identity, copied.Identity);
        probe.PublishedPrefences.Should().Equal(pair, failedOver);
    }

    [Fact]
    public async Task An_exit_scan_without_a_pair_runs_again_on_the_next_attempt()
    {
        ExitProbeSequence? probe = null;
        await using var kit = await DriverKit.CreateAsync(fixture, wrapSequence: inner => probe = new ExitProbeSequence(inner));
        var copied = await ToCopiedAsync(kit);
        probe!.Prefence = null;
        probe.Publication = new TransitionResult(TransitionOutcome.ExitNotPublished, Detail: "not published");
        probe.Calls.Clear();

        await StepUntilCalledAsync(kit, probe, "publish");
        probe.Calls.Clear();
        await StepUntilCalledAsync(kit, probe, "publish");

        probe.Prefenced.Should().Equal(new[] { copied.Identity, copied.Identity }, "an unreadable server or a failover during one scan may clear by the next");
        probe.PublishedPrefences.Should().Equal([null, null]);
    }

    [Fact]
    public async Task An_exit_step_scans_before_it_stamps_the_target_the_gate_approves()
    {
        ExitProbeSequence? probe = null;
        await using var kit = await DriverKit.CreateAsync(fixture, wrapSequence: inner => probe = new ExitProbeSequence(inner));
        await ToCopiedAsync(kit);
        var scanned = DateTimeOffset.MinValue;
        probe!.DuringPrefence = () =>
        {
            // A scan of a large group takes seconds of the few the gate approval lasts.
            kit.Kit.Time.Advance(TimeSpan.FromSeconds(2));
            scanned = kit.Kit.Time.GetUtcNow();
        };
        probe.Publication = new TransitionResult(TransitionOutcome.ExitNotPublished, Detail: "not published");
        probe.Calls.Clear();

        await StepUntilCalledAsync(kit, probe, "publish");

        probe.PublishedTargets.Should().ContainSingle().Which.UpdatedAt.Should().BeGreaterThanOrEqualTo(scanned.ToUnixTimeMilliseconds(), "the gate approves the target after the scan, so the scan spends none of the approval");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_exit_stopped_by_a_leader_change_or_a_contract_hold_raises_no_unpublished_alert(bool leaseLost)
    {
        ExitProbeSequence? probe = null;
        await using var kit = await DriverKit.CreateAsync(fixture, wrapSequence: inner => probe = new ExitProbeSequence(inner));
        await ToCopiedAsync(kit);
        probe!.Publication = leaseLost
            ? new TransitionResult(TransitionOutcome.LeaseLost, Detail: "the controller no longer holds the lease")
            : new TransitionResult(TransitionOutcome.BarrierStuck, Detail: InstanceTransitionSequence.ContractHoldDetail);
        probe.Calls.Clear();

        (await StepUntilCalledAsync(kit, probe, "publish")).Should().Be(probe.Publication);

        kit.Alerts.Should().NotContain(alert => alert.Code == "exit_not_published");
    }

    [Fact]
    public async Task An_open_settle_resumes_on_the_first_step_after_the_retry_time_from_its_publication()
    {
        ExitProbeSequence? probe = null;
        await using var kit = await DriverKit.CreateAsync(fixture, wrapSequence: inner => probe = new ExitProbeSequence(inner));
        await ToCopiedAsync(kit);
        probe!.Settle = new TransitionResult(TransitionOutcome.ExitSettling, Detail: InstanceTransitionSequence.ExitSettleOpen);
        probe.Calls.Clear();
        await StepUntilCalledAsync(kit, probe, "publish", new StageDriverOptions().DurRetry);
        probe.Calls.Clear();

        await kit.StepAsync();

        probe.Calls.Should().StartWith("resume");
    }

    [Fact]
    public async Task A_resume_after_a_refused_abandon_does_not_confirm_the_settle()
    {
        ExitProbeSequence? probe = null;
        await using var kit = await DriverKit.CreateAsync(fixture, wrapSequence: inner => probe = new ExitProbeSequence(inner));
        await ToCopiedAsync(kit);
        probe!.Settle = new TransitionResult(TransitionOutcome.ExitSettling, Detail: InstanceTransitionSequence.ExitSettleOpen);
        await StepUntilCalledAsync(kit, probe, "publish");
        probe.Abandon = new TransitionResult(TransitionOutcome.AbandonRefused);
        probe.ResumeSettle = ExitProbeSequence.Clean;
        probe.Calls.Clear();
        kit.Fleet.All(n => n.Fl = 2);

        await StepUntilCalledAsync(kit, probe, "abandon");

        probe.Calls.Should().Equal("abandon", "resume");
        (await kit.StateAsync()).Should().Match<StateRecord>(s => s.State == KeyMoveStates.Done && !s.Durable);
    }

    private static async Task<StateRecord> ToCopiedAsync(DriverKit kit)
    {
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S3");
        kit.Mover.Report = FakeMoverStatus.Drained(0, ("a", 0));
        kit.Mover.Inventory = new Dictionary<string, long> { ["a"] = 0 };
        return await kit.StepUntilAsync("S4");
    }

    private static async Task<TransitionResult?> StepUntilCalledAsync(DriverKit kit, ExitProbeSequence probe, string call, TimeSpan? advance = null)
    {
        for (var step = 0; step < 20; step++)
        {
            var outcome = await kit.StepAsync(advance ?? Soak);
            if (probe.Calls.Contains(call))
            {
                return outcome?.Result;
            }
        }

        throw new InvalidOperationException($"the driver never called {call}");
    }
}
