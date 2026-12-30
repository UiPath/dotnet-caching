using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// A transition an attempt left pending keeps the writes of its group waiting. The leader that left it only for missing gate evidence tries again at once; any other pending state waits for DurRetry.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class StageDriverOwnPendingTests(RedisContainerFixture fixture)
{
    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task The_leader_resumes_its_own_transition_without_the_retry_time_when_only_the_gate_evidence_was_missing(int misses)
    {
        EvidenceGapSequence? sequence = null;
        await using var kit = await CreateAsync(inner => sequence = new EvidenceGapSequence(inner) { Misses = misses });
        (await kit.StepAsync())!.Result!.NeedsGateEvidence.Should().BeTrue();
        (await kit.StateAsync()).Should().Match<StateRecord>(s => s.State == "S3" && !s.Durable);

        for (var miss = 1; miss < misses; miss++)
        {
            var again = await kit.StepAsync();
            again!.Plan.Kind.Should().Be(StepKind.Resume);
            again.Result!.NeedsGateEvidence.Should().BeTrue();
        }

        (await kit.StepAsync())!.Plan.Kind.Should().Be(StepKind.Resume);
        (await kit.StateAsync()).Should().Match<StateRecord>(s => s.State == "S3" && s.Durable);
        sequence!.Attempts.Should().Be(misses + 1);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_attempt_that_stopped_for_another_reason_is_resumed_only_after_DurRetry(bool refused)
    {
        await using var kit = await CreateAsync(inner => new EvidenceGapSequence(inner) { Misses = 1, NeedsGateEvidence = refused, RetriesAtOnce = false });
        await kit.StepAsync(TimeSpan.FromSeconds(9));

        (await kit.StepAsync(TimeSpan.FromSeconds(1)))!.Plan.Kind.Should().Be(StepKind.None);
        (await kit.StepAsync())!.Plan.Kind.Should().Be(StepKind.Resume);
    }

    [Fact]
    public async Task Another_leader_waits_for_DurRetry_before_it_resumes_the_transition()
    {
        EvidenceGapSequence? sequence = null;
        await using var kit = await CreateAsync(inner => sequence = new EvidenceGapSequence(inner) { Misses = 1 });
        await kit.StepAsync();
        var other = kit.CreateDriver(sequence: sequence);

        (await other.StepAsync(kit.Group, CancellationToken.None))!.Plan.Kind.Should().Be(StepKind.None);
        kit.Kit.Time.Advance(TimeSpan.FromSeconds(10));
        (await other.StepAsync(kit.Group, CancellationToken.None))!.Plan.Kind.Should().Be(StepKind.Resume);
    }

    [Fact]
    public async Task A_leader_that_lost_the_lease_in_between_waits_for_DurRetry_again()
    {
        await using var kit = await CreateAsync(inner => new EvidenceGapSequence(inner) { Misses = 1 });
        await kit.StepAsync();
        kit.HoldsLease = false;
        (await kit.StepAsync()).Should().BeNull();
        kit.HoldsLease = true;

        (await kit.StepAsync(TimeSpan.FromSeconds(8)))!.Plan.Kind.Should().Be(StepKind.None);
        (await kit.StepAsync())!.Plan.Kind.Should().Be(StepKind.Resume);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_leader_that_took_the_lease_again_unseen_waits_for_DurRetry_again(bool duringTheAttempt)
    {
        DriverKit? started = null;
        await using var kit = await CreateAsync(inner => new EvidenceGapSequence(inner)
        {
            Misses = 1,
            OnMiss = () => started!.LeaseTerm += duringTheAttempt ? 1 : 0,
        });
        started = kit;
        await kit.StepAsync();
        kit.LeaseTerm += duringTheAttempt ? 0 : 1;

        (await kit.StepAsync(TimeSpan.FromSeconds(9)))!.Plan.Kind.Should().Be(StepKind.None);
        (await kit.StepAsync())!.Plan.Kind.Should().Be(StepKind.Resume);
    }

    [Fact]
    public async Task A_view_that_fell_abandons_the_transition_before_the_leader_tries_it_again()
    {
        await using var kit = await CreateAsync(inner => new EvidenceGapSequence(inner) { Misses = 1 });
        await kit.StepAsync();
        kit.Fleet.Nodes[0].Fl = 2;

        (await kit.StepAsync())!.Plan.Kind.Should().Be(StepKind.Abandon);
        (await kit.StateAsync()).Should().Match<StateRecord>(s => s.State == "S1" && s.Durable);
    }

    [Fact]
    public async Task The_loop_of_the_leader_does_not_wait_a_step_before_it_tries_again()
    {
        await using var kit = await CreateAsync(inner => new EvidenceGapSequence(inner) { Misses = 2 });
        kit.Driver.Start([kit.Group], CancellationToken.None);
        try
        {
            await TimeSteps.ArmedAsync(kit.Kit.Time);
            (await kit.StateAsync()).Should().Match<StateRecord>(s => s.State == "S3" && !s.Durable);

            for (var retry = 0; retry < 2; retry++)
            {
                kit.Kit.Time.Advance(kit.Options.AckInterval);
                await TimeSteps.ArmedAsync(kit.Kit.Time);
            }

            (await kit.StateAsync()).Should().Match<StateRecord>(s => s.State == "S3" && s.Durable);
        }
        finally
        {
            await kit.Driver.StopAsync();
        }
    }

    [Fact]
    public async Task A_transition_waits_for_evidence_that_lasts_but_not_forever()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        var state = await kit.PrepareAsync();
        var gate = InstanceMoveGateTests.Ready() with { Time = kit.Kit.Time };
        var target = StateKit.TargetFrom(state, "S1", "fwd", 0);

        Starts(state, 2).Should().BeFalse();
        Starts(state, 4).Should().BeTrue("half of the six seconds an advert lives is left and more");
        for (var reading = 0; reading < 3; reading++)
        {
            Starts(state, 2).Should().BeFalse();
        }

        Starts(state, 2).Should().BeTrue("a later reading may never be better");
        Starts(state, 2).Should().BeFalse("the count began again");
        Starts(state with { Ep = state.Ep + 1 }, 2).Should().BeFalse("another state counts its own");

        bool Starts(StateRecord from, double seconds) =>
            kit.Driver.StartsWithLastingEvidence(kit.Group, from, target, gate, InstanceEvidenceLifeTests.Approval(from, target, kit.Kit.Time, TimeSpan.FromSeconds(seconds)));
    }

    // A group at a durable preparing, whose next step is the transition to copying.
    private async Task<DriverKit> CreateAsync(Func<ITransitionSequence, EvidenceGapSequence> wrap)
    {
        EvidenceGapSequence? sequence = null;
        var kit = await DriverKit.CreateAsync(fixture, wrapSequence: inner => sequence = wrap(inner));
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S1");
        sequence!.Target = ("S3", kit.Kit);
        return kit;
    }

    // Writes the pending state of the target stage and stops there, as an attempt does whose gate evidence ran out after it; the resumes stop too until the misses are used up.
    private sealed class EvidenceGapSequence(ITransitionSequence inner) : ITransitionSequence
    {
        public int Misses { get; init; }

        public bool NeedsGateEvidence { get; init; } = true;

        public bool RetriesAtOnce { get; init; } = true;

        public Action? OnMiss { get; init; }

        public (string State, StateKit Kit)? Target { get; set; }

        public int Attempts { get; private set; }

        public Task<bool> CanActivateClaimAsync(string group, bool bindPublication, CancellationToken cancellationToken) =>
            inner.CanActivateClaimAsync(group, bindPublication, cancellationToken);

        public TransitionResult? CheckPreparation(StateRecord state, string target, string direction) => inner.CheckPreparation(state, target, direction);

        public async Task<TransitionResult> RunAsync(string group, StateExpectation expected, StateTarget target, SequenceOptions? sequence, CancellationToken cancellationToken)
        {
            if (Target is not { } gated || gated.State != target.State)
            {
                return await inner.RunAsync(group, expected, target, sequence, cancellationToken);
            }

            Attempts++;
            (await gated.Kit.Scripts.TransitAsync(gated.Kit.StateKey, expected, target)).Should().Be(MoveScripts.Written);
            return Missed();
        }

        public Task<TransitionResult> AbandonAsync(string group, bool advertAcknowledges, long updatedAt, SequenceOptions? sequence, CancellationToken cancellationToken) =>
            inner.AbandonAsync(group, advertAcknowledges, updatedAt, sequence, cancellationToken);

        public Task<TransitionResult> ResumeAsync(string group, SequenceOptions? sequence, CancellationToken cancellationToken) =>
            Target is not null && Attempts++ < Misses ? Task.FromResult(Missed()) : inner.ResumeAsync(group, sequence, cancellationToken);

        private TransitionResult Missed()
        {
            OnMiss?.Invoke();
            return new TransitionResult(TransitionOutcome.BarrierStuck, Detail: "evidence", NeedsGateEvidence: NeedsGateEvidence) { RetriesAtOnce = RetriesAtOnce };
        }
    }
}
