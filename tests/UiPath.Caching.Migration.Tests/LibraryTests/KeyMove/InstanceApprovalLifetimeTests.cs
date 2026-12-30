using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// An approval that runs out while the step it authorized commits.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceApprovalLifetimeTests(TwoServerFixture fixture)
{
    private static readonly TimeSpan Life = TimeSpan.FromSeconds(6);

    // Past the clock regression bound, so the state write is refused, and still above zero, so the checks before it pass.
    private static readonly TimeSpan Left = TimeSpan.FromSeconds(1);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(KeyMoveStates.Off, KeyMoveStates.Preparing, 0, 2)]
    [InlineData(KeyMoveStates.Off, KeyMoveStates.Preparing, 0, 3)]
    [InlineData(KeyMoveStates.Preparing, KeyMoveStates.Switching, 0, 2)]
    [InlineData(KeyMoveStates.Preparing, KeyMoveStates.Switching, 0, 3)]
    [InlineData(KeyMoveStates.Preparing, KeyMoveStates.Copying, 1, 2)]
    [InlineData(KeyMoveStates.Preparing, KeyMoveStates.Copying, 1, 3)]
    public async Task An_approval_that_runs_out_after_the_control_commits_is_renewed_once_for_the_state(string from, string to, int population, int bound)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (prior, target) = await SeedAsync(kit, from, to, population);
        var checks = new List<string>();

        var result = await RunAsync(kit, prior, target, bound, Spending(kit), (pending, approval) =>
        {
            checks.Add(pending.Id);
            pending.HasBegunCommit.Should().BeTrue("the gate is told that nothing can call the step off");
            return new InstanceGateDecision([], approval);
        });

        result.Outcome.Should().Be(TransitionOutcome.Completed, result.Detail ?? string.Empty);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.Id == target.Id && state.Durable);
        checks.Should().Equal(target.Id);
    }

    [Theory]
    [InlineData(new[] { "stale:n2" }, false)]
    [InlineData(new[] { InstanceInventoryCache.Pending }, true)]
    [InlineData(new[] { InstanceMoveGates.EvidenceExpired }, true)]
    [InlineData(new[] { InstanceInventoryCache.Pending, InstanceMoveGates.EvidenceExpired }, true)]
    [InlineData(new[] { InstanceInventoryCache.Pending, "stale:n2" }, false)]
    [InlineData(new[] { InstanceMoveGates.EvidenceExpired, "stale:n2" }, false)]
    public async Task A_renewal_the_gate_refuses_leaves_the_state_pending_and_is_not_asked_again(string[] reasons, bool retriesAtOnce)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (prior, target) = await SeedAsync(kit, KeyMoveStates.Off, KeyMoveStates.Preparing, 0);
        var checks = 0;

        var result = await RunAsync(kit, prior, target, 3, Spending(kit), (_, _) =>
        {
            checks++;
            return new InstanceGateDecision([.. reasons.Select(reason => new GateFailure("instance.gate", reason))]);
        });

        result.Should().Match<TransitionResult>(refused => refused.Outcome == TransitionOutcome.BarrierStuck && refused.NeedsGateEvidence);
        result.RetriesAtOnce.Should().Be(retriesAtOnce, "a scan ends by itself, and evidence that ran out is read again");
        result.Detail.Should().ContainAll(reasons);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.Id == target.Id && !state.Durable);
        checks.Should().Be(1);
    }

    [Fact]
    public async Task A_claim_that_is_not_open_stops_the_step_and_is_not_asked_again_at_once()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (prior, target) = await SeedAsync(kit, KeyMoveStates.Off, KeyMoveStates.Preparing, 0);
        var approval = await ApproveAsync(kit, prior, target, 3) with { ReadOpenClaims = _ => Task.FromResult(false) };

        var result = await kit.Sequence.RunAsync(kit.Group, StateExpectation.Holding(prior.Ep, prior.Id, 1), target, new SequenceOptions { GateApproval = approval }, Ct);

        result.Should().Match<TransitionResult>(refused => refused.Outcome == TransitionOutcome.BarrierStuck && refused.NeedsGateEvidence && !refused.RetriesAtOnce);
    }

    [Theory]
    [InlineData(2, false)]
    [InlineData(2, true)]
    [InlineData(3, false)]
    [InlineData(3, true)]
    public async Task An_approval_too_short_for_the_commit_stops_before_the_marker_and_the_step_can_still_be_abandoned(int bound, bool gateAnswersShort)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (prior, target) = await SeedAsync(kit, KeyMoveStates.Off, KeyMoveStates.Preparing, 0);
        var spend = Life - TimeSpan.FromSeconds(bound) - (InstanceTransitionSequence.CommitReserve / 2);
        var options = new SequenceOptions(BeforeCommit: _ =>
        {
            kit.Time.Advance(spend);
            return Task.FromResult<TransitionResult?>(null);
        });

        var result = await RunAsync(kit, prior, target, bound, options, gateAnswersShort ? (_, approval) => new InstanceGateDecision([], approval with { ExpiresAt = kit.Time.GetUtcNow().AddSeconds(bound) }) : null);

        result.Should().Match<TransitionResult>(refused => refused.Outcome == TransitionOutcome.BarrierStuck && refused.NeedsGateEvidence && refused.RetriesAtOnce);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.Id == target.Id && !state.Durable && !state.HasBegunCommit);

        var abandoned = await kit.Sequence.AbandonAsync(kit.Group, advertAcknowledges: false, updatedAt: 5, null, Ct);

        abandoned.Outcome.Should().Be(TransitionOutcome.Completed, abandoned.Detail ?? string.Empty);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.State == prior.State && state.Durable);
    }

    [Theory]
    [InlineData(2, false)]
    [InlineData(3, false)]
    [InlineData(2, true)]
    [InlineData(3, true)]
    public async Task Reads_that_take_the_reserve_stop_the_step_before_the_marker_and_it_can_still_be_abandoned(int bound, bool timeRead)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (prior, target) = await SeedAsync(kit, KeyMoveStates.Off, KeyMoveStates.Preparing, 0);
        var approval = await ApproveAsync(kit, prior, target, bound);
        var hooked = false;
        var claimsRead = false;
        void Spend() => kit.Time.Advance(approval.Remaining() - TimeSpan.FromSeconds(bound) - (InstanceTransitionSequence.CommitReserve / 2));
        kit.FailTime = side =>
        {
            if (timeRead && claimsRead && side == RecordSide.Dst)
            {
                Spend();
            }

            return false;
        };
        var options = new SequenceOptions(BeforeCommit: _ =>
        {
            hooked = true;
            return Task.FromResult<TransitionResult?>(null);
        })
        {
            GateApproval = approval with
            {
                ReadOpenClaims = _ =>
                {
                    claimsRead = hooked;
                    if (hooked && !timeRead)
                    {
                        Spend();
                    }

                    return Task.FromResult(true);
                },
            },
        };

        var result = await kit.Sequence.RunAsync(kit.Group, StateExpectation.Holding(prior.Ep, prior.Id, 1), target, options, Ct);

        result.Should().Match<TransitionResult>(refused => refused.Outcome == TransitionOutcome.BarrierStuck && refused.NeedsGateEvidence && refused.RetriesAtOnce);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.Id == target.Id && !state.Durable && !state.HasBegunCommit);
        (await kit.Sequence.AbandonAsync(kit.Group, advertAcknowledges: false, updatedAt: 5, null, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
    }

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task An_approval_too_short_for_the_commit_is_renewed_before_the_marker(int bound)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (prior, target) = await SeedAsync(kit, KeyMoveStates.Off, KeyMoveStates.Preparing, 0);
        var spent = false;
        var begun = new List<bool>();
        var options = new SequenceOptions(BeforeCommit: _ =>
        {
            if (!spent)
            {
                spent = true;
                kit.Time.Advance(Life - TimeSpan.FromSeconds(bound) - (InstanceTransitionSequence.CommitReserve / 2));
            }

            return Task.FromResult<TransitionResult?>(null);
        });

        var result = await RunAsync(kit, prior, target, bound, options, (pending, approval) =>
        {
            begun.Add(pending.HasBegunCommit);
            return new InstanceGateDecision([], approval);
        });

        result.Outcome.Should().Be(TransitionOutcome.Completed, result.Detail ?? string.Empty);
        begun.Should().Equal(false);
    }

    [Fact]
    public async Task A_resume_whose_state_lost_its_marker_tells_the_gate_of_the_committed_control_records()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (prior, target) = await SeedAsync(kit, KeyMoveStates.Off, KeyMoveStates.Preparing, 0);
        var stopped = await RunAsync(kit, prior, target, 3, new SequenceOptions(BeforeDurable: _ => Task.FromResult<TransitionResult?>(new(TransitionOutcome.BarrierStuck))), null);
        stopped.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        await kit.RawDst.HashDeleteAsync(kit.StateKey, StateFields.CommitBegun);
        var begun = new List<bool>();

        var recovery = Gated(kit, new SequenceOptions(), 3, (pending, approval) =>
        {
            begun.Add(pending.HasBegunCommit);
            return new InstanceGateDecision([], approval);
        });

        var result = await kit.Sequence.ResumeAsync(kit.Group, recovery, Ct);

        result.Outcome.Should().Be(TransitionOutcome.Completed, result.Detail ?? string.Empty);
        begun.Should().Equal(true);
    }

    // The first look before the state write finds the approval past its bound.
    private static SequenceOptions Spending(TwoServerKit kit)
    {
        var spent = false;
        return new SequenceOptions(BeforeDurable: _ =>
        {
            if (!spent)
            {
                spent = true;
                kit.Time.Advance(Life - Left);
            }

            return Task.FromResult<TransitionResult?>(null);
        });
    }

    private static async Task<(StateRecord Prior, StateTarget Target)> SeedAsync(TwoServerKit kit, string from, string to, int population)
    {
        var prior = await kit.SeedAsync();
        if (from != KeyMoveStates.Off)
        {
            var prepared = await kit.RunAsync(prior, TwoServerKit.Target(prior, from));
            prepared.Outcome.Should().Be(TransitionOutcome.Completed, prepared.Detail ?? string.Empty);
            prior = (await kit.ReadStateAsync())!;
        }

        return (prior, TwoServerKit.Target(prior, to) with { NPop = population });
    }

    private static async Task<InstanceGateApproval> ApproveAsync(TwoServerKit kit, StateRecord prior, StateTarget target, int bound)
    {
        var generations = (await ((IGenerationSource)kit.Generations).ReadPairAsync(Ct))!.Value;
        return InstanceGateApproval.ForTarget(kit.Group, prior, target, generations, kit.Time.GetUtcNow() + Life, kit.Time, TimeSpan.FromSeconds(bound)) with { ReadOpenClaims = _ => Task.FromResult(true) };
    }

    private static async Task<TransitionResult> RunAsync(
        TwoServerKit kit, StateRecord prior, StateTarget target, int bound, SequenceOptions options, Func<StateRecord, InstanceGateApproval, InstanceGateDecision>? recheck)
    {
        var approval = await ApproveAsync(kit, prior, target, bound);
        var sequence = (recheck is null ? options : Gated(kit, options, bound, recheck)) with { GateApproval = approval };
        return await kit.Sequence.RunAsync(kit.Group, StateExpectation.Holding(prior.Ep, prior.Id, 1), target, sequence, Ct);
    }

    private static SequenceOptions Gated(TwoServerKit kit, SequenceOptions options, int bound, Func<StateRecord, InstanceGateApproval, InstanceGateDecision> recheck) => options with
    {
        RecheckInstanceGate = async (group, pending, ct) =>
        {
            var generations = (await ((IGenerationSource)kit.Generations).ReadPairAsync(ct))!.Value;
            return recheck(pending, InstanceGateApproval.ForPending(group, pending, generations, kit.Time.GetUtcNow() + Life, kit.Time, TimeSpan.FromSeconds(bound)) with { ReadOpenClaims = _ => Task.FromResult(true) });
        },
    };
}
