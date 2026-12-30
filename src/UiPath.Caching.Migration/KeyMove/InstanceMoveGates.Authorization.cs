namespace UiPath.Caching.Migration.KeyMove;

internal static partial class InstanceMoveGates
{
    private const string OwnEntryMissing = "own_entry_missing";
    private const string ScopeMismatch = "gate_scope_mismatch";
    private const string EvidenceExpired = "gate_evidence_expired";
    private const string CanaryUnbound = "missing_or_unbound_canary_evidence";
    private const string CanaryExpired = "canary_evidence_expired";

    /// <summary>Installs the live gate readers a leader uses when it inherits a pending transition.</summary>
    public static SequenceOptions WithRecovery(SequenceOptions sequence, InstanceMoveGateInput input, StageDriverOptions options) =>
        sequence with { RecheckInstanceGate = (group, pending, ct) => BeforeResumeAsync(input, options, group, pending, ct) };

    private static Task<InstanceGateDecision> BeforeResumeAsync(
        InstanceMoveGateInput input, StageDriverOptions options, string group, StateRecord pending, CancellationToken cancellationToken)
    {
        if (group != input.Start.Group || pending is not { Durable: false, HoldAuto.Length: 0, HoldOp.Length: 0 } ||
            InstanceGateApproval.PreviousState(pending) is not { } prior || !InstanceGateApproval.PreviousEpochMatches(pending, prior))
        {
            return Task.FromResult(InvalidTransition());
        }

        // Adverts may still refer to the committed predecessor while TRANSIT is pending.
        var evidence = input with { Start = input.Start with { State = prior } };
        var window = new GateWindow(Pending: pending, Clock: input.Time);
        return InstanceGateApproval.Transition(pending.Prev, pending.State, pending.Direction, pending.NPop) switch
        {
            "X1" => StartAsync(evidence, options, window, cancellationToken),
            "X2" => SwitchAsync(evidence, options, window, cancellationToken),
            "X3" or "X3o" => CopyAsync(evidence, options, window, cancellationToken),
            "X5" => CloseAsync(evidence, options, window, cancellationToken),
            _ => Task.FromResult(InvalidTransition()),
        };
    }

    private static bool HasNoOrigin(InstanceMoveGateInput input) =>
        input.Start.Facts.HasNoOrigin(input.Start.Group, input.Start.State.CacheIds);

    private static InstanceGateDecision InvalidTransition() => new([new GateFailure(GenerationGate, ScopeMismatch)]);

    private static InstanceGateDecision Decide(
        InstanceMoveGateInput input, StageDriverOptions options, GateWindow window, GenerationPair? generations, List<GateFailure> failures, string transition) =>
        Authorize(input, options, window, generations, failures, transition) with { Leftovers = window.Leftovers };

    private static InstanceGateDecision Authorize(
        InstanceMoveGateInput input, StageDriverOptions options, GateWindow window, GenerationPair? generations, List<GateFailure> failures, string transition)
    {
        if (failures.Count != 0 || !window.AuthorizesTransition || generations is not { } pair)
        {
            return new InstanceGateDecision(failures);
        }

        var wall = input.Time.GetUtcNow();
        var now = window.Now(input.Time);
        window.Include(now + options.AdvertFresh);

        // The approval derives its lifetime from the wall clock, so the expiry moves by the wall clock's lag.
        var expiresAt = window.ExpiresAt - (now - wall);
        var clockRegressionBound = input.DestinationClockRegressionBound!.Value;
        if (expiresAt - wall <= clockRegressionBound)
        {
            return new InstanceGateDecision([new GateFailure(GenerationGate, EvidenceExpired)]);
        }

        var prior = input.Start.State;
        var allowed = AllowedBinding(input, window, transition);
        if (window.Pending is { } pending)
        {
            return Approved(input, InstanceGateApproval.ForPending(input.Start.Group, pending, pair, expiresAt, input.Time, clockRegressionBound, allowed));
        }

        return window.Target is { } target && prior is { Durable: true, HoldAuto.Length: 0, HoldOp.Length: 0 } &&
            InstanceGateApproval.Transition(target.Prev, target.State, target.Direction, target.NPop) == transition && target.Ep - 1 == prior.Ep &&
            target.Prev == StateRecord.FormatPrev(prior.State, prior.Direction, prior.NPop, prior.Ep, prior.Id)
            ? Approved(input, InstanceGateApproval.ForTarget(input.Start.Group, prior, target, pair, expiresAt, input.Time, clockRegressionBound, allowed) with { Replicas = window.Replicas })
            : InvalidTransition();
    }

    // The write the approval allows is bound to the record's checksum, which is fixed for the move's life: the read one for a started move, the one the start is about to write for a fresh start.
    private static (RedisKey Key, string Sum)? AllowedBinding(InstanceMoveGateInput input, GateWindow window, string transition)
    {
        if (window.Allowed is { } read)
        {
            return (read.RecordKey, read.Sum);
        }

        return transition == "X1" && window.Target is { } target && input.AllowedRecords is { } records && input.ApprovedAllowedKeys is { } approved
            ? (records.Key(input.Start.Group), InstanceAllowedKeys.Checksum(target.MoveId ?? target.Ep, approved.Source, approved.Destination))
            : null;
    }

    private static InstanceGateDecision Approved(InstanceMoveGateInput input, InstanceGateApproval approval) =>
        new([], approval with { ReadOpenClaims = ct => ReadExactOpenClaimsAsync(input, approval.Group, approval.Claim, ct) });

    private static async Task<bool> ReadExactOpenClaimsAsync(InstanceMoveGateInput input, string group, string token, CancellationToken cancellationToken)
    {
        try
        {
            var (source, destination) = await ReadClaimsAsync(input, cancellationToken).ConfigureAwait(false);
            return HasExactOpenClaims(source, destination, group, token);
        }
        catch (Exception ex) when (ex is RedisException or RedisCommandException or InvalidOperationException or TimeoutException or IOException)
        {
            return false;
        }
    }

    private static Task<bool> CheckAuthoritativeStateAsync(InstanceMoveGateInput input, GateWindow window, List<GateFailure> failures, CancellationToken cancellationToken)
    {
        return ReadAsync(KeyMoveGateIds.StartNodeList, InspectAsync, failures, "dst");

        async Task InspectAsync()
        {
            var expected = window.Pending ?? input.Start.State;
            var stored = await input.Destination.ReadState(input.Start.Group, cancellationToken).ConfigureAwait(false);
            if (!MatchesObservedState(expected, stored))
            {
                failures.Add(new GateFailure(KeyMoveGateIds.StartNodeList, "dst:state_identity_changed"));
            }
        }
    }

    private static bool MatchesObservedState(StateRecord expected, StateRecord? observed) =>
        observed is not null && expected.HoldAuto == observed.HoldAuto && expected.HoldOp == observed.HoldOp && expected.Identity == observed.Identity &&
        expected.State == observed.State && expected.Direction == observed.Direction && expected.Durable == observed.Durable &&
        expected.NPop == observed.NPop && expected.MoveId == observed.MoveId && expected.Claim == observed.Claim &&
        expected.Prev == observed.Prev && expected.CacheSet == observed.CacheSet;

    private static bool SameCloseFields(StateRecord expected, StateRecord observed) =>
        expected.Field(StateFields.CopiedAt) == observed.Field(StateFields.CopiedAt) && expected.Field(StateFields.CanaryAt) == observed.Field(StateFields.CanaryAt) &&
        (expected.Residue is null ? observed.Residue is null : observed.Residue is not null && expected.Residue.Count == observed.Residue.Count &&
            expected.Residue.All(entry => observed.Residue.TryGetValue(entry.Key, out var count) && count == entry.Value));

    private static async Task CheckCloseEvidenceAsync(
        InstanceMoveGateInput input, StageDriverOptions options, GenerationPair generations, InstanceInventory inventory, GateWindow window, List<GateFailure> failures, CancellationToken cancellationToken)
    {
        window.IncludeClaimRead(input.Time, options);
        await CheckExclusivityAsync(input, inventory, null, input.Start.State.Claim, failures, cancellationToken, requireOwn: true).ConfigureAwait(false);
        var canary = await ReadCloseCanaryAsync(input, options, window, generations, failures, cancellationToken).ConfigureAwait(false);
        if (canary is null)
        {
            return;
        }

        var (src, dst) = await ReadViewsAsync(input, failures, cancellationToken).ConfigureAwait(false);
        var stored = dst?.View.State;
        var expected = window.Pending ?? input.Start.State;
        if (stored is null || !MatchesObservedState(expected, stored) || !SameCloseFields(expected, stored))
        {
            failures.Add(new GateFailure(KeyMoveGateIds.StartNodeList, "dst:state_identity_changed"));
            return;
        }

        // A pending hash keeps the predecessor's drain fields.
        var prior = window.Pending is null ? stored : InstanceGateApproval.PreviousState(stored)!;
        CheckCloseResidue(input, prior, inventory, window, failures);
        if (failures.Count != 0)
        {
            return;
        }

        input = input with { Start = input.Start with { State = prior } };
        var completed = window.Captured(canary.CompletedAt, canary.CompletedTimestamp, input.Time);
        window.Include(completed + options.AdvertFresh);

        var now = input.Time.GetUtcNow();
        await CheckCloseFleetAsync(input, options, src, stored, RecordSide.Src, now, canary.Report, window, failures).ConfigureAwait(false);
        await CheckCloseFleetAsync(input, options, dst, stored, RecordSide.Dst, now, canary.Report, window, failures).ConfigureAwait(false);
        var srcSide = await ReadStartSideAsync(input.Source, RecordSide.Src, input.Caches, token => WritesWaitAsync(input, RecordSide.Src, token), failures, cancellationToken).ConfigureAwait(false);
        var dstSide = await ReadStartSideAsync(input.Destination, RecordSide.Dst, input.Caches, token => WritesWaitAsync(input, RecordSide.Dst, token), failures, cancellationToken).ConfigureAwait(false);
        now = input.Time.GetUtcNow();
        CheckReadingAge(srcSide.Preflight, input.Source, RecordSide.Src, now, failures);
        CheckReadingAge(dstSide.Preflight, input.Destination, RecordSide.Dst, now, failures);
        CheckDurability(input, options, srcSide, dstSide, generations, now, failures);
        window.Include(options, srcSide, dstSide);

    }

    private static async Task<InstanceCanaryEvidence?> ReadCloseCanaryAsync(
        InstanceMoveGateInput input, StageDriverOptions options, GateWindow window, GenerationPair generations, List<GateFailure> failures, CancellationToken cancellationToken)
    {
        var canary = input.ReadCanary is { } read
            ? await ReadAsync(KeyMoveGateIds.CloseCanary, () => read(input.Start.Group, input.Start.State, cancellationToken), failures).ConfigureAwait(false)
            : null;
        if (canary is null || canary.Group != input.Start.Group || canary.StateIdentity != input.Start.State.Identity || !canary.Report.Passed || canary.Generations != generations ||
            window.Allowed?.Signature != canary.AllowedSignature)
        {
            failures.Add(new GateFailure(KeyMoveGateIds.CloseCanary, CanaryUnbound));
            return null;
        }

        var now = input.Time.GetUtcNow();
        var age = input.Time.GetElapsedTime(canary.CompletedTimestamp);
        if (canary.CompletedAt > now || age < TimeSpan.Zero || now - canary.CompletedAt >= options.AdvertFresh || age >= options.AdvertFresh)
        {
            failures.Add(new GateFailure(KeyMoveGateIds.CloseCanary, CanaryExpired));
            return null;
        }

        return canary;
    }

    private static async Task CheckCloseFleetAsync(
        InstanceMoveGateInput input, StageDriverOptions options, ViewReading? sample, StateRecord stored, RecordSide side, DateTimeOffset now, DrainReport drain, GateWindow window, List<GateFailure> failures)
    {
        if (CurrentView(input, options, sample, stored, side, now, window, failures) is not { } current)
        {
            return;
        }

        var label = SideCapabilities.Label(side);
        var bound = current with { Drain = () => Task.FromResult<DrainReport?>(drain) };
        await ReadAsync(KeyMoveGateIds.CloseNodeReadiness, CheckFleetAsync, failures, label).ConfigureAwait(false);

        async Task CheckFleetAsync()
        {
            // The label goes ahead of every reason here, so the node list reason is not given the side as well.
            failures.AddRange((await CloseGates.CheapAsync(bound, options, window.Pending).ConfigureAwait(false))
                .Concat(CloseGates.UncopiedCacheFailures(bound.Fresh, bound.Group, bound.State.CacheIds))
                .Select(failure => failure with { Reason = $"{label}:{failure.Reason}" }));
            if (window.NeedsFlag && current.Fresh.Any(advert => advert.FlagOf(current.Group) is not >= 5))
            {
                failures.Add(new GateFailure(KeyMoveGateIds.CloseViews, $"{label}:views_not_confirmed"));
            }
        }
    }

    private sealed record GateWindow(StateTarget? Target = null, StateRecord? Pending = null, TimeProvider? Clock = null)
    {
        public bool AuthorizesTransition => Target is not null || Pending is not null;

        /// <summary>Whether the stage flag still decides: a transition past its commit marker can only complete, whatever the flag asks for by then.</summary>
        public bool NeedsFlag => AuthorizesTransition && Pending?.HasBegunCommit != true;

        /// <summary>The allowed keys of the move's record, read once at the head of the gate; null for a fresh start, which has none.</summary>
        public InstanceAllowedKeys? Allowed { get; set; }

        /// <summary>The replica modes a start would store; null until both sides were judged.</summary>
        public (ReplicaModeChange Source, ReplicaModeChange Destination)? Replicas { get; set; }

        /// <summary>The leftover in-place keys the gate's source inventory found, against the cap; null until an inventory is read.</summary>
        public InstanceLeftoverReport? Leftovers { get; set; }

        public DateTimeOffset StartedAt { get; } = Clock?.GetUtcNow() ?? default;

        public long StartedTimestamp { get; } = Clock?.GetTimestamp() ?? 0;

        public DateTimeOffset ExpiresAt { get; private set; } = DateTimeOffset.MaxValue;

        /// <summary>A capture's age: the larger of its wall age and its monotonic age.</summary>
        public static TimeSpan Age(DateTimeOffset at, long timestamp, TimeProvider time)
        {
            var wall = time.GetUtcNow() - at;
            var monotonic = time.GetElapsedTime(timestamp);
            return monotonic > wall ? monotonic : wall;
        }

        /// <summary>The later of the wall clock and the gate start plus monotonic elapsed time, so a wall clock step back cannot lengthen an approval.</summary>
        public DateTimeOffset Now(TimeProvider time)
        {
            var wall = time.GetUtcNow();
            if (Clock is null)
            {
                return wall;
            }

            var monotonic = StartedAt + time.GetElapsedTime(StartedTimestamp);
            return monotonic > wall ? monotonic : wall;
        }

        /// <summary>A capture's moment on this gate's clock: the earlier of its wall stamp and the gate's now less its monotonic age.</summary>
        public DateTimeOffset Captured(DateTimeOffset at, long timestamp, TimeProvider time)
        {
            var monotonic = Now(time) - time.GetElapsedTime(timestamp);
            return monotonic < at ? monotonic : at;
        }

        public void Reset()
        {
            ExpiresAt = DateTimeOffset.MaxValue;
            Leftovers = null;
        }

        public void Include(DateTimeOffset deadline)
        {
            if (deadline < ExpiresAt)
            {
                ExpiresAt = deadline;
            }
        }

        public void Include(StageDriverOptions options, StartSideReading src, StartSideReading dst)
        {
            foreach (var side in new[] { src, dst })
            {
                if (side.Wait is { } proof)
                {
                    Include(proof.At + options.AdvertFresh);
                }

                foreach (var sample in side.Preflight?.Primaries ?? [])
                {
                    Include(sample.At + ReadingMaxAge);
                }
            }
        }

        /// <summary>Binds the approval to the freshness of the admission claim and peer reads.</summary>
        public void IncludeClaimRead(TimeProvider time, StageDriverOptions options) => Include(time.GetUtcNow() + options.AdvertFresh);
    }
}
