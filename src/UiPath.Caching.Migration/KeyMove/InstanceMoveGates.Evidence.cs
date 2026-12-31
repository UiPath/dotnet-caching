namespace UiPath.Caching.Migration.KeyMove;

internal static partial class InstanceMoveGates
{
    private const string GenerationGate = "instance.generation";
    private const string DurabilityGate = InstanceCapabilityGates.BroadcastDurabilityGate;
    private const string DrainGate = "instance.drain_readiness";

    private static void CheckInventoryGeneration(InstanceInventory inventory, ServerGeneration expected, string side, List<GateFailure> failures)
    {
        if (inventory.Generation != expected)
        {
            failures.Add(new GateFailure(GenerationGate, $"{side}:inventory_generation_mismatch"));
        }
    }

    private static async Task<GenerationPair?> ReadGenerationsAsync(InstanceMoveGateInput input, List<GateFailure> failures, CancellationToken cancellationToken, bool sourceLast = false)
    {
        var first = await ReadSideAsync(sourceLast ? input.Destination : input.Source, sourceLast ? "dst" : "src").ConfigureAwait(false);
        var second = await ReadSideAsync(sourceLast ? input.Source : input.Destination, sourceLast ? "src" : "dst").ConfigureAwait(false);
        if (first is not { } left || second is not { } right)
        {
            return null;
        }

        return sourceLast ? new GenerationPair(right, left) : new GenerationPair(left, right);

        Task<ServerGeneration?> ReadSideAsync(InstanceMoveGateSide side, string label) =>
            ReadAsync(GenerationGate, () => ReadGenerationAsync(side, cancellationToken), failures, label);
    }

    private static async Task<ServerGeneration?> ReadGenerationAsync(InstanceMoveGateSide side, CancellationToken cancellationToken)
    {
        if (side.ReadGeneration is { } read && await read(cancellationToken).ConfigureAwait(false) is { } generation)
        {
            return generation;
        }

        throw new InstanceEvidenceException("generation_unavailable");
    }

    private static async Task<bool> SameGenerationsAsync(InstanceMoveGateInput input, GenerationPair expected, List<GateFailure> failures, CancellationToken cancellationToken)
    {
        var observed = await ReadGenerationsAsync(input, failures, cancellationToken, sourceLast: true).ConfigureAwait(false);
        if (observed is not { } pair)
        {
            return false;
        }

        if (pair.Src != expected.Src)
        {
            failures.Add(new GateFailure(GenerationGate, "src:generation_changed"));
        }

        if (pair.Dst != expected.Dst)
        {
            failures.Add(new GateFailure(GenerationGate, "dst:generation_changed"));
        }

        return pair == expected;
    }

    private static async Task<(ViewReading? Src, ViewReading? Dst)> ReadViewsAsync(InstanceMoveGateInput input, List<GateFailure> failures, CancellationToken cancellationToken)
    {
        var src = await ReadViewAsync(input, input.Source, "src", failures, cancellationToken).ConfigureAwait(false);
        var dst = await ReadViewAsync(input, input.Destination, "dst", failures, cancellationToken).ConfigureAwait(false);
        return (src, dst);
    }

    private static Task<ViewReading?> ReadViewAsync(InstanceMoveGateInput input, InstanceMoveGateSide side, string label, List<GateFailure> failures, CancellationToken cancellationToken)
    {
        return ReadAsync(KeyMoveGateIds.StartNodeList, CaptureAsync, failures, label);

        async Task<ViewReading> CaptureAsync()
        {
            var read = side.ReadView ?? throw new InstanceEvidenceException("fleet_reader_unavailable");
            var sampled = input.Time.GetUtcNow();
            var timestamp = input.Time.GetTimestamp();
            var view = await read(input.Start.Group, cancellationToken).ConfigureAwait(false);
            return new ViewReading(view, sampled, timestamp);
        }
    }

    private static StepInput? CurrentView(InstanceMoveGateInput input, StageDriverOptions options, ViewReading? sample, StateRecord? authoritative, RecordSide role, DateTimeOffset now, GateWindow window, List<GateFailure> failures)
    {
        if (sample is null)
        {
            return null;
        }

        var start = input.Start;
        var label = SideCapabilities.Label(role);
        if (!MatchesObservedState(window.Pending ?? start.State, authoritative) || (window.Pending is null && !SameCloseFields(start.State, authoritative!)))
        {
            failures.Add(new GateFailure(KeyMoveGateIds.StartNodeList, $"{label}:state_identity_changed"));
            return null;
        }

        var elapsed = GateWindow.Age(sample.At, sample.Timestamp, input.Time);
        if (elapsed < TimeSpan.Zero || sample.View.Adverts.Any(node => node.Age < TimeSpan.Zero || node.Age > options.AdvertFresh - elapsed))
        {
            failures.Add(new GateFailure(KeyMoveGateIds.StartNodeList, $"{label}:stale_evidence"));
            return null;
        }

        foreach (var advert in sample.View.Adverts)
        {
            window.Include(window.Captured(sample.At, sample.Timestamp, input.Time) + (options.AdvertFresh - advert.Age));
        }

        var nodes = sample.View.Adverts.Select(node => node with { Age = node.Age + elapsed }).ToArray();
        var known = start.Advertised.Select(node => node.Node).ToHashSet(StringComparer.Ordinal);
        var same = nodes.Length == known.Count && known.SetEquals(nodes.Select(node => node.Node));
        var stable = same ? sample.View.StableFor : TimeSpan.Zero;
        var flag = SameFlags(start.Fresh, nodes, start.Group) ? sample.View.Flag ?? FlagVerdict.None : FlagVerdict.None;
        // The source's view is compared with the destination the planner read, and the destination's with its own earlier read.
        return start with { Advertised = nodes, Fresh = nodes, ViewStable = stable, Now = now, Flag = flag, ViewDiffers = same ? null : Disagreement(role) };
    }

    private static string Disagreement(RecordSide role) => role == RecordSide.Src ? "differs_from_dst" : "changed_since_read";

    // A changed or missing flag across the captures discards confirmation from this read.
    private static bool SameFlags(IReadOnlyList<NodeAdvert> before, NodeAdvert[] now, string group) =>
        before.Count == now.Length && now.All(node => node.FlagOf(group) is { } flag && before.FirstOrDefault(previous => previous.Node == node.Node)?.FlagOf(group) == flag);

    // The lease of a leader does not depend on its entry, so it could start a move no other process can tell it leads. Its next refresh writes the entry again.
    // A pending start is past that: its state is there to be read, and the group refuses writes until a leader completes it.
    private static void CheckOwnEntry(InstanceMoveGateInput input, StepInput current, string label, GateWindow window, List<GateFailure> failures)
    {
        if (window.Pending is null && input.OwnNode is { } own && current.Advertised.All(node => node.Node != own))
        {
            failures.Add(new GateFailure(KeyMoveGateIds.StartNodeList, $"{label}:{OwnEntryMissing}"));
        }
    }

    private static void CheckStartView(InstanceMoveGateInput input, StageDriverOptions options, ViewReading? sample, StateRecord? authoritative, RecordSide role, DateTimeOffset now, GateWindow window, List<GateFailure> failures)
    {
        if (CurrentView(input, options, sample, authoritative, role, now, window, failures) is { } current)
        {
            var label = SideCapabilities.Label(role);
            failures.AddRange(StartGates.Readiness(current, options, sidesOnInstances: true, side: label));
            CheckOwnEntry(input, current, label, window, failures);

            // The views are read after the inventories and a fresh node may have joined or restarted since the first look, so the caps are compared here as well, whichever side shows the difference.
            if (input.CompareLeftoverCaps && window.Pending is null && InstanceGateInputs.LeftoverFleetRefusalOf(input.Settings, current.Fresh) is { } disagreement && !failures.Contains(disagreement))
            {
                failures.Add(disagreement);
            }

            foreach (var advert in current.Advertised.Where(node => node.SnapshotSeconds.HasValue))
            {
                window.Include(now + (current.StaleAfter - advert.Age - TimeSpan.FromSeconds(advert.SnapshotSeconds!.Value)));
            }

            failures.AddRange(OlderNodeWrites(input.Caches, current.Fresh).Except(failures).ToArray());
            failures.AddRange(InstanceCapabilityGates.NodesWithoutScripts(input, current.Advertised).Except(failures).ToArray());
            CheckRegistration(input with { Start = current }, window.Pending, failures);
            if (window.NeedsFlag && current.Advertised.Any(node => node.FlagOf(current.Group) is not >= 3))
            {
                failures.Add(new GateFailure(OffGate, $"{label}:missing_start_flag"));
            }
        }
    }

    private static void CheckCopyView(InstanceMoveGateInput input, StageDriverOptions options, ViewReading? sample, StateRecord? authoritative, RecordSide role, DateTimeOffset now, CopyReadiness readiness, GateWindow window, List<GateFailure> failures, bool requireStableAck = true)
    {
        if (CurrentView(input, options, sample, authoritative, role, now, window, failures) is not { } current)
        {
            return;
        }

        var group = current.Group;
        var state = current.State;

        // Only the step out of preparing waits: a rollback is still cheap there, and a wait in switching would keep the no-origin writes closed on every node.
        if (window.Pending is null && state.State == KeyMoveStates.Preparing)
        {
            failures.AddRange(OlderNodeWrites(input.Caches, current.Fresh).Except(failures).ToArray());
        }

        var reason = StartGates.NodeListReason(current.Advertised, current.ViewStable, options, differs: current.ViewDiffers);
        if (reason is not null || current.Advertised.Any(node => node.Bypasses || readiness.Drain && !HasBoundTokens(node)))
        {
            failures.Add(new GateFailure(DrainGate, $"{SideCapabilities.Label(role)}:{reason ?? "missing_set_or_stream_readiness"}"));
        }

        if (window.AuthorizesTransition)
        {
            CheckCopyAuthorization(current, options, window, role, failures, requireStableAck);
        }

        bool HasBoundTokens(NodeAdvert node) =>
            HasTokens(node, state) || (window.Pending is { } pending && HasTokens(node, pending));

        bool HasTokens(NodeAdvert node, StateRecord identity) =>
            node.Has(InstanceMoveRegistrationEvidence.ReadsBoth(group, identity)) &&
            (role != RecordSide.Dst || !readiness.Streams || node.Has(InstanceMoveRegistrationEvidence.ReceivingGroupsReady(group, identity)));
    }

    private static void CheckCopyAuthorization(StepInput current, StageDriverOptions options, GateWindow window, RecordSide role, List<GateFailure> failures, bool requireStableAck)
    {
        if (requireStableAck && current.State.State == KeyMoveStates.Preparing && current.ViewStable < options.AckStableWindow)
        {
            failures.Add(new GateFailure(DrainGate, $"{SideCapabilities.Label(role)}:ack_stable"));
        }

        var group = current.Group;
        var state = current.State;
        if (current.Advertised.Any(node =>
            (window.NeedsFlag && node.FlagOf(group) is not >= 3) || (!node.Acknowledges(group, state) && !node.Follows(group, window.Pending))))
        {
            failures.Add(new GateFailure(DrainGate, $"{SideCapabilities.Label(role)}:missing_copy_flag_or_acknowledgement"));
        }

    }

    // A resumed start judges no mode, so its modes must still allow what the caches need now: a redeploy may have made one durable.
    // Up to the commit marker the approved ones decide: the check under the open claim raises a stored mode to them, and a late swap can still lower it before.
    private static async Task CheckStoredModesAsync(InstanceMoveGateInput input, StateRecord pending, List<GateFailure> failures, CancellationToken cancellationToken)
    {
        var durable = string.Join(',', input.Caches.Where(cache => cache.Durable).Select(cache => cache.Cache));
        if (durable.Length == 0 || input.ReplicaModes is null)
        {
            return;
        }

        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            var label = SideCapabilities.Label(side);
            var before = failures.Count;
            var mode = await ReadAsync(KeyMoveGateIds.InstanceReplicaEvidence, () => ApprovedModeAsync(input, pending, side, cancellationToken), failures, $"{label}:unreadable:mode").ConfigureAwait(false);
            if (failures.Count == before && mode != ReplicaMode.Confirmed)
            {
                failures.Add(new GateFailure(DurabilityGate, $"{label}:wait_or_aof_unavailable:{durable}"));
            }
        }
    }

    // A deploy can make a cache durable after the start stored its modes, and a proof says nothing about what the writes wait for.
    // Only the step out of preparing waits, as for an older node; the close asks for a proof that covers every earlier write.
    private static async Task CheckWritesWaitAsync(InstanceMoveGateInput input, GateWindow window, List<GateFailure> failures, CancellationToken cancellationToken)
    {
        var durable = string.Join(',', input.Caches.Where(cache => cache.Durable).Select(cache => cache.Cache));
        if (durable.Length == 0 || window.Pending is not null || input.Start.State.State != KeyMoveStates.Preparing)
        {
            return;
        }

        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            var label = SideCapabilities.Label(side);
            var before = failures.Count;
            var waits = await ReadAsync(KeyMoveGateIds.InstanceReplicaEvidence, () => WritesWaitAsync(input, side, cancellationToken).AsTask(), failures, $"{label}:unreadable:mode").ConfigureAwait(false);
            var failure = new GateFailure(DurabilityGate, $"{label}:wait_or_aof_unavailable:{durable}");
            if (failures.Count == before && !waits && !failures.Contains(failure))
            {
                failures.Add(failure);
            }
        }
    }

    private static async Task<ReplicaMode?> StoredModeAsync(InstanceMoveGateInput input, RecordSide side, CancellationToken cancellationToken) =>
        input.ReplicaModes is { } modes ? await modes.ReadAsync(side, cancellationToken).ConfigureAwait(false) : null;

    private static Task<ReplicaMode?> ApprovedModeAsync(InstanceMoveGateInput input, StateRecord pending, RecordSide side, CancellationToken cancellationToken)
    {
        if (pending.UncommittedApprovedModes is var (source, destination))
        {
            return Task.FromResult<ReplicaMode?>(side == RecordSide.Src ? source : destination);
        }

        return StoredModeAsync(input, side, cancellationToken);
    }

    // The approved mode decides the replicas of a resumed start, and without one what the writes of this node wait for.
    private static async ValueTask<bool> ResumedConfirmsAsync(InstanceMoveGateInput input, StateRecord pending, RecordSide side, CancellationToken cancellationToken) =>
        pending.UncommittedApprovedModes is null
            ? await WritesWaitAsync(input, side, cancellationToken).ConfigureAwait(false)
            : await ApprovedModeAsync(input, pending, side, cancellationToken).ConfigureAwait(false) != ReplicaMode.Unconfirmed;

    private static async ValueTask<bool> WritesWaitAsync(InstanceMoveGateInput input, RecordSide side, CancellationToken cancellationToken) =>
        input.ReplicaModes is not { } rules || await rules.WaitsAsync(side, cancellationToken).ConfigureAwait(false);

    // Both sides at once: each may wait for its probe, and the approval's lifetime already runs.
    private static async Task<(ReplicaJudgment? Source, ReplicaJudgment? Destination)> CheckReplicasAsync(InstanceMoveGateInput input, GenerationPair generations, List<GateFailure> failures, CancellationToken cancellationToken)
    {
        List<GateFailure> sourceFailures = [];
        List<GateFailure> destinationFailures = [];
        var source = CheckReplicaSideAsync(input, input.Source, RecordSide.Src, generations.Src, sourceFailures, cancellationToken);
        var destination = CheckReplicaSideAsync(input, input.Destination, RecordSide.Dst, generations.Dst, destinationFailures, cancellationToken);
        await Task.WhenAll(source, destination).ConfigureAwait(false);
        failures.AddRange(sourceFailures);
        failures.AddRange(destinationFailures);
        return (await source.ConfigureAwait(false), await destination.ConfigureAwait(false));
    }

    // A reading says either that a replica confirms or that none does; any other one keeps the start waiting.
    private static async Task<ReplicaJudgment?> CheckReplicaSideAsync(InstanceMoveGateInput input, InstanceMoveGateSide side, RecordSide role, ServerGeneration generation, List<GateFailure> failures, CancellationToken cancellationToken)
    {
        var label = SideCapabilities.Label(role);
        var unreadable = $"{label}:unreadable";
        if (await ReadAsync(KeyMoveGateIds.InstanceReplicaEvidence, () => ReadReplicaAsync(side, generation, cancellationToken), failures, unreadable).ConfigureAwait(false) is not { } reading)
        {
            return null;
        }

        if (UnusableReason(reading, generation) is { } why)
        {
            failures.Add(new GateFailure(KeyMoveGateIds.InstanceReplicaEvidence, $"{unreadable}:{why}"));
            return null;
        }

        var judged = reading.WaitConfirmed ? ReplicaMode.Confirmed : ReplicaMode.Unconfirmed;
        var before = failures.Count;
        var stored = await ReadAsync(KeyMoveGateIds.InstanceReplicaEvidence, () => StoredModeAsync(input, role, cancellationToken), failures, $"{unreadable}:mode").ConfigureAwait(false);
        if (failures.Count != before)
        {
            return null;
        }

        if (judged == ReplicaMode.Unconfirmed && stored == ReplicaMode.Confirmed &&
            await ReadAsync(KeyMoveGateIds.InstanceReplicaEvidence, AnotherGroupMovesAsync, failures, $"{unreadable}:claim").ConfigureAwait(false))
        {
            failures.Add(new GateFailure(KeyMoveGateIds.InstanceReplicaEvidence, $"{label}:was_confirmed"));
        }

        return new ReplicaJudgment(new ReplicaModeChange(stored, judged), reading.Proof);

        // The mode belongs to the server, so a move of another group still relies on a confirmed side.
        async Task<bool> AnotherGroupMovesAsync()
        {
            var (source, destination) = await ReadClaimsAsync(input, cancellationToken).ConfigureAwait(false);
            return source.Live.Concat(destination.Live).Any(move => ClaimGrammar.ValidField(move.Key) is { Kind: "im" or "imd" } field && field.Group != input.Start.Group);
        }
    }

    // Adds a side whose control writes wait for a replica while none is proven to answer.
    private static async Task<List<GateFailure>> CheckReplicaAnswersAsync(InstanceMoveGateInput input, InstanceMoveGateSide side, RecordSide role, CancellationToken cancellationToken)
    {
        List<GateFailure> failures = [];
        var label = SideCapabilities.Label(role);
        await ReadAsync(KeyMoveGateIds.InstanceReplicaEvidence, AskAsync, failures, $"{label}:unreadable").ConfigureAwait(false);
        return failures;

        async Task<bool> AskAsync()
        {
            if (!await WritesWaitAsync(input, role, cancellationToken).ConfigureAwait(false))
            {
                return false;
            }

            var generation = (await ReadGenerationAsync(side, cancellationToken).ConfigureAwait(false))!.Value;
            var reading = await ReadReplicaAsync(side, generation, cancellationToken).ConfigureAwait(false);
            if (UnusableReason(reading, generation) is { } why)
            {
                failures.Add(new GateFailure(KeyMoveGateIds.InstanceReplicaEvidence, $"{label}:unreadable:{why}"));
            }
            else if (!reading.WaitConfirmed)
            {
                failures.Add(new GateFailure(KeyMoveGateIds.InstanceReplicaEvidence, $"{label}:no_replica_answers"));
            }

            return true;
        }
    }

    private static async Task<InstanceDurabilityReading> ReadReplicaAsync(InstanceMoveGateSide side, ServerGeneration generation, CancellationToken cancellationToken)
    {
        var read = side.ReadStartWait ?? throw new InstanceEvidenceException("replica_reader_unavailable");
        return await read(generation, cancellationToken).ConfigureAwait(false) ?? throw new InstanceEvidenceException(InstanceDurabilityProbe.LeaseLost);
    }

    // Why a reading judges nothing; null when it says of this server that a replica confirms or that none does.
    private static string? UnusableReason(InstanceDurabilityReading reading, ServerGeneration generation)
    {
        if (reading.Generation is { } probed && probed != generation)
        {
            return InstanceDurabilityProbe.GenerationChanged;
        }

        if (!reading.WaitConfirmed && !InstanceDurabilityProbe.SaysWaitFails(reading.Reason))
        {
            // The probe names an unhealthy append-only file first, which says nothing about WAIT.
            return InstanceDurabilityProbe.SaysAppendOnlyFails(reading.Reason) ? InstanceDurabilityProbe.ProbeFailed : reading.Reason?.Split(':')[0] ?? string.Empty;
        }

        // An answer counts only for the server it names.
        return reading.Generation is null ? InstanceDurabilityProbe.GenerationChanged : null;
    }

    // Both sides at once, as the replica readings: a recheck reads them while the writes of the group wait.
    private static async Task<(StartSideReading Src, StartSideReading Dst)> ReadStartSidesAsync(
        InstanceMoveGateInput input, Func<CancellationToken, ValueTask<bool>> srcConfirms, Func<CancellationToken, ValueTask<bool>> dstConfirms, List<GateFailure> failures, CancellationToken cancellationToken)
    {
        List<GateFailure> srcFailures = [];
        List<GateFailure> dstFailures = [];
        var src = ReadStartSideAsync(input.Source, RecordSide.Src, input.Caches, srcConfirms, srcFailures, cancellationToken);
        var dst = ReadStartSideAsync(input.Destination, RecordSide.Dst, input.Caches, dstConfirms, dstFailures, cancellationToken);
        await Task.WhenAll(src, dst).ConfigureAwait(false);
        failures.AddRange(srcFailures);
        failures.AddRange(dstFailures);
        return (await src.ConfigureAwait(false), await dst.ConfigureAwait(false));
    }

    private static async Task<StartSideReading> ReadStartSideAsync(
        InstanceMoveGateSide side, RecordSide role, IReadOnlyList<InstanceMoveCacheRequirements> caches, Func<CancellationToken, ValueTask<bool>> confirms, List<GateFailure> failures, CancellationToken cancellationToken)
    {
        var preflight = await ReadPreflightAsync(side, role, confirms, failures, cancellationToken).ConfigureAwait(false);
        var proof = caches.Any(cache => cache.Durable) && side.ReadWaitProof is { } read
            ? await ReadAsync(DurabilityGate, () => read(cancellationToken), failures, SideCapabilities.Label(role)).ConfigureAwait(false)
            : null;

        return new StartSideReading(preflight, proof);
    }

    private static void CheckDurability(InstanceMoveGateInput input, StageDriverOptions options, StartSideReading src, StartSideReading dst, GenerationPair generations, DateTimeOffset now, List<GateFailure> failures)
    {
        var durable = string.Join(',', input.Caches.Where(cache => cache.Durable).Select(cache => cache.Cache));
        if (durable.Length > 0)
        {
            CheckDurableSide(src, RecordSide.Src, durable, generations.Src, now, options.AdvertFresh, failures);
            CheckDurableSide(dst, RecordSide.Dst, durable, generations.Dst, now, options.AdvertFresh, failures);
        }
    }

    private static void CheckDurableSide(StartSideReading evidence, RecordSide side, string caches, ServerGeneration generation, DateTimeOffset now, TimeSpan fresh, List<GateFailure> failures)
    {
        var proof = evidence.Wait;
        if (evidence.Preflight is not { Primaries.Count: > 0 } preflight || proof is null ||
            proof.Side != side || proof.Generation != generation || proof.At > now || now - proof.At > fresh ||
            preflight.Primaries.Any(reading => reading.AppendOnly != true) ||
            !CoversDistinctPrimaries(preflight.Primaries, proof))
        {
            failures.Add(new GateFailure(DurabilityGate, $"{SideCapabilities.Label(side)}:wait_or_aof_unavailable:{caches}"));
        }
    }

    private static bool CoversDistinctPrimaries(IReadOnlyList<InstancePrimaryReading> readings, InstanceWaitProof proof)
    {
        var claimed = new HashSet<System.Net.EndPoint>();
        foreach (var reading in readings)
        {
            var matches = proof.Primaries.Where(endpoint => EndPointMatch.Same(endpoint, reading.Endpoint)).Take(2).ToArray();
            if (matches is not [var endpoint] || !claimed.Add(endpoint))
            {
                return false;
            }
        }

        return true;
    }

    private static string Reason(Exception exception) => exception switch
    {
        InstanceEvidenceException evidence => evidence.Message,
        RedisTimeoutException or TimeoutException => "read_timeout",
        RedisConnectionException or IOException or ObjectDisposedException => "connection_unavailable",
        RedisCommandException or RedisServerException => "redis_command_refused",
        FormatException or InvalidCastException or OverflowException => "malformed_evidence",
        _ => "evidence_unreadable",
    };

    private readonly record struct CopyReadiness(bool Drain, bool Streams);

    private sealed record ViewReading(InstanceSideView View, DateTimeOffset At, long Timestamp);

    private sealed record ReplicaJudgment(ReplicaModeChange Change, InstanceWaitProof? Proof);

    private sealed record StartSideReading(InstanceMovePreflight? Preflight, InstanceWaitProof? Wait);

}
