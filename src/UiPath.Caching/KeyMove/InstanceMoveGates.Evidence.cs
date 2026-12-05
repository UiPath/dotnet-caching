using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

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

        async Task<ServerGeneration?> ReadSideAsync(InstanceMoveGateSide side, string label)
        {
            ServerGeneration? generation = null;
            await ReadAsync(GenerationGate, async () => generation = await ReadGenerationAsync(side, cancellationToken).ConfigureAwait(false), failures, label).ConfigureAwait(false);
            return generation;
        }
    }

    private static async Task<ServerGeneration> ReadGenerationAsync(InstanceMoveGateSide side, CancellationToken cancellationToken)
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

    private static async Task<ViewReading?> ReadViewAsync(InstanceMoveGateInput input, InstanceMoveGateSide side, string label, List<GateFailure> failures, CancellationToken cancellationToken)
    {
        ViewReading? result = null;
        await ReadAsync(KeyMoveGateIds.StartNodeList, CaptureAsync, failures, label).ConfigureAwait(false);
        return result;

        async Task CaptureAsync()
        {
            var read = side.ReadView ?? throw new InstanceEvidenceException("fleet_reader_unavailable");
            var sampled = input.Time.GetUtcNow();
            var view = await read(input.Start.Group, cancellationToken).ConfigureAwait(false);
            result = new ViewReading(view, sampled);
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

        var elapsed = now - sample.At;
        if (elapsed < TimeSpan.Zero || sample.View.Adverts.Any(node => node.Age < TimeSpan.Zero || node.Age > options.AdvertFresh - elapsed))
        {
            failures.Add(new GateFailure(KeyMoveGateIds.StartNodeList, $"{label}:stale_evidence"));
            return null;
        }

        foreach (var advert in sample.View.Adverts)
        {
            window.Include(sample.At + (options.AdvertFresh - advert.Age));
        }

        var nodes = sample.View.Adverts.Select(node => node with { Age = node.Age + elapsed }).ToArray();
        var known = start.Advertised.Select(node => node.Node).ToHashSet(StringComparer.Ordinal);
        var stable = nodes.Length == known.Count && known.SetEquals(nodes.Select(node => node.Node)) ? sample.View.StableFor : TimeSpan.Zero;
        var flag = SameFlags(start.Fresh, nodes, start.Group) ? sample.View.Flag ?? FlagVerdict.None : FlagVerdict.None;
        return start with { Advertised = nodes, Fresh = nodes, ViewStable = stable, Now = now, Flag = flag };
    }

    // A changed or missing flag across the captures discards confirmation from this read.
    private static bool SameFlags(IReadOnlyList<NodeAdvert> before, NodeAdvert[] now, string group) =>
        before.Count == now.Length && now.All(node => node.FlagOf(group) is { } flag && before.FirstOrDefault(previous => previous.Node == node.Node)?.FlagOf(group) == flag);

    private static void CheckStartView(InstanceMoveGateInput input, StageDriverOptions options, ViewReading? sample, StateRecord? authoritative, RecordSide role, DateTimeOffset now, GateWindow window, List<GateFailure> failures)
    {
        if (CurrentView(input, options, sample, authoritative, role, now, window, failures) is { } current)
        {
            failures.AddRange(StartGates.Readiness(current, options));
            foreach (var advert in current.Advertised.Where(node => node.SnapshotSeconds.HasValue))
            {
                window.Include(now + (current.StaleAfter - advert.Age - TimeSpan.FromSeconds(advert.SnapshotSeconds!.Value)));
            }

            CheckRegistration(input with { Start = current }, window.Pending, failures);
            if (window.AuthorizesTransition && current.Advertised.Any(node => node.FlagOf(current.Group) is not >= 3))
            {
                failures.Add(new GateFailure(OffGate, $"{SideCapabilities.Label(role)}:missing_start_flag"));
            }
        }
    }

    private static void CheckCopyView(InstanceMoveGateInput input, StageDriverOptions options, ViewReading? sample, StateRecord? authoritative, RecordSide role, DateTimeOffset now, CopyReadiness readiness, GateWindow window, List<GateFailure> failures)
    {
        if (CurrentView(input, options, sample, authoritative, role, now, window, failures) is not { } current)
        {
            return;
        }

        var group = current.Group;
        var state = current.State;
        var reason = StartGates.NodeListReason(current.Advertised, current.ViewStable, options);
        if (reason is not null || current.Advertised.Any(node => node.Bypasses || readiness.Drain && !HasBoundTokens(node)))
        {
            failures.Add(new GateFailure(DrainGate, $"{SideCapabilities.Label(role)}:{reason ?? "missing_set_or_stream_readiness"}"));
        }

        if (window.AuthorizesTransition)
        {
            CheckCopyAuthorization(current, options, window, role, failures);
        }

        bool HasBoundTokens(NodeAdvert node) =>
            HasTokens(node, state) || (window.Pending is { } pending && HasTokens(node, pending));

        bool HasTokens(NodeAdvert node, StateRecord identity) =>
            node.Has(InstanceMoveRegistrationEvidence.ReadsBoth(group, identity)) &&
            (role != RecordSide.Dst || !readiness.Streams || node.Has(InstanceMoveRegistrationEvidence.ReceivingGroupsReady(group, identity)));
    }

    private static void CheckCopyAuthorization(StepInput current, StageDriverOptions options, GateWindow window, RecordSide role, List<GateFailure> failures)
    {
        if (current.State.State == KeyMoveStates.Preparing && current.ViewStable < options.AckStableWindow)
        {
            failures.Add(new GateFailure(DrainGate, $"{SideCapabilities.Label(role)}:ack_stable"));
        }

        var group = current.Group;
        var state = current.State;
        if (current.Advertised.Any(node =>
            node.FlagOf(group) is not >= 3 || (!node.Acknowledges(group, state) && (window.Pending is null || !node.Acknowledges(group, window.Pending)))))
        {
            failures.Add(new GateFailure(DrainGate, $"{SideCapabilities.Label(role)}:missing_copy_flag_or_acknowledgement"));
        }

    }

    private static async Task<StartSideReading> ReadStartSideAsync(InstanceMoveGateSide side, RecordSide role, IReadOnlyList<InstanceMoveCacheRequirements> caches, List<GateFailure> failures, CancellationToken cancellationToken)
    {
        var preflight = await ReadPreflightAsync(side, role, failures, cancellationToken).ConfigureAwait(false);
        InstanceWaitProof? proof = null;
        if (caches.Any(cache => cache.Durable) && side.ReadWaitProof is { } read)
        {
            await ReadAsync(DurabilityGate, async () => proof = await read(cancellationToken).ConfigureAwait(false), failures, SideCapabilities.Label(role)).ConfigureAwait(false);
        }

        return new StartSideReading(preflight, proof);
    }

    private static void CheckDurability(InstanceMoveGateInput input, StageDriverOptions options, StartSideReading src, StartSideReading dst, GenerationPair generations, DateTimeOffset now, List<GateFailure> failures)
    {
        if (input.Caches.Any(cache => cache.Durable))
        {
            CheckDurableSide(src, RecordSide.Src, generations.Src, now, options.AdvertFresh, failures);
            CheckDurableSide(dst, RecordSide.Dst, generations.Dst, now, options.AdvertFresh, failures);
        }
    }

    private static void CheckDurableSide(StartSideReading evidence, RecordSide side, ServerGeneration generation, DateTimeOffset now, TimeSpan fresh, List<GateFailure> failures)
    {
        var proof = evidence.Wait;
        if (evidence.Preflight is not { Memory.Count: > 0 } preflight || proof is null ||
            proof.Side != side || proof.Generation != generation || proof.At > now || now - proof.At > fresh ||
            preflight.Memory.Any(reading => reading.AppendOnly != true || reading.ConnectedReplicas < 1) ||
            !CoversDistinctPrimaries(preflight.Memory, proof))
        {
            failures.Add(new GateFailure(DurabilityGate, $"{SideCapabilities.Label(side)}:wait_or_aof_unavailable"));
        }
    }

    private static bool CoversDistinctPrimaries(IReadOnlyList<InstanceMemoryReading> readings, InstanceWaitProof proof)
    {
        var claimed = new HashSet<System.Net.EndPoint>();
        foreach (var reading in readings)
        {
            var matches = proof.Primaries.Where(endpoint => EndPointMatch.Same(endpoint, reading.Memory.Endpoint)).Take(2).ToArray();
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

    private sealed record ViewReading(InstanceSideView View, DateTimeOffset At);

    private sealed record StartSideReading(InstanceMovePreflight? Preflight, InstanceWaitProof? Wait);

}
