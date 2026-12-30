namespace UiPath.Caching.Migration.KeyMove;

internal static class InstanceCapabilityGates
{
    internal const string CapabilitiesGate = "instance.capabilities";
    internal const string BroadcastDurabilityGate = "instance.broadcast_durability";

    public static IEnumerable<GateFailure> Check(InstanceMoveGateInput input)
    {
        var source = input.Source.Capabilities;
        var destination = input.Destination.Capabilities;
        if (Missing(input.Source, "src") is { } src)
        {
            yield return src;
        }

        if (Missing(input.Destination, "dst") is { } dst)
        {
            yield return dst;
        }

        if (source is null || destination is null)
        {
            yield return new GateFailure(BroadcastDurabilityGate, "capability_evidence_missing");
            yield break;
        }

        if (!destination.Scripts)
        {
            yield return new GateFailure(CapabilitiesGate, "dst: generation_fenced_publication_requires_scripts");
        }

        foreach (var failure in SideCapabilities.Gate(WithoutEvictionPolicy(source), WithoutEvictionPolicy(destination)))
        {
            yield return new GateFailure(CapabilitiesGate, failure);
        }

        foreach (var failure in Requirements(input, source, "src").Concat(Requirements(input, destination, "dst")))
        {
            yield return failure;
        }

        foreach (var failure in BroadcastAndDurability(input, source, destination))
        {
            yield return failure;
        }
    }

    public static bool NeedsStreams(InstanceMoveGateInput input, InstanceInventory source) =>
        source.Streams > InstanceMoveGates.CountOf(source.StreamsByGroup, input.OtherGroups) || input.Caches.Any(cache => cache.Streams);

    public static bool NeedsDrain(InstanceMoveGateInput input, InstanceInventory source) =>
        NeedsStreams(input, source) || source.Sets > InstanceMoveGates.CountOf(source.SetsByGroup, input.OtherGroups) || input.Caches.Any(cache => cache.Sets);

    public static IEnumerable<GateFailure> CheckDrain(InstanceMoveGateInput input, InstanceInventory source) =>
        DrainRequirements(input.Source.Capabilities, input, source, "src").Concat(DrainRequirements(input.Destination.Capabilities, input, source, "dst"));

    /// <summary>The nodes that run a side without scripts although the leader has them there: they refuse writes the other checks allow.</summary>
    public static IEnumerable<GateFailure> NodesWithoutScripts(InstanceMoveGateInput input, IReadOnlyList<NodeAdvert> listed) =>
        NodesWithoutScripts(input.Source, RecordSide.Src, listed).Concat(NodesWithoutScripts(input.Destination, RecordSide.Dst, listed));

    private static IEnumerable<GateFailure> NodesWithoutScripts(InstanceMoveGateSide side, RecordSide role, IReadOnlyList<NodeAdvert> listed)
    {
        var token = InstanceMoveRegistrationEvidence.WithoutScripts(role);
        var nodes = string.Join(',', listed.Where(node => node.Has(token)).Select(node => node.Node).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal));
        if (nodes.Length > 0 && side.Capabilities?.Scripts == true)
        {
            yield return new GateFailure(CapabilitiesGate, $"{SideCapabilities.Label(role)}: node_without_scripts:{nodes}");
        }
    }

    private static IEnumerable<GateFailure> DrainRequirements(SideCapabilities? caps, InstanceMoveGateInput input, InstanceInventory source, string side)
    {
        if (NeedsDrain(input, source) && caps?.Scripts != true)
        {
            yield return new GateFailure(CapabilitiesGate, $"{side}: drain_requires_scripts");
        }

        if (NeedsStreams(input, source) && caps?.Streams != true)
        {
            yield return new GateFailure(CapabilitiesGate, $"{side}: stream_drain_requires_XADD_and_XREADGROUP");
        }
    }

    private static GateFailure? Missing(InstanceMoveGateSide side, string name) =>
        !side.PrimaryOnly || side.Capabilities is not { Masters.Count: > 0 }
            ? new GateFailure(CapabilitiesGate, $"{name}: primary_capability_evidence_missing")
            : null;

    private static SideCapabilities WithoutEvictionPolicy(SideCapabilities caps) =>
        caps with { Masters = [.. caps.Masters.Select(master => master with { EvictionPolicy = null })] };

    private static IEnumerable<GateFailure> Requirements(InstanceMoveGateInput input, SideCapabilities caps, string side)
    {
        if (!caps.AbsoluteDeadline && !caps.RelativeDeadline || !caps.HashScan)
        {
            yield return new GateFailure(CapabilitiesGate, $"{side}: hash_scan_or_expiry_unavailable");
        }

        if (input.Caches.Any(cache => cache.MaxHashFields > 0) && !caps.Scripts)
        {
            yield return new GateFailure(CapabilitiesGate, $"{side}: hash_scripts_unavailable");
        }
    }

    private static IEnumerable<GateFailure> BroadcastAndDurability(InstanceMoveGateInput input, SideCapabilities source, SideCapabilities destination)
    {
        const string gate = BroadcastDurabilityGate;
        var broadcast = input.Broadcast;
        // Broadcast off on both sides moves plain caches; off on one side only is refused like a missing transport.
        if (broadcast is { Source: InstanceBroadcast.Disabled, Destination: InstanceBroadcast.Disabled })
        {
            if (input.Caches.Any(cache => cache.Streams))
            {
                yield return new GateFailure(gate, "broadcast_disabled_with_streams");
            }
        }
        else if (!Supports(source, broadcast.Source) || !Supports(destination, broadcast.Destination))
        {
            yield return new GateFailure(gate, "broadcast_unavailable:XADD/XREADGROUP_or_PUBLISH/SUBSCRIBE");
        }

        if (broadcast.Destination == InstanceBroadcast.PubSub &&
            (!broadcast.ClearsOnGap || broadcast.Source == InstanceBroadcast.Streams && !broadcast.DestinationPubSubOptIn))
        {
            yield return new GateFailure(gate, "pubsub_requires_opt_in_and_gap_invalidation");
        }

        foreach (var cache in input.Caches)
        {
            if (cache.HardExpiry || cache.MustKeep && !cache.Durable)
            {
                yield return new GateFailure(gate, $"unsupported_cache:{cache.Cache}");
            }
        }
    }

    private static bool Supports(SideCapabilities caps, InstanceBroadcast transport) => transport switch
    {
        InstanceBroadcast.Streams => caps.Streams,
        InstanceBroadcast.PubSub => caps.PubSub,
        _ => false,
    };
}
