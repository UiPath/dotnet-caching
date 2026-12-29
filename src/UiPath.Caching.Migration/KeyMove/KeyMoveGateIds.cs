namespace UiPath.Caching.Migration.KeyMove;

internal static class KeyMoveGateIds
{
    public const string CloseAcks = "close.acks";
    public const string CloseSoak = "close.soak";
    public const string CloseCanary = "close.canary";
    public const string CloseNodeReadiness = "close.node_readiness";
    public const string CloseInventory = "close.inventory";
    public const string CloseViews = "close.views";
    public const string CloseInPlaceReaders = "close.in_place_readers";
    public const string StartKeyMoveSupport = "start.km_support";
    public const string StartBinding = "start.binding";
    public const string StartCutovers = "start.cutovers";
    public const string StartNodeList = "start.node_list";
    public const string StartForeignNode = "start.foreign_node";
    public const string StartReleaseFloor = "start.release_floor";
    public const string StartInstanceClaim = "start.instance_claim";
    public const string InstanceReplicaEvidence = "instance.replica_evidence";
    public const string StartSnapshotFreshness = "start.snapshot_freshness";
    public const string StartDryRun = "start.dry_run";
    public const string StartUnsettledKeys = "start.unsettled_keys";
    public const string StartMemoryHeadroom = "start.memory_headroom";
    public const string StartFormatSettled = "start.format_settled";
    public const string StartGroupListed = "start.group_listed";
    public const string StartServerPreflight = "start.server_preflight";
    public const string StartCacheSet = "start.cache_set";
    public const string StartSourcelessCache = "start.sourceless_cache";
    public const string StartStandardEmpty = "start.standard_empty";
    public const string StartReceivingSets = "start.receiving_sets";
    public const string CloseSetsDrained = "close.sets_drained";
    public const string WayBackSetsDrained = "way_back.sets_drained";
    public const string CloseStreamsDrained = "close.streams_drained";
    public const string WayBackStreamsDrained = "way_back.streams_drained";
    public const string WayBackSourceOnly = "way_back.source_only";
    public const string SetsNewSideBeforeDone = "sets.new_side_before_done";
    public const string StartClaimAvailable = "start.claim_available";
    public const string StartHashTooLarge = "start.hash_too_large";
    public const string StartEvidenceUnknown = "start.evidence_unknown";
    public const string StartSimpleUnknownNodes = "start.simple_unknown_nodes";
    public const string StartSimpleNeedsOrigin = "start.simple_needs_origin";
    public const string StartSimpleNeedsOneSlot = "start.simple_needs_one_slot";
    public const string StartAllowedKey = "start.allowed_key";
    public const string InstanceFleet = "instance.fleet";
    public const string GuardedActivationUnavailable = "guarded_activation_unavailable";
    public const string ClaimPrimarySplit = "claim_primary_split";
    public const string TransitionBarrier = "transition.barrier";
    public const string ReverseRetire = "reverse.retire";
    public const string DrainConfirmingPass = "drain.confirming_pass";
    public const string DrainSkippedAccounted = "drain.skipped_accounted";
    public const string DrainPromotionsIdle = "drain.promotions_idle";
    public const string DrainCanaryZero = "drain.canary_zero";
    public const string DstPreflight = "dst_preflight";
    public const string DstStateMissing = "dst_state_missing";
    public const string DstUnreachable = "dst_unreachable";
    public const string DstPreflightTimeout = "dst_preflight_timeout";
    public const string DstNotMaster = "dst_not_master";
    public const string DstReplicaUnhealthy = "dst_replica_unhealthy";
    public const string SrcUnreachable = "src_unreachable";
    public const string SrcProbeUnsupported = "src_probe_unsupported";
    public const string SrcAdmissionPending = "src_admission_pending";
    public const string MirrorRepairPending = "mirror_repair_pending";
    public const string MirrorOpenUnavailable = "mirror_open_unavailable";
    public const string PendWaitUnavailable = "pend_wait_unavailable";
    public const string BaselineUnavailable = "baseline_unavailable";
    public const string IdentityConflict = "identity_conflict";

    /// <summary>The destination holds an instance state that is older than a finished key move of the same group: the conflict has one known cause and one fix.</summary>
    public const string InstanceStateBeforeKeyMove = "instance_state_before_key_move";

    /// <summary>Both codes mean the records show another identity than the state: writes fail closed and no acknowledgement stands.</summary>
    public static bool IsIdentityConflict(string? code) => code is IdentityConflict or InstanceStateBeforeKeyMove;
}
