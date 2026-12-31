using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Checks instance-move evidence without taking a claim, writing either side or applying a transition.</summary>
internal static partial class InstanceMoveGates
{
    private const string PriorMove = "instance.prior_move";
    private const string FormatMove = "instance.format_move";
    private const string SourceInventory = "instance.source_inventory";
    private const string DestinationEmpty = "instance.destination_empty";
    private const string OtherGroups = "instance.other_groups";
    private const string CapabilitiesGate = InstanceCapabilityGates.CapabilitiesGate;
    private const string OffGate = "instance.off";
    private const string OldLibraryGate = "instance.old_library";
    private const string SlotIndependenceGate = "instance.slot_independence";
    private const string KeySpacesGate = "instance.key_spaces";

    /// <summary>The most tolerated key names the start report carries when the settings ask for them.</summary>
    private const int LoggedKeyNames = InstanceLeftoverListing.SmallestKept;

    /// <summary>The oldest primary reading a gate accepts, so the longest life of the approval of the step out of off.</summary>
    internal static TimeSpan ReadingMaxAge { get; } = TimeSpan.FromMinutes(1);

    public static Task<InstanceGateDecision> BeforeStartAsync(
        InstanceMoveGateInput input, StageDriverOptions options, CancellationToken cancellationToken, StateTarget? target = null) =>
        StartAsync(input, options, new GateWindow(Target: target, Clock: input.Time), cancellationToken);

    /// <summary>Only a group with a NoOrigin cache enters the separate switching stage.</summary>
    public static Task<InstanceGateDecision> BeforeSwitchAsync(
        InstanceMoveGateInput input, StageDriverOptions options, StateTarget target, CancellationToken cancellationToken) =>
        SwitchAsync(input, options, new GateWindow(Target: target, Clock: input.Time), cancellationToken);

    /// <summary>Receiving-group adverts are checked before the producers switch, after the receiving streams can be created.</summary>
    public static Task<InstanceGateDecision> BeforeCopyAsync(
        InstanceMoveGateInput input, StageDriverOptions options, CancellationToken cancellationToken, StateTarget? target = null) =>
        CopyAsync(input, options, new GateWindow(Target: target, Clock: input.Time), cancellationToken);

    /// <summary>Makes the next copy decision wait for a destination scan begun after now. The leader calls it before it goes on with the approval of a copy, since the attempt can write to the destination; one it puts off wrote nothing.</summary>
    public static void FenceNextCopy(InstanceMoveGateInput input) => input.Destination.RenewInventoryFence?.Invoke();

    public static Task<InstanceGateDecision> BeforeCloseAsync(
        InstanceMoveGateInput input, StageDriverOptions options, StateTarget target, CancellationToken cancellationToken) =>
        CloseAsync(input, options, new GateWindow(Target: target, Clock: input.Time), cancellationToken);

    /// <summary>The confirmed sides on which no replica answers now. A stage change writes its pending state first and then waits for them, with the writes of the group closed.</summary>
    public static async Task<IReadOnlyList<GateFailure>> UnansweredSidesAsync(InstanceMoveGateInput input, CancellationToken cancellationToken)
    {
        var sides = await Task.WhenAll(
            CheckReplicaAnswersAsync(input, input.Source, RecordSide.Src, cancellationToken),
            CheckReplicaAnswersAsync(input, input.Destination, RecordSide.Dst, cancellationToken)).ConfigureAwait(false);
        return [.. sides.SelectMany(failures => failures)];
    }

    /// <summary>The close gate's primary inventory, in addition to the fleet, soak and stored-residue checks.</summary>
    public static async Task<IReadOnlyList<GateFailure>> CloseInventoryAsync(InstanceMoveGateInput input, CancellationToken cancellationToken) =>
        (await CloseAsync(input, new StageDriverOptions(), new GateWindow(Clock: input.Time), cancellationToken).ConfigureAwait(false)).Failures;

    // An older node refuses the writes of a refill cache or a must-keep hash and leaves the old value in place, which a reader then takes as current, and it does not wait for a durable hash.
    internal static IEnumerable<GateFailure> OlderNodeWrites(IReadOnlyList<InstanceMoveCacheRequirements> caches, IReadOnlyList<NodeAdvert> fresh) =>
        fresh.All(node => node.Has(NodeAdvert.SendsRefillAndKeptHashWrites))
            ? []
            : caches.Where(cache => cache.OlderNodeRefusesWrites || cache.OlderNodeSkipsWait).Select(cache => new GateFailure(KeyMoveGateIds.InstanceFleet, $"unsupported_cache_fleet:{cache.Cache}"));

    /// <summary>The close gate's decision, with the leftover report that goes with its failures; for tests.</summary>
    internal static Task<InstanceGateDecision> CloseDecisionAsync(InstanceMoveGateInput input, CancellationToken cancellationToken) =>
        CloseAsync(input, new StageDriverOptions(), new GateWindow(Clock: input.Time), cancellationToken);

    /// <summary>The destination's standard keys, less every durability probe key and the group's own records: its admission and slot controls and, when allowed, its receiving streams and its witness checkpoint. The keys, the sets, the streams, and the slot and admission controls of the other registered groups are left out too, but never their transfer records or checkpoints: a finished move leaves none.</summary>
    internal static GateFailure? DestinationNotEmpty(InstanceInventory destination, string group, bool allowStreams, bool allowCheckpoint = false, IReadOnlyCollection<string>? otherGroups = null, IReadOnlySet<string>? otherCaches = null)
    {
        var movable = destination.Movable - CountOf(destination.Residue, otherCaches);
        var slots = destination.SlotControlsByGroup.GetValueOrDefault(group) + CountOf(destination.SlotControlsByGroup, otherGroups);
        var extraControls = destination.Classes.GetValueOrDefault(InstanceKeyClass.Control) - destination.AdmissionControlsByGroup.GetValueOrDefault(group) - CountOf(destination.AdmissionControlsByGroup, otherGroups);
        var records = destination.TransferRecords + destination.SlotControls - slots + extraControls + destination.Classes.GetValueOrDefault(InstanceKeyClass.Lock) - destination.DurabilityProbes;
        var foreign = destination.Classes.GetValueOrDefault(InstanceKeyClass.ForeignSource) - CountOf(destination.SetsByGroup, otherGroups);
        var checkpoint = allowCheckpoint ? destination.CheckpointsByGroup.GetValueOrDefault(group) : 0;
        var drainKeys = destination.DrainKeys - CountOf(destination.StreamsByGroup, otherGroups) - (allowStreams ? destination.ReceivingStreams : 0);
        return StartGates.StandardEmpty((movable + drainKeys + records - checkpoint + foreign, destination.Invalid > CountOf(destination.InvalidSetsByGroup, otherGroups)), DestinationEmpty);
    }

    /// <summary>The groups that go before the group, in the order of <see cref="InstanceMoveOptions.Groups"/>.</summary>
    internal static IEnumerable<string> EarlierGroups(IReadOnlyList<string> groups, string group) => groups.TakeWhile(other => other != group);

    /// <summary>The first unfinished one of the groups that go before a group, or null. Unlike a peer of a start, a group with no state record counts: it was not enabled, or its record is lost.</summary>
    internal static async Task<GateFailure?> EarlierGroupAsync(IEnumerable<string> earlier, Func<string, Task<StateRecord?>> readState)
    {
        foreach (var group in earlier)
        {
            var waiting = await readState(group).ConfigureAwait(false) switch
            {
                null => $"{group}:no_state_record",
                { State: KeyMoveStates.Off } => $"{group}:not_started",
                var state => Unfinished(state) ? group : null,
            };
            if (waiting is not null)
            {
                return new GateFailure(OtherGroups, waiting);
            }
        }

        return null;
    }

    /// <summary>What <paramref name="counts"/> holds for <paramref name="names"/> together.</summary>
    internal static long CountOf(IReadOnlyDictionary<string, long> counts, IReadOnlyCollection<string>? names) =>
        names is null ? 0 : counts.Where(entry => names.Contains(entry.Key)).Sum(entry => entry.Value);

    private static async Task<InstanceGateDecision> StartAsync(
        InstanceMoveGateInput input, StageDriverOptions options, GateWindow window, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (InvalidSettings(input.Settings) is { } invalid)
        {
            return new InstanceGateDecision([invalid]);
        }

        if (FreshStartRefusal(input, window) is { } refused)
        {
            return new InstanceGateDecision([refused]);
        }

        if (CheckGateReaders(input, window) is { } unavailable)
        {
            return new InstanceGateDecision([unavailable]);
        }

        if (await LoadAllowedKeysAsync(input, window, SourceInventory, cancellationToken).ConfigureAwait(false) is { } unreadable)
        {
            return new InstanceGateDecision([unreadable]);
        }

        var failures = new List<GateFailure>();
        if (input.Maintainer.Check() is { } pattern)
        {
            return new InstanceGateDecision([pattern]);
        }

        var generations = await ReadGenerationsAsync(input, failures, cancellationToken).ConfigureAwait(false);
        if (generations is { } current)
        {
            var reused = await CheckStartInventoriesAsync(input, options, current, window, failures, refresh: false, cancellationToken).ConfigureAwait(false);
            if (reused && failures.Count == 0)
            {
                window.Reset();
                await CheckStartInventoriesAsync(input, options, current, window, failures, refresh: true, cancellationToken).ConfigureAwait(false);
            }
        }

        var decision = Decide(input, options, window, generations, failures, "X1");
        return decision.Failures.Count > 0
            ? decision
            : decision with { RefillAccepted = [.. input.Caches.Where(cache => cache.RefillAccepted).Select(cache => cache.Cache)] };
    }

    private static GateFailure? InvalidSettings(InstanceMoveGateSettings settings)
    {
        if (!settings.ForeignSourceListingIsValid)
        {
            return new GateFailure(SourceInventory, "invalid_foreign_source_key_settings");
        }

        return settings.LeftoversAreValid && settings.ForeignKeysAreValid ? null : new GateFailure(SourceInventory, "invalid_leftover_settings");
    }

    private static GateFailure? FreshStartRefusal(InstanceMoveGateInput input, GateWindow window)
    {
        // A recovered pending start carries the allowed keys it stored, and asks the fleet nothing about this node's caps.
        if (window.Pending is not null)
        {
            return null;
        }

        return input.AllowedKeyRefusal ?? input.LeftoverFleetRefusal ?? InstanceCapabilityGates.NodesWithoutScripts(input, input.Start.Advertised).FirstOrDefault();
    }

    private static async Task<InstanceGateDecision> SwitchAsync(
        InstanceMoveGateInput input, StageDriverOptions options, GateWindow window, CancellationToken cancellationToken)
    {
        if (!HasNoOrigin(input) || input.Start.State.State != KeyMoveStates.Preparing)
        {
            return InvalidTransition();
        }

        if (CheckGateReaders(input, window) is { } unavailable)
        {
            return new InstanceGateDecision([unavailable]);
        }

        // The switch reads no inventory, so the record is read here, before the write that closes the NoOrigin writes: a group whose keys cannot be read is aborted, not switched.
        if (await LoadAllowedKeysAsync(input, window, SourceInventory, cancellationToken).ConfigureAwait(false) is { } unreadable)
        {
            return new InstanceGateDecision([unreadable]);
        }

        var failures = new List<GateFailure>();
        var generations = await ReadGenerationsAsync(input, failures, cancellationToken).ConfigureAwait(false);
        if (generations is { } current)
        {
            // The source's slot check read the capabilities of its probe, so a primary changed since refuses until they are probed again.
            CheckCapabilityGenerations(input, current, failures);
            window.IncludeClaimRead(input.Time, options);
            if (!await ReadExactOpenClaimsAsync(input, input.Start.Group, input.Start.State.Claim, cancellationToken).ConfigureAwait(false))
            {
                failures.Add(new GateFailure(PriorMove, "own_claim_not_open_on_both_instances"));
            }

            var (src, dst) = await ReadViewsAsync(input, failures, cancellationToken).ConfigureAwait(false);
            if (await SameGenerationsAsync(input, current, failures, cancellationToken).ConfigureAwait(false))
            {
                var now = input.Time.GetUtcNow();
                var stored = dst?.View.State;
                var readiness = new CopyReadiness(Drain: false, Streams: false);
                CheckCopyView(input, options, src, stored, RecordSide.Src, now, readiness, window, failures, requireStableAck: false);
                CheckCopyView(input, options, dst, stored, RecordSide.Dst, now, readiness, window, failures, requireStableAck: false);
            }
        }

        await CheckWritesWaitAsync(input, window, failures, cancellationToken).ConfigureAwait(false);
        return Decide(input, options, window, generations, failures, "X2");
    }

    private static async Task<InstanceGateDecision> CopyAsync(
        InstanceMoveGateInput input, StageDriverOptions options, GateWindow window, CancellationToken cancellationToken)
    {
        var noOrigin = HasNoOrigin(input);
        if (window.AuthorizesTransition && input.Start.State.State != (noOrigin ? KeyMoveStates.Switching : KeyMoveStates.Preparing))
        {
            return InvalidTransition();
        }

        if (CheckGateReaders(input, window) is { } unavailable)
        {
            return new InstanceGateDecision([unavailable]);
        }

        if (await LoadAllowedKeysAsync(input, window, DrainGate, cancellationToken).ConfigureAwait(false) is { } unreadable)
        {
            return new InstanceGateDecision([unreadable]);
        }

        if (input.Maintainer.Check() is { } pattern)
        {
            return new InstanceGateDecision([pattern]);
        }

        var failures = new List<GateFailure>();
        var generations = await ReadGenerationsAsync(input, failures, cancellationToken).ConfigureAwait(false);
        if (generations is { } current)
        {
            var reused = await CheckCopyInventoryAsync(input, options, current, window, failures, refresh: false, cancellationToken).ConfigureAwait(false);
            if (reused && failures.Count == 0)
            {
                window.Reset();
                await CheckCopyInventoryAsync(input, options, current, window, failures, refresh: true, cancellationToken).ConfigureAwait(false);
            }
        }

        var decision = Decide(input, options, window, generations, failures, noOrigin ? "X3" : "X3o");
        if (decision.Approval is not null && window.Pending is not null)
        {
            // A copy that is already pending goes on with its approval at once.
            FenceNextCopy(input);
        }

        return decision;
    }

    private static async Task<InstanceGateDecision> CloseAsync(
        InstanceMoveGateInput input, StageDriverOptions options, GateWindow window, CancellationToken cancellationToken)
    {
        if (CheckGateReaders(input, window) is { } unavailable)
        {
            return new InstanceGateDecision([unavailable]);
        }

        if (await LoadAllowedKeysAsync(input, window, KeyMoveGateIds.CloseInventory, cancellationToken).ConfigureAwait(false) is { } unreadable)
        {
            return new InstanceGateDecision([unreadable]);
        }

        var failures = new List<GateFailure>();
        var generations = await ReadGenerationsAsync(input, failures, cancellationToken).ConfigureAwait(false);
        if (generations is { } current)
        {
            // As in the switch: a primary changed since the probe refuses until the capabilities are probed again.
            CheckCapabilityGenerations(input, current, failures);
            var checkedAt = failures.Count;
            var (reused, scannedAt) = await CheckCloseInventoryAsync(input, options, current, window, failures, refresh: false, cancellationToken).ConfigureAwait(false);
            if (reused && (failures.Count == checkedAt || ScannedAtLeastAgo(input, scannedAt, InventoryMoverStatus.ReuseFor)))
            {
                // A reused scan can predate the drain: a passing one is confirmed at once, a failing one is scanned again once it is ReuseFor old.
                failures.RemoveRange(checkedAt, failures.Count - checkedAt);
                window.Reset();
                await CheckCloseInventoryAsync(input, options, current, window, failures, refresh: true, cancellationToken).ConfigureAwait(false);
            }
        }

        return Decide(input, options, window, generations, failures, "X5");
    }

    private static bool SharesClock(InstanceMoveGateInput input) =>
        ReferenceEquals(input.Time, input.Source.TimeProvider) && ReferenceEquals(input.Time, input.Destination.TimeProvider);

    private static GateFailure? CheckGateReaders(InstanceMoveGateInput input, GateWindow window)
    {
        if (!SharesClock(input))
        {
            return new GateFailure(KeyMoveGateIds.StartServerPreflight, "inconsistent_time_provider");
        }

        // The host refuses this at start. A primary change since can make the source enforce slots, so every gate checks it again,
        // the start check before the claim too, so no claim is taken for a source the move cannot use.
        if (input.SourceControlSplit)
        {
            return new GateFailure(CapabilitiesGate, "src:slots_enforced_with_untagged_prefix");
        }

        if (!window.AuthorizesTransition)
        {
            return null;
        }

        if (!input.DestinationBarrierAllowsAdmin)
        {
            return new GateFailure(CapabilitiesGate, "dst:destination_barrier_admin_required");
        }


        return input.DestinationClockRegressionBound is { } bound && bound >= TimeSpan.Zero
            ? null
            : new GateFailure(CapabilitiesGate, "dst:destination_clock_regression_bound_required");
    }

    private static async Task<bool> CheckStartInventoriesAsync(
        InstanceMoveGateInput input, StageDriverOptions options, GenerationPair generations, GateWindow window, List<GateFailure> failures, bool refresh, CancellationToken cancellationToken)
    {
        if (refresh && !await SameGenerationsAsync(input, generations, failures, cancellationToken).ConfigureAwait(false))
        {
            return false;
        }

        var (holdSource, holdDestination) = PairHolds(input);
        var (source, reusedSource) = await ReadInventoryAsync(input, window, RecordSide.Src, input.Settings.ForeignSourceKeyListingMaxBytes, SourceInventory, failures, new(refresh, Held: holdSource, DistinctMovable: input.Settings.NeedsDistinctBase, InPlaceAsBefore: !input.Settings.InPlaceEnabled, NameSamples: input.Settings.LogKeyNames, UnclaimedAsBefore: !input.Settings.UnclaimedEnabled), cancellationToken).ConfigureAwait(false);
        var (destination, reusedDestination) = await ReadInventoryAsync(input, window, RecordSide.Dst, null, DestinationEmpty, failures, new(refresh, Held: holdDestination), cancellationToken).ConfigureAwait(false);
        // The router writes the group's receiving streams and slot controls before any pend, so they are its own records at the start too.
        CheckInventories(input, source, destination, failures, allowStreams: true, window);
        if (failures.Count == 0 && source is not null && destination is not null)
        {
            CheckInventoryGeneration(source, generations.Src, "src", failures);
            CheckInventoryGeneration(destination, generations.Dst, "dst", failures);
        }

        if (failures.Count == 0 && source is not null &&
            await SameGenerationsAsync(input, generations, failures, cancellationToken).ConfigureAwait(false))
        {
            await CheckStartEvidenceAsync(input, options, generations, source, destination, window, failures, cancellationToken).ConfigureAwait(false);
        }

        return reusedSource || reusedDestination;
    }

    private static async Task CheckStartEvidenceAsync(
        InstanceMoveGateInput input, StageDriverOptions options, GenerationPair generations, InstanceInventory source, InstanceInventory? destination, GateWindow window, List<GateFailure> failures, CancellationToken cancellationToken)
    {
        window.IncludeClaimRead(input.Time, options);
        await CheckExclusivityAsync(input, source, destination, OwnStartClaim(input, window), failures, cancellationToken).ConfigureAwait(false);
        var excluded = failures.Count != 0;

        Func<CancellationToken, ValueTask<bool>> sourceConfirms;
        Func<CancellationToken, ValueTask<bool>> destinationConfirms;

        // A recovered pending start stored its modes before its first write, and records the ones it approved. A fresh one reads them beside the claims, so a refusal names both.
        if (window.Pending is { } pending)
        {
            await CheckStoredModesAsync(input, pending, failures, cancellationToken).ConfigureAwait(false);
            sourceConfirms = token => ResumedConfirmsAsync(input, pending, RecordSide.Src, token);
            destinationConfirms = token => ResumedConfirmsAsync(input, pending, RecordSide.Dst, token);
        }
        else
        {
            var (sourceSide, destinationSide) = await CheckReplicasAsync(input, generations, failures, cancellationToken).ConfigureAwait(false);
            window.Replicas = sourceSide is not null && destinationSide is not null ? (sourceSide.Change, destinationSide.Change) : null;
            sourceConfirms = _ => ValueTask.FromResult(sourceSide?.Change.Judged != ReplicaMode.Unconfirmed);
            destinationConfirms = _ => ValueTask.FromResult(destinationSide?.Change.Judged != ReplicaMode.Unconfirmed);

            // A durable start takes its proof from the reading that gave the mode: a later one could prove a side whose mode says no replica confirms.
            input = input with
            {
                Source = input.Source with { ReadWaitProof = _ => Task.FromResult(sourceSide?.Proof) },
                Destination = input.Destination with { ReadWaitProof = _ => Task.FromResult(destinationSide?.Proof) },
            };
        }

        if (excluded)
        {
            return;
        }

        var plainWritesDrained = await ReadAsync(OffGate, ReadPlainWritesAsync, failures).ConfigureAwait(false);
        input = input with { PlainWritesDrained = plainWritesDrained };
        var (src, dst) = await ReadStartSidesAsync(input, sourceConfirms, destinationConfirms, failures, cancellationToken).ConfigureAwait(false);
        var (srcView, dstView) = await ReadViewsAsync(input, failures, cancellationToken).ConfigureAwait(false);
        if (!await SameGenerationsAsync(input, generations, failures, cancellationToken).ConfigureAwait(false))
        {
            return;
        }

        var now = input.Time.GetUtcNow();
        CheckStartView(input, options, srcView, dstView?.View.State, RecordSide.Src, now, window, failures);
        CheckStartView(input, options, dstView, dstView?.View.State, RecordSide.Dst, now, window, failures);
        CheckCapabilityGenerations(input, generations, failures);
        failures.AddRange(InstanceCapabilityGates.Check(input));
        CheckReadingAge(src.Preflight, input.Source, RecordSide.Src, now, failures);
        CheckReadingAge(dst.Preflight, input.Destination, RecordSide.Dst, now, failures);
        CheckDurability(input, options, src, dst, generations, now, failures);
        window.Include(options, src, dst);

        Task<bool> ReadPlainWritesAsync()
        {
            var read = input.ReadPlainWritesDrained ?? throw new InstanceEvidenceException("plain_write_reader_unavailable");
            return read(cancellationToken);
        }
    }

    private static async Task<bool> CheckCopyInventoryAsync(
        InstanceMoveGateInput input, StageDriverOptions options, GenerationPair generations, GateWindow window, List<GateFailure> failures, bool refresh, CancellationToken cancellationToken)
    {
        var (holdSource, holdDestination) = window.AuthorizesTransition ? PairHolds(input) : default;
        // The copy gate uses no leftover, so it reads every kind as before its class existed and asks no expiry of them.
        var (source, reused) = await ReadInventoryAsync(input, window, RecordSide.Src, null, DrainGate, failures, new(refresh, Held: holdSource, InPlaceAsBefore: true, UnclaimedAsBefore: true, ForeignAsBefore: true), cancellationToken).ConfigureAwait(false);
        if (source is null)
        {
            return reused;
        }

        CheckInventoryGeneration(source, generations.Src, "src", failures);
        CheckHashSizes(input, source, failures);
        var destination = window.AuthorizesTransition
            ? await ReadCopyDestinationAsync(input, window, generations, source, holdDestination, failures, cancellationToken).ConfigureAwait(false)
            : null;
        if (failures.Count == 0)
        {
            await CheckCopyEvidenceAsync(input, options, generations, source, destination, window, failures, cancellationToken).ConfigureAwait(false);
        }

        return reused;
    }

    private static async Task<InstanceInventory?> ReadCopyDestinationAsync(
        InstanceMoveGateInput input, GateWindow window, GenerationPair generations, InstanceInventory source, bool held, List<GateFailure> failures, CancellationToken cancellationToken)
    {
        var (destination, _) = await ReadInventoryAsync(input, window, RecordSide.Dst, null, DestinationEmpty, failures, new(Refresh: true, input.Start.State.Identity, held), cancellationToken).ConfigureAwait(false);
        if (destination is not null)
        {
            CheckInventoryGeneration(destination, generations.Dst, "dst", failures);
            var allowStreams = InstanceCapabilityGates.NeedsStreams(input, source);
            CheckInventories(input, null, destination, failures, allowStreams, window);
        }

        return destination;
    }

    private static async Task CheckCopyEvidenceAsync(InstanceMoveGateInput input, StageDriverOptions options, GenerationPair generations, InstanceInventory source, InstanceInventory? destination, GateWindow window, List<GateFailure> failures, CancellationToken cancellationToken)
    {
        if (window.AuthorizesTransition)
        {
            window.IncludeClaimRead(input.Time, options);
            await CheckExclusivityAsync(input, source, destination, input.Start.State.Claim, failures, cancellationToken, requireOwn: true).ConfigureAwait(false);
            await CheckAuthoritativeStateAsync(input, window, failures, cancellationToken).ConfigureAwait(false);
        }

        var (src, dst) = await ReadStartSidesAsync(input, token => WritesWaitAsync(input, RecordSide.Src, token), token => WritesWaitAsync(input, RecordSide.Dst, token), failures, cancellationToken).ConfigureAwait(false);
        var drain = InstanceCapabilityGates.NeedsDrain(input, source);
        var checkFleet = window.AuthorizesTransition || drain;
        var (srcView, dstView) = checkFleet ? await ReadViewsAsync(input, failures, cancellationToken).ConfigureAwait(false) : default;
        if (!await SameGenerationsAsync(input, generations, failures, cancellationToken).ConfigureAwait(false))
        {
            return;
        }

        var now = input.Time.GetUtcNow();
        CheckCapabilityGenerations(input, generations, failures);
        failures.AddRange(InstanceCapabilityGates.Check(input));
        if (drain)
        {
            failures.AddRange(InstanceCapabilityGates.CheckDrain(input, source));
        }

        if (checkFleet)
        {
            var readiness = new CopyReadiness(drain, InstanceCapabilityGates.NeedsStreams(input, source));
            CheckCopyView(input, options, srcView, dstView?.View.State, RecordSide.Src, now, readiness, window, failures);
            CheckCopyView(input, options, dstView, dstView?.View.State, RecordSide.Dst, now, readiness, window, failures);
        }

        CheckReadingAge(src.Preflight, input.Source, RecordSide.Src, now, failures);
        CheckReadingAge(dst.Preflight, input.Destination, RecordSide.Dst, now, failures);
        CheckDurability(input, options, src, dst, generations, now, failures);
        await CheckWritesWaitAsync(input, window, failures, cancellationToken).ConfigureAwait(false);
        window.Include(options, src, dst);
    }

    private static bool ScannedAtLeastAgo(InstanceMoveGateInput input, DateTimeOffset? scannedAt, TimeSpan age) =>
        scannedAt is not { } at || input.Time.GetUtcNow() - at >= age;

    private static async Task<(bool Reused, DateTimeOffset? ScannedAt)> CheckCloseInventoryAsync(
        InstanceMoveGateInput input, StageDriverOptions options, GenerationPair generations, GateWindow window, List<GateFailure> failures, bool refresh, CancellationToken cancellationToken)
    {
        var (inventory, reused) = await ReadCloseInventoryAsync(input, options, window, failures, refresh, cancellationToken).ConfigureAwait(false);
        if (inventory is not null)
        {
            CheckInventoryGeneration(inventory, generations.Src, "src", failures);
            if (window.AuthorizesTransition)
            {
                await CheckCloseEvidenceAsync(input, options, generations, inventory, window, failures, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                CheckCloseResidue(input, input.Start.State, inventory, window, failures);
            }

            await SameGenerationsAsync(input, generations, failures, cancellationToken).ConfigureAwait(false);
        }

        return (reused, inventory?.ScannedAt);
    }

    private static async Task<(InstanceInventory? Inventory, bool Reused)> ReadCloseInventoryAsync(
        InstanceMoveGateInput input, StageDriverOptions options, GateWindow window, List<GateFailure> failures, bool refresh, CancellationToken cancellationToken)
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var group = input.Start.Group;
        var period = options.AdvertFresh / 3;
        var source = SampleCloseFlagsAsync(input.Source, group, period, window.AuthorizesTransition, stop.Token);
        var destination = SampleCloseFlagsAsync(input.Destination, group, period, window.AuthorizesTransition, stop.Token);
        try
        {
            return await ReadInventoryAsync(input, window, RecordSide.Src, null, KeyMoveGateIds.CloseInventory, failures, new(refresh, DistinctMovable: input.Settings.NeedsDistinctBase, UnclaimedAsBefore: !input.Settings.UnclaimedEnabled), cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            await stop.CancelAsync().ConfigureAwait(false);
            await Task.WhenAll(source, destination).ConfigureAwait(false);
        }
    }

    private static async Task SampleCloseFlagsAsync(InstanceMoveGateSide side, string group, TimeSpan period, bool authorizing, CancellationToken cancellationToken)
    {
        if (!authorizing || period < TimeSpan.FromMilliseconds(1) || side.ObserveCloseFlags is not { } observe)
        {
            return;
        }

        // An inventory can take longer than an advert lifetime. Keep sampling each fleet while it runs.
        using var timer = new PeriodicTimer(period, side.TimeProvider);
        try
        {
            do
            {
                await observe(group, cancellationToken).ConfigureAwait(false);
            }
            while (await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false));
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // The inventory finished or the caller cancelled.
        }
    }

    private static void CheckCloseResidue(InstanceMoveGateInput input, StateRecord state, InstanceInventory inventory, GateWindow window, List<GateFailure> failures)
    {
        var caches = input.Caches;
        // An in-place leftover that passed the safety test never fails the close, whatever the caps of the leader that runs it: a cache explains it, and the caps are not stored with the move.
        // An unclaimed key has no cache that explains it, so the close reads that kind with this leader's caps: with both at zero it is an invalid key, as before the kind existed, and so blocks the close; with a cap above zero it never fails the close.
        // Either kind only reports growth, and only when this leader's cap for it is above zero and the count passes it.
        window.Leftovers = InstanceLeftoverReport.Of(inventory, input.Settings.InPlaceCap(inventory.CapBase), atClose: true, unclaimedCap: input.Settings.UnclaimedCap(inventory.CapBase), foreignAccepted: input.Settings.AcceptForeignKeys, foreignCap: input.Settings.MaxForeignKeys);
        if (inventory.Invalid > CountOf(inventory.InvalidSetsByGroup, input.OtherGroups) || !CloseCachesKnown(input, state, inventory))
        {
            failures.Add(new GateFailure(KeyMoveGateIds.CloseInventory, "unclassified_source_residue"));
        }
        else if (caches.Any(cache => cache.MustKeep && inventory.Residue.GetValueOrDefault(cache.Cache) > 0))
        {
            failures.Add(new GateFailure(KeyMoveGateIds.CloseInventory, "noorigin_source_residue"));
        }
        // What is left is lost or refilled, so the cap only bounds its count. Treat the observed count as an upper estimate.
        else if (CloseGates.Inventory(state, inventory.Residue) is { } grown)
        {
            failures.Add(grown);
        }
    }

    // A key that one cache of another registered group owns is left for that group's own move.
    private static bool CloseCachesKnown(InstanceMoveGateInput input, StateRecord state, InstanceInventory inventory) =>
        state.CacheIds.ToHashSet(StringComparer.Ordinal).SetEquals(input.Caches.Select(cache => cache.Cache)) &&
        state.CacheIds.All(cache => state.Residue?.ContainsKey(cache) == true) &&
        inventory.Residue.Keys.All(cache => state.CacheIds.Contains(cache) || input.OtherCaches.Contains(cache)) && inventory.Residue.Values.Sum() == inventory.Movable;

    private static void CheckCapabilityGenerations(InstanceMoveGateInput input, GenerationPair generations, List<GateFailure> failures)
    {
        if (input.Source.CapabilityGeneration != generations.Src || input.Destination.CapabilityGeneration != generations.Dst)
        {
            failures.Add(new GateFailure(CapabilitiesGate, "capability_generation_mismatch"));
        }
    }

    private static void CheckRegistration(InstanceMoveGateInput input, StateRecord? pending, List<GateFailure> failures)
    {
        var start = input.Start;
        if (start.Advertised.Count == 0 || start.Advertised.Any(node => node.Bypasses || !node.Has(InstanceMoveRegistrationEvidence.OldLibraryRemoved)))
        {
            failures.Add(new GateFailure(OldLibraryGate,"library_only_registration_missing"));
        }

        if (start.Advertised.Count == 0 || start.Advertised.Any(node => !node.Has(InstanceMoveRegistrationEvidence.SlotIndependent)))
        {
            failures.Add(new GateFailure(SlotIndependenceGate,"slot_independence_missing"));
        }

        if (!input.KeySpacesValid || !start.State.CacheIds.ToHashSet(StringComparer.Ordinal).SetEquals(input.Caches.Select(cache => cache.Cache)))
        {
            failures.Add(new GateFailure(KeySpacesGate,"key_spaces_unverified"));
        }

        if (!input.PlainWritesDrained || start.State is not { State: KeyMoveStates.Off, Durable: true, NPop: 0, HoldAuto.Length: 0, HoldOp.Length: 0 }
            || start.Advertised.Any(node => !node.Acknowledges(start.Group, start.State) && !node.Follows(start.Group, pending)))
        {
            failures.Add(new GateFailure(OffGate,"off_identity_or_plain_writes_unsettled"));
        }
    }

    private static async Task CheckExclusivityAsync(
        InstanceMoveGateInput input, InstanceInventory source, InstanceInventory? destination, string? ownClaim, List<GateFailure> failures, CancellationToken cancellationToken, bool requireOwn = false)
    {
        var claimGroups = await ReadAsync(PriorMove, () => CheckClaimsAsync(input, ownClaim, requireOwn, failures, cancellationToken), failures).ConfigureAwait(false) ?? [];
        await ReadAsync(OtherGroups, () => CheckPeersAsync(input with { OtherGroups = [.. input.OtherGroups, .. claimGroups] }, source, destination, failures, cancellationToken), failures).ConfigureAwait(false);
    }

    private static async Task<IReadOnlyList<string>> CheckClaimsAsync(InstanceMoveGateInput input, string? ownClaim, bool requireOwn, List<GateFailure> failures, CancellationToken cancellationToken)
    {
        var (source, destination) = await ReadClaimsAsync(input, cancellationToken).ConfigureAwait(false);
        var groups = input.PriorGroups.ToHashSet(StringComparer.Ordinal);
        var moves = source.Moves.Where(move => IsPriorMove(move.Key, groups)).ToArray();
        if (source.Malformed || destination.Malformed || source.Live.Any(move => !MatchesOwnClaim(move, $"im:{input.Start.Group}", ownClaim)) ||
            destination.Live.Any(move => !MatchesOwnClaim(move, $"imd:{input.Start.Group}", ownClaim)) ||
            moves.Concat(destination.Moves.Where(move => IsPriorMove(move.Key, groups))).Any(move => !ClosedAtS5(move.Value)) ||
            !PriorGroupsMatch(input.PriorGroups, moves))
        {
            failures.Add(new GateFailure(PriorMove, "closed_swept_claims_required"));
        }

        if (requireOwn && !HasExactOpenClaims(source, destination, input.Start.Group, ownClaim))
        {
            failures.Add(new GateFailure(PriorMove, "own_claim_missing"));
        }

        if (source.Live.Concat(destination.Live).Any(move => IsFormatMove(move.Key)))
        {
            failures.Add(new GateFailure(FormatMove, "format_move_live"));
        }

        return [.. source.Moves.Keys.Concat(destination.Moves.Keys).Select(field => ClaimGrammar.ValidField(field)!.Value.Group)];
    }

    // The group's own pend is its own: the claim of the pending state or of the target, or else the token an earlier pass stored before its PEND.
    private static string? OwnStartClaim(InstanceMoveGateInput input, GateWindow window) =>
        window.Pending?.Claim ?? window.Target?.Claim ?? (input.Start.State.Field(StateFields.PendToken) is { Length: > 0 } stored ? stored : null);

    private static bool MatchesOwnClaim(KeyValuePair<string, ClaimValue> move, string field, string? token) =>
        !string.IsNullOrEmpty(token) && move.Key == field && move.Value.Token == token && move.Value.Descriptor == "inst";

    private static bool HasExactOpenClaims(ClaimRecord source, ClaimRecord destination, string group, string? token) =>
        !source.Malformed && !destination.Malformed && HasOpenClaim(source, $"im:{group}", token) && HasOpenClaim(destination, $"imd:{group}", token);

    private static bool HasOpenClaim(ClaimRecord record, string field, string? token) =>
        record.Moves.TryGetValue(field, out var value) && value.Status == ClaimGrammar.Open && MatchesOwnClaim(new(field, value), field, token);

    private static async Task<(ClaimRecord Source, ClaimRecord Destination)> ReadClaimsAsync(InstanceMoveGateInput input, CancellationToken cancellationToken)
    {
        var readSource = input.Source.ReadClaim ?? throw new InstanceEvidenceException("src:claim_reader_unavailable");
        var readDestination = input.Destination.ReadClaim ?? throw new InstanceEvidenceException("dst:claim_reader_unavailable");
        var source = await readSource(cancellationToken).ConfigureAwait(false);
        var destination = await readDestination(cancellationToken).ConfigureAwait(false);
        return (source, destination);
    }

    private static bool IsPriorMove(string field, HashSet<string> groups) =>
        ClaimGrammar.ValidField(field) is { Kind: "rt" or "fm" } parsed && groups.Contains(parsed.Group);

    private static bool IsFormatMove(string field) => ClaimGrammar.ValidField(field) is { Kind: "fm" };

    private static bool ClosedAtS5(ClaimValue claim) =>
        claim.Status == ClaimGrammar.Closed && claim.Cert.EndsWith(":" + KeyMoveStates.Done, StringComparison.Ordinal);

    private static bool PriorGroupsMatch(IReadOnlyList<string> groups, IReadOnlyList<KeyValuePair<string, ClaimValue>> moves)
    {
        var certified = moves.Select(move => ClaimGrammar.ValidField(move.Key)!.Value.Group).ToHashSet(StringComparer.Ordinal);
        return groups.Count != 0 && certified.SetEquals(groups) &&
            moves.Any(move => ClaimGrammar.ValidField(move.Key) is { Kind: "rt" });
    }

    private static async Task CheckPeersAsync(
        InstanceMoveGateInput input, InstanceInventory? source, InstanceInventory? destination, List<GateFailure> failures, CancellationToken cancellationToken)
    {
        var peers = input.OtherGroups.Concat(input.PriorGroups).Concat(source?.StateGroups ?? []).Concat(destination?.StateGroups ?? []);
        foreach (var batch in peers.Distinct(StringComparer.Ordinal).Where(group => group != input.Start.Group).Chunk(32))
        {
            var open = await Task.WhenAll(batch.Select(group => CheckPeerAsync(input, group, cancellationToken))).ConfigureAwait(false);
            failures.AddRange(open.OfType<GateFailure>());
        }
    }

    private static async Task<GateFailure?> CheckPeerAsync(InstanceMoveGateInput input, string group, CancellationToken cancellationToken)
    {
        var source = input.Source.ReadState(group, cancellationToken);
        var destination = input.Destination.ReadState(group, cancellationToken);
        var states = await Task.WhenAll(source, destination).ConfigureAwait(false);
        return states.Any(Unfinished) ? new GateFailure(OtherGroups, group) : null;
    }

    private static bool Unfinished(StateRecord? state) => state switch
    {
        null => false,
        { State: KeyMoveStates.Off, Durable: true, NPop: 0, HoldAuto.Length: 0, HoldOp.Length: 0 } => state.Field(StateFields.ColdStart).Length != 0,
        { State: KeyMoveStates.Done, Durable: true } => state.Swept != state.Id,
        _ => true,
    };

    private static void CheckInventories(
        InstanceMoveGateInput input, InstanceInventory? source, InstanceInventory? destination, List<GateFailure> failures, bool allowStreams, GateWindow? window = null)
    {
        if (source is not null)
        {
            CheckSourceKeys(input.Settings, source with { Invalid = source.Invalid - CountOf(source.InvalidSetsByGroup, input.OtherGroups) }, failures, window);
            failures.AddRange(InstanceCapabilityGates.CheckDrain(input, source));
            CheckHashSizes(input, source, failures);
        }

        // The gate let the transition commit onto a destination with no checkpoint, so one found past the marker of a transition that writes one is its own.
        var ownCheckpoint = window?.Pending is { HasBegunCommit: true } pending && InstanceWitness.NeedsCheckpoint(pending);
        if (destination is not null && DestinationNotEmpty(destination, input.Start.Group, allowStreams, ownCheckpoint, input.OtherGroups, input.OtherCaches) is { } empty)
        {
            failures.Add(empty);
        }
    }

    // The source inventory against the foreign key approval, the leftover caps and the foreign key limit. With no cap, the read has already classified a leftover as the invalid or foreign key it was before the class existed.
    private static void CheckSourceKeys(InstanceMoveGateSettings settings, InstanceInventory source, List<GateFailure> failures, GateWindow? window)
    {
        var report = InstanceLeftoverReport.Of(source, settings.InPlaceCap(source.CapBase), atClose: false, settings.LogKeyNames ? LoggedKeyNames : 0, settings.UnclaimedCap(source.CapBase), settings.AcceptForeignKeys, settings.MaxForeignKeys);
        var counted = source;
        if (!settings.InPlaceEnabled)
        {
            counted = counted.WithInPlaceLeftoversAsBefore();
        }

        if (!settings.UnclaimedEnabled)
        {
            counted = counted.WithUnclaimedLeftoversAsBefore();
        }

        if (!settings.AcceptForeignKeys)
        {
            counted = counted.WithForeignLeftoversAsBefore();
        }

        // A leftover with no expiry is no leftover the start may tolerate when it asks for one, whatever the caps say; its count is on the gate line.
        var noExpiry = settings.RequireExpiry && ((settings.InPlaceEnabled && report.NoTtl > 0) || (settings.UnclaimedEnabled && report.UnclaimedNoTtl > 0) || report.ForeignNoTtl > 0);
        if (counted.Invalid > 0 || noExpiry || !settings.MatchesForeignSourceKeys(counted))
        {
            failures.Add(new GateFailure(SourceInventory, $"invalid={counted.Invalid},foreign_source_keys={counted.ForeignSourceKeys.Count},{report.Counts},listing={counted.ForeignSourceKeyListingSha256 ?? "not_collected"}"));
        }

        if (settings.InPlaceEnabled && report.InPlace > report.Cap)
        {
            failures.Add(new GateFailure(SourceInventory, $"{InstanceLeftoverReport.OverCapReason}:{report.Detail}"));
        }

        if (settings.UnclaimedEnabled && report.Unclaimed > report.UnclaimedCap)
        {
            failures.Add(new GateFailure(SourceInventory, $"{InstanceLeftoverReport.UnclaimedOverCapReason}:{report.Detail}"));
        }

        if (report.Foreign > report.ForeignCap)
        {
            failures.Add(new GateFailure(SourceInventory, $"{InstanceLeftoverReport.ForeignOverCapReason}:{report.Detail}"));
        }

        window?.Leftovers = report;
    }

    private static void CheckHashSizes(InstanceMoveGateInput input, InstanceInventory source, List<GateFailure> failures)
    {
        var tooLarge = input.Caches.Where(cache => cache.MaxHashFields > 0).Sum(cache => source.HashTooLarge.GetValueOrDefault(cache.Cache));
        if (tooLarge > 0)
        {
            failures.Add(new GateFailure(KeyMoveGateIds.StartHashTooLarge, string.Create(CultureInfo.InvariantCulture, $"src:hash_too_large={tooLarge}")));
        }
    }

    private static void CheckReadingAge(InstanceMovePreflight? evidence, InstanceMoveGateSide side, RecordSide role, DateTimeOffset now, List<GateFailure> failures)
    {
        if (evidence is not null && !ReadingsAreCurrent(evidence.Primaries, side.Capabilities, role, now))
        {
            failures.Add(new GateFailure(KeyMoveGateIds.StartServerPreflight, $"{SideCapabilities.Label(role)}:missing_stale_or_mislabelled_reading"));
        }
    }

    private static async Task<InstanceMovePreflight?> ReadPreflightAsync(
        InstanceMoveGateSide side, RecordSide role, Func<CancellationToken, ValueTask<bool>> confirms, List<GateFailure> failures, CancellationToken cancellationToken)
    {
        var label = SideCapabilities.Label(role);
        var evidence = await ReadAsync(KeyMoveGateIds.StartServerPreflight, JudgedAsync, failures, label).ConfigureAwait(false);
        if (evidence is null)
        {
            return null;
        }

        var result = evidence.ToResult();
        if (StartGates.Server(result) is { } server)
        {
            failures.Add(server with { Reason = $"{label}:{server.Reason}" });
            return null;
        }

        return evidence;

        async Task<InstanceMovePreflight> JudgedAsync() =>
            await PreflightChecker.WithReplicaVerdictsAsync(await side.ReadPreflight(cancellationToken).ConfigureAwait(false), ConfirmsAsync).ConfigureAwait(false);

        ValueTask<bool> ConfirmsAsync() => confirms(cancellationToken);
    }

    private static bool ReadingsAreCurrent(IReadOnlyList<InstancePrimaryReading> readings, SideCapabilities? capabilities, RecordSide role, DateTimeOffset now) =>
        capabilities is { Masters.Count: > 0 } && readings.Count == capabilities.Masters.Count &&
        readings.All(reading => reading.Side == role && reading.At <= now && now - reading.At <= ReadingMaxAge) &&
        capabilities.Masters.All(master => readings.Any(reading => EndPointMatch.Same(reading.Endpoint, master.EndPoint)));

    // The two sides' scans count as one: a finished side is held while the other runs, so a refresh restarts only a side the pair does not carry.
    private static (bool Src, bool Dst) PairHolds(InstanceMoveGateInput input) =>
        StartRound.Pair(input.Source.InventorySpan?.Invoke(), input.Destination.InventorySpan?.Invoke(), input.Time);

    // Before the start (a fresh start, with no pending record) no record holds the allowed keys, and the inventory leaves out what this node's settings name, which the start gate has just validated.
    // From the start on, the keys the start stored with the move are the only ones left out, so a leader with other settings reads the inventory the start approved;
    // a started move whose stored keys cannot be read has no inventory at all.
    private static async Task<(InstanceInventory? Inventory, bool Reused)> ReadInventoryAsync(
        InstanceMoveGateInput input, GateWindow window, RecordSide role, long? listingBudget, string gate, List<GateFailure> failures, GateInventoryRead request, CancellationToken cancellationToken)
    {
        // The gate has read the record before any inventory; a started move, a recovered pending start included, with no readable record leaves the gate touching nothing.
        // Only a fresh start has no record, and its inventory leaves out what this node's settings name.
        if (window.Allowed is null && (window.Pending is not null || input.Start.State.State != KeyMoveStates.Off))
        {
            failures.Add(new GateFailure(gate, InstanceMover.AllowedKeysWait));
            return (null, false);
        }

        var side = role == RecordSide.Src ? input.Source : input.Destination;
        return await ReadAsync(gate, () => side.Inventory(listingBudget, request with { Allowed = window.Allowed }, cancellationToken), failures).ConfigureAwait(false);
    }

    /// <summary>Reads the move's record from both instances into the window, so every later check and the approval rest on the one set; the failure of a started move whose record is missing, unreadable or different on either instance. A fresh start has no record and is not checked here.</summary>
    private static async Task<GateFailure?> LoadAllowedKeysAsync(InstanceMoveGateInput input, GateWindow window, string gate, CancellationToken cancellationToken)
    {
        if (window.Pending is null && input.Start.State.State == KeyMoveStates.Off)
        {
            return null;
        }

        var failures = new List<GateFailure>();
        window.Allowed = input.AllowedRecords is { } records
            ? await ReadAsync(gate, () => records.ReadAsync(input.Start.Group, cancellationToken), failures).ConfigureAwait(false)
            : null;
        if (failures.Count > 0)
        {
            return failures[0];
        }

        return window.Allowed is null ? new GateFailure(gate, InstanceMover.AllowedKeysWait) : null;
    }

    private static Task<bool> ReadAsync(string gate, Func<Task> read, List<GateFailure> failures, string? side = null) =>
        ReadAsync(
            gate,
            async () =>
            {
                await read().ConfigureAwait(false);
                return true;
            },
            failures,
            side);

    private static async Task<T?> ReadAsync<T>(string gate, Func<Task<T>> read, List<GateFailure> failures, string? side = null)
    {
        try
        {
            return await read().ConfigureAwait(false);
        }
        catch (InstanceForeignSourceKeyListingLimitException ex)
        {
            failures.Add(new GateFailure(gate, ex.Message));
        }
        catch (Exception ex) when (ex is RedisException or RedisCommandException or TimeoutException or FormatException or InvalidCastException or OverflowException
            or InvalidOperationException or ArgumentException or IOException)
        {
            var reason = Reason(ex);
            failures.Add(new GateFailure(gate, side is null ? reason : $"{side}:{reason}"));
        }

        return default;
    }
}
