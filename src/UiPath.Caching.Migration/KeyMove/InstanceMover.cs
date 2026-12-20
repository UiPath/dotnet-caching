using System.Runtime.ExceptionServices;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Moves one group's keys between the two instances of the copying state, one scan page per step: forward from the in-place keys on the source to the standard keys on the destination, in reverse back. A clean confirming pass that moved nothing is the drain certificate.</summary>
internal sealed class InstanceMover
{
    internal const string RestartedAlert = "instance_mover_restarted";
    internal const string StateStop = "state";
    internal const string HeldWait = "held";
    internal const string AllowedKeysWait = "allowed_keys_unreadable:abort_the_move_and_start_it_again";
    internal const string GenerationWait = "generation_unknown";
    internal const string PrimariesWait = "primaries_unknown";
    internal const string UnavailableWait = "unavailable";
    internal const string ConnectionRestart = "connection";
    internal const string RolledRestart = "rolled";
    internal const string GenerationRestart = "generation";
    internal const string UnavailableAlert = "instance_mover_unavailable";
    internal const string AllowedKeysAlert = "instance_allowed_keys_unreadable";
    internal const string LibrarySetAlert = "instance_library_set_changed";
    internal const string LibrarySetWait = "library_set_changed:abort_the_move_and_start_it_again";
    internal const string TargetDiffersAlert = "instance_target_differs";

    internal const string AmbiguousLibraryKeyAlert = "instance_library_key_ambiguous";
    internal const string HashRefusedAlert = "instance_hash_refused";
    private const string InstanceRunner = "instance";
    private const string PaceUnitPrefix = "instance:";

    private readonly string _group;
    private readonly InstanceWitness _witness;
    private readonly InstanceMoverSides _sides;
    private readonly MoveScan[] _scans;
    private readonly Func<CancellationToken, Task<StateRecord?>> _readState;
    private readonly InstanceHeadroomGuard _headroom;
    private readonly InstanceMoverOptions _options;
    private readonly KeyProgress _progress;
    private readonly InstancePromotionOptions _promotion;
    private readonly InstanceMoverPace? _pace;
    private readonly string _paceUnit;
    private Pass? _pass;
    private bool _paid;
    private int _unavailable;
    private bool _differing;
    private bool _hashRefusing;
    private string? _unreadableAlerted;
    private string? _libraryAlerted;

    public InstanceMover(
        string group,
        InstanceWitness witness,
        InstanceMoverSides sides,
        IReadOnlyList<MoveScan> scans,
        Func<CancellationToken, Task<StateRecord?>> readState,
        InstanceHeadroomGuard headroom,
        InstanceMoverOptions options)
    {
        ArgumentException.ThrowIfNullOrEmpty(group);
        ArgumentNullException.ThrowIfNull(scans);
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _group = group;
        _witness = witness ?? throw new ArgumentNullException(nameof(witness));
        _sides = sides ?? throw new ArgumentNullException(nameof(sides));
        _scans = [.. scans];
        _readState = readState ?? throw new ArgumentNullException(nameof(readState));
        _headroom = headroom ?? throw new ArgumentNullException(nameof(headroom));
        _options = options;
        _progress = new KeyProgress(group, InstanceRunner);
        _pace = options.Pace;
        _paceUnit = PaceUnitPrefix + group;
        _promotion = _pace is { } pace ? options.Promotion with { Published = bytes => pace.Rate.Owe(_paceUnit, bytes) } : options.Promotion;
        ScanPlan = MoveScan.HashOf(_scans);
    }

    private enum KeyResult
    {
        Moved,
        Settled,
        Rolled,
        Held,
        Failed,
    }

    /// <summary>The hash of the scans every pass walks, which a certificate carries.</summary>
    public string ScanPlan { get; }

    /// <summary>The certificate of the last clean confirming pass; null once a pass restarts, fails or moves a key, or the identity changes.</summary>
    public InstanceDrainCertificate? Certificate { get; private set; }

    /// <summary>Runs one step: reads the state, checks the headroom of the side the copy writes to, then scans one page and promotes its keys.</summary>
    public async Task<InstanceMoverStep> RunOnceAsync(CancellationToken cancellationToken)
    {
        try
        {
            var step = await StepAsync(cancellationToken).ConfigureAwait(false);
            _unavailable = 0;
            return step;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            // An unreachable instance keeps the pass; a failover behind it shows as a change at the next step. A lasting error, such as an ACL
            // that refuses SCAN, is reported once when it has lasted the set number of steps.
            if (++_unavailable == _options.UnavailableAlertSteps)
            {
                _options.Report?.Invoke(UnavailableAlert, $"{_group}:{ex.GetType().Name}");
            }

            return InstanceMoverStep.Waiting(UnavailableWait);
        }
    }

    /// <summary>Drops the pass and the certificate. The host calls it between steps, never while one runs, when this node loses the leader lease, so a later lease starts a full pass.</summary>
    public void Reset()
    {
        Drop();
        _progress.Stop();
    }

    private static KeyResult Classify(InstancePromotionOutcome outcome) => outcome switch
    {
        InstancePromotionOutcome.Moved or InstancePromotionOutcome.SourceRetired or InstancePromotionOutcome.MarkerCleaned => KeyResult.Moved,
        InstancePromotionOutcome.SourceAbsent or InstancePromotionOutcome.Expired => KeyResult.Settled,
        InstancePromotionOutcome.SourceRolled or InstancePromotionOutcome.TargetRolled => KeyResult.Rolled,
        InstancePromotionOutcome.Held => KeyResult.Held,
        _ => KeyResult.Failed,
    };

    private static bool IsMovingState([NotNullWhen(true)] StateRecord? state) =>
        state is { Durable: true, State: KeyMoveStates.Copying, MoveId: not null, Direction: MoverPasses.Forward or MoverPasses.Reverse }
        || (state is { MoveId: not null } && InstanceWitness.IsSweepState(state));

    private static RecordSide Other(RecordSide side) => side == RecordSide.Src ? RecordSide.Dst : RecordSide.Src;

    // The side the copy writes to: the destination forward, the source in reverse.
    private static RecordSide Target(StateRecord state) => state.Direction == MoverPasses.Reverse ? RecordSide.Src : RecordSide.Dst;

    private async Task<InstanceMoverStep> StepAsync(CancellationToken cancellationToken)
    {
        var state = await _readState(cancellationToken).ConfigureAwait(false);
        if (!IsMovingState(state))
        {
            Drop();
            _progress.Stop();
            return InstanceMoverStep.Stopped(StateStop);
        }

        if (state.HoldOp.Length != 0 || state.HoldAuto.Length != 0)
        {
            return InstanceMoverStep.Waiting(HeldWait);
        }

        // Nothing of a library cache is copied or deleted under a set other than the one the start approved; the abort stays open to the planner.
        if (!LibrarySetHolds(state))
        {
            Drop();
            return LibrarySetChanged(state);
        }

        if (await PauseReasonAsync(state, cancellationToken).ConfigureAwait(false) is { } paused)
        {
            return InstanceMoverStep.Waiting(paused);
        }

        // The stored keys are read again with every state: a pass keeps going only while they are the ones it began with, and a record that no longer reads stops it.
        if (InstanceAllowedKeys.Persisted(state) is not { } stored)
        {
            Drop();
            return Unreadable(state);
        }

        var pass = _pass is { } held && held.StateId == state.Id && held.Allowed?.Signature == stored.Signature ? held : null;
        if (pass is null)
        {
            Drop();
            var begun = await BeginAsync(state, confirming: false, restarts: 0, cancellationToken).ConfigureAwait(false);
            if (begun.Pass is not { } fresh)
            {
                return InstanceMoverStep.Waiting(begun.Wait);
            }

            _pass = pass = fresh;
        }

        if (RestartReason(pass) is { } why)
        {
            return await RestartAsync(pass, state, why, cancellationToken).ConfigureAwait(false);
        }

        // An empty plan, a group with no string cache, ends each pass at once.
        return pass.Ended || _scans.Length == 0 ? await EndAsync(pass, state, cancellationToken).ConfigureAwait(false) : await PageAsync(pass, state, cancellationToken).ConfigureAwait(false);
    }

    // The rate's health reading moves its pace but never holds the mover; the sweep only deletes, so it never waits for room.
    private async Task<string?> PauseReasonAsync(StateRecord state, CancellationToken cancellationToken)
    {
        if (_pace is { } pace)
        {
            await pace.Rate.EvaluateAsync(_paceUnit, cancellationToken).ConfigureAwait(false);
        }

        return state.State == KeyMoveStates.Done ? null : await _headroom.PauseReasonAsync(Target(state), cancellationToken).ConfigureAwait(false);
    }

    // Charges the keys and the bytes published since the last charge, then waits it out; what is left is asked of the rate after each slice, so a reload moves the end.
    // A delay waits whole milliseconds and sets no timer under one, so the loop ends below one millisecond and the rate carries the rest into the next reservation.
    // A wait of more than one slice is checked after each slice; a shorter one reads no state. A stop keeps the reservation, so the next step waits out what is left of it.
    private async Task<InstanceMoverStep?> PaceAsync(InstanceMoverPace pace, StateRecord state, int keys, CancellationToken cancellationToken)
    {
        TimeSpan delay;
        if (_paid)
        {
            delay = pace.Rate.Remaining(_paceUnit) ?? TimeSpan.Zero;
        }
        else
        {
            var bytes = pace.Rate.TakeDebt(_paceUnit);
            if (keys == 0 && bytes == 0)
            {
                return null;
            }

            delay = pace.Rate.Reserve(_paceUnit, keys, bytes);
        }

        _paid = true;
        var sliced = false;
        while (delay.Ticks >= TimeSpan.TicksPerMillisecond)
        {
            var full = delay >= pace.Slice;
            var slice = full ? pace.Slice : delay;
            await Task.Delay(slice, pace.Time, cancellationToken).ConfigureAwait(false);
            delay = pace.Rate.Remaining(_paceUnit) ?? delay - slice;
            sliced |= full;
            if (sliced && await RecheckAsync(pace, state, cancellationToken).ConfigureAwait(false) is { } stop)
            {
                return stop;
            }
        }

        _paid = false;
        return null;
    }

    // A long wait stops on a lost lease, a new state, a hold or low headroom, as the checks before a key would; the cursor stays.
    private async Task<InstanceMoverStep?> RecheckAsync(InstanceMoverPace pace, StateRecord state, CancellationToken cancellationToken)
    {
        if (pace.Leads is { } leads && !leads())
        {
            return InstanceMoverStep.Moving;
        }

        var now = await _readState(cancellationToken).ConfigureAwait(false);
        if (!IsMovingState(now) || now.Id != state.Id || InstanceAllowedKeys.Persisted(now)?.Signature != InstanceAllowedKeys.Persisted(state)?.Signature)
        {
            return InstanceMoverStep.Moving;
        }

        if (now.HoldOp.Length != 0 || now.HoldAuto.Length != 0)
        {
            return InstanceMoverStep.Waiting(HeldWait);
        }

        return await PauseReasonAsync(now, cancellationToken).ConfigureAwait(false) is { } paused ? InstanceMoverStep.Waiting(paused) : null;
    }

    // The signature of the library caches the start approved is the one this node registers; a move with no library caches stores none and registers none.
    private bool LibrarySetHolds(StateRecord state) => state.Field(StateFields.LibrarySignature) == (_options.LibrarySignature ?? string.Empty);

    private InstanceMoverStep LibrarySetChanged(StateRecord state)
    {
        if (_libraryAlerted != state.Id)
        {
            _libraryAlerted = state.Id;
            ReportLibrarySetChanged(state);
        }

        return InstanceMoverStep.Waiting(LibrarySetWait);
    }

    private void ReportLibrarySetChanged(StateRecord state) =>
        _options.Report?.Invoke(LibrarySetAlert, $"{_group}:{state.Id}:{(state.Field(StateFields.LibrarySignature).Length == 0 ? "none_approved" : "differs")}");

    private InstanceMoverStep Unreadable(StateRecord state)
    {
        if (_unreadableAlerted != state.Id)
        {
            _unreadableAlerted = state.Id;
            _options.Report?.Invoke(AllowedKeysAlert, $"{_group}:{state.Id}:missing_or_unreadable");
        }

        return InstanceMoverStep.Waiting(AllowedKeysWait);
    }

    private void Drop()
    {
        _pass = null;
        Certificate = null;
        _differing = false;
        _hashRefusing = false;
    }

    // The marks come first, so a change during the reads below restarts the pass at once.
    private async Task<(Pass? Pass, string Wait)> BeginAsync(StateRecord state, bool confirming, int restarts, CancellationToken cancellationToken, GenerationPair? generations = null)
    {
        // The allowed keys are the ones the start stored with the move. A record that is missing or unreadable leaves the mover touching nothing.
        if (InstanceAllowedKeys.Persisted(state) is not { } allowed)
        {
            _ = Unreadable(state);
            return (null, AllowedKeysWait);
        }

        var marks = Marks();
        if ((generations ?? await _sides.Generations.ReadPairAsync(cancellationToken).ConfigureAwait(false)) is not { } start)
        {
            return (null, GenerationWait);
        }

        var side = state.Direction == MoverPasses.Reverse ? RecordSide.Dst : RecordSide.Src;
        var units = await _sides.Primaries(side, cancellationToken).ConfigureAwait(false);
        if (units.Count == 0)
        {
            return (null, PrimariesWait);
        }

        _progress.Begin(full: state.State != KeyMoveStates.Done);
        return (new Pass(state, side, confirming, restarts, start, marks, [.. units]) { Allowed = allowed }, string.Empty);
    }

    private PassMarks Marks() => new(
        _sides.Changes.SourceCurrent, _sides.Changes.DestinationCurrent, _sides.Rolls.Count(_group, RecordSide.Src), _sides.Rolls.Count(_group, RecordSide.Dst));

    private string? RestartReason(Pass pass)
    {
        if (pass.PendingRestart is { } pending)
        {
            return pending;
        }

        var now = Marks();
        if (now.SrcChanges != pass.Marks.SrcChanges || now.DstChanges != pass.Marks.DstChanges)
        {
            return ConnectionRestart;
        }

        return now.SrcRolls != pass.Marks.SrcRolls || now.DstRolls != pass.Marks.DstRolls ? RolledRestart : null;
    }

    private async Task<InstanceMoverStep> RestartAsync(Pass pass, StateRecord state, string why, CancellationToken cancellationToken)
    {
        Certificate = null;
        if (pass.PendingRestart is null)
        {
            _options.Report?.Invoke(RestartedAlert, $"{_group}:{why}");
        }

        var (next, wait) = await BeginAsync(state, pass.Confirming, pass.Restarts + 1, cancellationToken).ConfigureAwait(false);
        if (next is null)
        {
            // The pass stays, marked, so the restart is taken again once the reading is back.
            pass.PendingRestart = why;
            return InstanceMoverStep.Waiting(wait);
        }

        _pass = next;
        return InstanceMoverStep.Moving;
    }

    private async Task<InstanceMoverStep> PageAsync(Pass pass, StateRecord state, CancellationToken cancellationToken)
    {
        var view = _sides.View(pass.Side);
        var scan = _scans[pass.Scan];
        // The delete-only sweep can cover more of the keyspace per step without increasing the copy guard's exposure.
        var count = _options.ScanCount ?? (state.State == KeyMoveStates.Done ? InstanceMoverOptions.SweepScanCount : InstanceMoverOptions.CopyScanCount);
        var page = await view.ScanPageAsync(pass.Units[pass.Unit], scan, pass.Cursor, count, cancellationToken).ConfigureAwait(false);
        var candidates = Candidates(pass, view, page.Keys);

        var index = 0;
        while (index < candidates.Count)
        {
            // Asked before each chunk, and before each key near the limit, so the bytes copied between two readings stay within one page and within one key near the limit.
            // A pause keeps the cursor: the page is scanned again, and a key promoted twice is promoted once.
            if (await PauseReasonAsync(state, cancellationToken).ConfigureAwait(false) is { } paused)
            {
                return InstanceMoverStep.Waiting(paused);
            }

            var width = state.State != KeyMoveStates.Done && _headroom.IsNearReserve(Target(state))
                ? 1
                : Math.Min(_options.KeyConcurrency, candidates.Count - index);
            if (await MoveChunkAsync(pass, state, scan, candidates, index, width, cancellationToken).ConfigureAwait(false) is { } stop)
            {
                return stop;
            }

            index += width;
        }

        pass.Advance(page.Cursor, _scans.Length);
        return pass.Ended ? await EndAsync(pass, state, cancellationToken).ConfigureAwait(false) : InstanceMoverStep.Moving;
    }

    private List<string> Candidates(Pass pass, InstanceSide view, RedisKey[] keys)
    {
        var candidates = new List<string>(keys.Length);
        HashSet<string>? seen = null;
        foreach (var key in keys)
        {
            if (!view.TryGetOwnedLogicalKey(key, out var logical) || Skips(pass, logical) || pass.Allowed!.Covers(_sides, pass.Side, key, logical))
            {
                continue;
            }

            if ((seen ??= [with(StringComparer.Ordinal)]).Add(logical))
            {
                candidates.Add(logical);
            }
        }

        return candidates;
    }

    // A key only other groups own is theirs to move. A key shared across groups is moved by none, so it fails the pass.
    private bool Skips(Pass pass, string logical)
    {
        var ownership = _options.Ownership?.Invoke(logical) ?? InstanceKeyOwnership.Group;
        if (ownership == InstanceKeyOwnership.Shared)
        {
            // A library cache and another cache of a group claiming one key is the ambiguity the delete refuses, whatever the groups: it is reported here as well, since this key is never offered to the move.
            if (_options.Retires is { } retires && retires(logical) is null)
            {
                ReportAmbiguousLibraryKey(logical);
            }

            Fail(pass);
        }

        return ownership != InstanceKeyOwnership.Group;
    }

    // Null goes on with the page. Strings and hashes move; a key of another kind in the plan stays and fails the pass.
    private async Task<InstanceMoverStep?> MoveChunkAsync(
        Pass pass, StateRecord state, MoveScan scan, List<string> candidates, int start, int count, CancellationToken cancellationToken)
    {
        if (scan.Kind is not { } kind || kind is not (KeyMoveKind.String or KeyMoveKind.Hash))
        {
            for (var i = 0; i < count; i++)
            {
                Fail(pass);
            }

            return null;
        }

        // The rate is charged before each key starts, so the keys of a chunk start at the pace of the rate and run together.
        var started = new List<Task<InstancePromotionOutcome>>(count);
        InstanceMoverStep? paced = null;
        ExceptionDispatchInfo? failure = null;
        try
        {
            for (var i = 0; i < count; i++)
            {
                if (_pace is { } pace && await PaceKeyAsync(pace, state, i, cancellationToken).ConfigureAwait(false) is { } stopped)
                {
                    paced = stopped;
                    break;
                }

                started.Add(DispatchKeyAsync(state, kind, candidates[start + i], cancellationToken));
            }
        }
        catch (Exception ex)
        {
            // The keys already started are counted before the failure goes on.
            failure = ExceptionDispatchInfo.Capture(ex);
        }

        try
        {
            await Task.WhenAll(started).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Every task is read below: the keys that were promoted are counted before the failure goes on.
        }

        // Every key of the chunk is counted, in the order of the page: a key already promoted when another one is held or fails must not be lost,
        // or a confirming pass could end clean over keys it moved. The first stop and the first failure go on after the last key is counted.
        var stop = CountChunk(pass, state, candidates, start, started, ref failure, cancellationToken);

        failure?.Throw();
        if (stop is not null)
        {
            return stop;
        }

        if (paced is not null)
        {
            return paced;
        }

        return RestartReason(pass) is { } why ? await RestartAsync(pass, state, why, cancellationToken).ConfigureAwait(false) : null;
    }

    private async Task<InstanceMoverStep?> PaceKeyAsync(InstanceMoverPace pace, StateRecord state, int i, CancellationToken cancellationToken)
    {
        // The pause check before the chunk read the rate's health for its first key. The later keys read it here, as one key at a time would have,
        // so the rate rises and falls on the clock of the keys, not on the clock of the chunks.
        if (i > 0)
        {
            await pace.Rate.EvaluateAsync(_paceUnit, cancellationToken).ConfigureAwait(false);
        }

        return await PaceAsync(pace, state, keys: 1, cancellationToken).ConfigureAwait(false);
    }

    private InstanceMoverStep? CountChunk(
        Pass pass,
        StateRecord state,
        List<string> candidates,
        int start,
        List<Task<InstancePromotionOutcome>> started,
        ref ExceptionDispatchInfo? failure,
        CancellationToken cancellationToken)
    {
        InstanceMoverStep? stop = null;
        for (var i = 0; i < started.Count; i++)
        {
            if (!started[i].IsCompletedSuccessfully)
            {
                failure ??= ExceptionDispatchInfo.Capture(started[i].Exception?.GetBaseException() ?? new OperationCanceledException(cancellationToken));
                continue;
            }

            var step = Apply(pass, state, candidates[start + i], started[i].Result);
            stop ??= step;
        }

        return stop;
    }

    // Counts the outcome of one key; a step to stop the page with, or null to go on.
    private InstanceMoverStep? Apply(Pass pass, StateRecord state, string logical, InstancePromotionOutcome outcome)
    {
        switch (Classify(outcome))
        {
            case KeyResult.Moved:
                pass.Moved++;
                Certificate = null;
                Count(state, logical, moved: true);
                return null;
            case KeyResult.Settled:
                return null;
            case KeyResult.Held:
                return InstanceMoverStep.Waiting(HeldWait);
            case KeyResult.Rolled:
                _sides.Rolls.Report(_group, logical, outcome == InstancePromotionOutcome.SourceRolled ? pass.Side : Other(pass.Side));
                Fail(pass);
                Count(state, logical, moved: false);
                return null;
            default:
                pass.Differs += outcome == InstancePromotionOutcome.TargetDiffers ? 1 : 0;
                pass.HashRefused += outcome is InstancePromotionOutcome.HashTooLarge or InstancePromotionOutcome.HashFieldTtl ? 1 : 0;
                Fail(pass);
                Count(state, logical, moved: false);
                return null;
        }
    }

    private void ReportAmbiguousLibraryKey(string logical)
    {
        var owners = _options.OwnersOf?.Invoke(logical);
        _options.Report?.Invoke(AmbiguousLibraryKeyAlert, owners is { Count: > 0 } ? $"{_group}:{logical} owners={string.Join(",", owners.Order(StringComparer.Ordinal))}" : $"{_group}:{logical}");
    }

    private async Task<InstancePromotionOutcome> DispatchKeyAsync(StateRecord state, KeyMoveKind kind, string logical, CancellationToken cancellationToken)
    {
        _pace?.Rate.Begin(_paceUnit);
        var began = _pace?.Time.GetTimestamp() ?? 0;
        var outcome = await DispatchAsync(state, kind, logical, cancellationToken).ConfigureAwait(false);
        if (_pace is { } pace)
        {
            pace.Rate.Observed(_paceUnit, Classify(outcome) == KeyResult.Moved, pace.Time.GetElapsedTime(began));
        }

        return outcome;
    }

    private async Task<InstancePromotionOutcome> DispatchAsync(StateRecord state, KeyMoveKind kind, string logical, CancellationToken cancellationToken)
    {
        // The set of library caches is checked again before any delete or copy, whichever step led here.
        if (!LibrarySetHolds(state))
        {
            ReportLibrarySetChanged(state);
            return InstancePromotionOutcome.Refused;
        }

        // The ownership is settled before any delete, in Done as well: a key that appeared after the close inventory can be claimed by a library cache and another cache both.
        var retires = _options.Retires?.Invoke(logical);
        if (retires is null && _options.Retires is not null)
        {
            // Nothing is deleted, whichever of the caches is right.
            ReportAmbiguousLibraryKey(logical);
            return InstancePromotionOutcome.Refused;
        }

        if (state.State == KeyMoveStates.Done)
        {
            return await _witness.SweepAsync(_group, logical, kind, state, _promotion, cancellationToken).ConfigureAwait(false);
        }

        return retires == true
            ? await _witness.RetireAsync(_group, logical, state, _promotion, cancellationToken).ConfigureAwait(false)
            : await _witness.PromoteAsync(_group, logical, kind, state, _promotion, cancellationToken).ConfigureAwait(false);
    }

    // A destination that holds another value keeps both copies, so the drain waits until an operator acts; the alert is raised once per run of such passes.
    private void ReportDiffers(InstanceMoverPass ended)
    {
        if (ended.Differs == 0)
        {
            _differing = false;
            return;
        }

        if (!_differing)
        {
            _options.Report?.Invoke(TargetDiffersAlert, $"{_group}:{ended.Differs}");
            _differing = true;
        }
    }

    // A hash the copy refuses stays on its side, so the drain waits until an operator acts; the alert is raised once per run of such passes.
    private void ReportHashRefused(InstanceMoverPass ended)
    {
        if (ended.HashRefused == 0)
        {
            _hashRefusing = false;
            return;
        }

        if (!_hashRefusing)
        {
            _options.Report?.Invoke(HashRefusedAlert, $"{_group}:{ended.HashRefused}");
            _hashRefusing = true;
        }
    }

    // The counts by cache of the moving passes; the sweep after done only retires keys already moved.
    private void Count(StateRecord state, string logical, bool moved)
    {
        if (state.State == KeyMoveStates.Done)
        {
            return;
        }

        var cache = _options.CacheOf?.Invoke(logical) ?? string.Empty;
        _progress.Found(cache, moved);
        if (moved)
        {
            _options.Moved?.Invoke(cache);
        }
    }

    // A pass that fails a key withdraws the certificate at once, not only at its end.
    private void Fail(Pass pass)
    {
        pass.Failed++;
        Certificate = null;
    }

    private async Task<InstanceMoverStep> EndAsync(Pass pass, StateRecord state, CancellationToken cancellationToken)
    {
        // The bytes of the last values published are paid before the pass ends, so a drain leaves none of them off the rate.
        if (_pace is { } pace && await PaceAsync(pace, state, keys: 0, cancellationToken).ConfigureAwait(false) is { } stopped)
        {
            return stopped;
        }

        if (await _sides.Generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) is not { } now)
        {
            return InstanceMoverStep.Waiting(GenerationWait);
        }

        if (now != pass.Generations || RestartReason(pass) is not null)
        {
            return await RestartAsync(pass, state, RestartReason(pass) ?? GenerationRestart, cancellationToken).ConfigureAwait(false);
        }

        var ended = pass.Summary();
        _progress.End();
        ReportDiffers(ended);
        ReportHashRefused(ended);
        var clean = ended.Counted && ended.Failed == 0;
        var drained = clean && ended.Confirming && ended.Moved == 0;
        Certificate = drained && pass.Allowed is { } allowed ? new InstanceDrainCertificate(_group, state.Id, state.MoveId.GetValueOrDefault(), state.Direction, ScanPlan, allowed.Signature, now, ended.Restarts) : null;

        // A clean pass is followed by a confirming one; any other starts again as a full pass. The reading just taken is the next pass's start.
        var (next, wait) = await BeginAsync(state, confirming: clean, restarts: 0, cancellationToken, now).ConfigureAwait(false);
        if (next is null)
        {
            return InstanceMoverStep.Waiting(wait);
        }

        _pass = next;
        return drained
            ? new InstanceMoverStep(InstanceMoverStepKind.Drained, Ended: ended, Certificate: Certificate)
            : new InstanceMoverStep(InstanceMoverStepKind.PassEnded, Ended: ended);
    }

    private readonly record struct PassMarks(long SrcChanges, long DstChanges, long SrcRolls, long DstRolls);

    // One walk of every scan on every primary of the moving side, under one state identity and one start generation.
    private sealed class Pass(StateRecord state, RecordSide side, bool confirming, int restarts, GenerationPair generations, PassMarks marks, IServer[] units)
    {
        public string StateId { get; } = state.Id;

        /// <summary>The allowed keys of the move, read from its state record when the pass began.</summary>
        public InstanceAllowedKeys? Allowed { get; init; }

        public RecordSide Side { get; } = side;

        public bool Confirming { get; } = confirming;

        public bool Counted { get; } = state.AllAck == state.Id;

        public int Restarts { get; } = restarts;

        public GenerationPair Generations { get; } = generations;

        public PassMarks Marks { get; } = marks;

        public IServer[] Units { get; } = units;

        public int Unit { get; private set; }

        public int Scan { get; private set; }

        public string Cursor { get; private set; } = "0";

        public bool Ended { get; private set; }

        public string? PendingRestart { get; set; }

        public long Moved { get; set; }

        public long Failed { get; set; }

        public long Differs { get; set; }

        public long HashRefused { get; set; }

        public void Advance(string cursor, int scans)
        {
            if (cursor != "0")
            {
                Cursor = cursor;
                return;
            }

            Cursor = "0";
            if (++Scan < scans)
            {
                return;
            }

            Scan = 0;
            Ended = ++Unit >= Units.Length;
        }

        public InstanceMoverPass Summary() => new(Confirming, Counted, Restarts, Moved, Failed, Differs, HashRefused);
    }
}
