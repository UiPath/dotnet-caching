using System.Diagnostics.CodeAnalysis;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>
/// Moves one group's keys between the two instances of the copying state, one scan page per step: forward from L on the source to N on the destination,
/// in reverse from N back to L. A clean pass is followed by confirming passes, and a clean confirming pass that moved nothing is the drain certificate.
/// </summary>
/// <remarks>
/// <para>
/// A pass starts again from the first primary when either instance shows a connection change, a key rolled that was not seen rolled before, or a
/// generation at the end of the pass that differs from its start: a rollback can bring back a key the pass already went past. A key still rolled from an
/// earlier report fails the pass instead, so no certificate is issued until the leader repairs it.
/// </para>
/// <para>
/// In the forward done state before <c>lswept</c> the same passes sweep: each owned L left on the source is deleted under the done identity, and the
/// certificate says the source holds none. <see cref="InstanceSweeper"/> then stores <c>lswept</c>.
/// </para>
/// <para>The host runs one step at a time and waits between steps on its own clock. No cache call reaches the mover.</para>
/// </remarks>
internal sealed class InstanceMover
{
    internal const string RestartedAlert = "instance_mover_restarted";
    internal const string StateStop = "state";
    internal const string HeldWait = "held";
    internal const string GenerationWait = "generation_unknown";
    internal const string PrimariesWait = "primaries_unknown";
    internal const string UnavailableWait = "unavailable";
    internal const string ConnectionRestart = "connection";
    internal const string RolledRestart = "rolled";
    internal const string GenerationRestart = "generation";
    internal const string UnavailableAlert = "instance_mover_unavailable";
    internal const string TargetDiffersAlert = "instance_target_differs";
    internal const string HashRefusedAlert = "instance_hash_refused";
    private const string InstanceRunner = "instance";

    private readonly string _group;
    private readonly InstanceWitness _witness;
    private readonly InstanceMoverSides _sides;
    private readonly MoveScan[] _scans;
    private readonly Func<CancellationToken, Task<StateRecord?>> _readState;
    private readonly InstanceHeadroomGuard _headroom;
    private readonly InstanceMoverOptions _options;
    private readonly KeyProgress _progress;
    private Pass? _pass;
    private int _unavailable;
    private bool _differing;
    private bool _hashRefusing;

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
    /// <remarks>Any other exception, such as a multiplexer disposed under the step, reaches the host, which builds a new mover.</remarks>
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

    /// <summary>
    /// Drops the pass and the certificate. The host calls it between steps, never while one runs, when this node loses the leader lease, so a later
    /// lease starts a full pass.
    /// </summary>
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

        if (await PauseReasonAsync(state, cancellationToken).ConfigureAwait(false) is { } paused)
        {
            return InstanceMoverStep.Waiting(paused);
        }

        var pass = _pass is { } held && held.StateId == state.Id ? held : null;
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

    // The sweep only deletes, so it never waits for room.
    private Task<string?> PauseReasonAsync(StateRecord state, CancellationToken cancellationToken) =>
        state.State == KeyMoveStates.Done ? Task.FromResult<string?>(null) : _headroom.PauseReasonAsync(Target(state), cancellationToken);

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
        return (new Pass(state, side, confirming, restarts, start, marks, [.. units]), string.Empty);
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
        var page = await view.ScanPageAsync(pass.Units[pass.Unit], scan, pass.Cursor, _options.ScanCount, cancellationToken).ConfigureAwait(false);
        foreach (var key in page.Keys)
        {
            if (!view.TryGetOwnedLogicalKey(key, out var logical) || Skips(pass, logical))
            {
                continue;
            }

            // Asked before each key, so the bytes copied between two readings stay within one page, and within one key near the limit.
            // A pause keeps the cursor: the page is scanned again, and a key promoted twice is promoted once.
            if (await PauseReasonAsync(state, cancellationToken).ConfigureAwait(false) is { } paused)
            {
                return InstanceMoverStep.Waiting(paused);
            }

            if (await MoveKeyAsync(pass, state, scan, logical, cancellationToken).ConfigureAwait(false) is { } stop)
            {
                return stop;
            }
        }

        pass.Advance(page.Cursor, _scans.Length);
        return pass.Ended ? await EndAsync(pass, state, cancellationToken).ConfigureAwait(false) : InstanceMoverStep.Moving;
    }

    // A key only other groups own is theirs to move. A key shared across groups is moved by none, so it fails the pass.
    private bool Skips(Pass pass, string logical)
    {
        var ownership = _options.Ownership?.Invoke(logical) ?? InstanceKeyOwnership.Group;
        if (ownership == InstanceKeyOwnership.Shared)
        {
            Fail(pass);
        }

        return ownership != InstanceKeyOwnership.Group;
    }

    // Null goes on with the page. Strings and hashes move; a key of another kind in the plan stays and fails the pass.
    private async Task<InstanceMoverStep?> MoveKeyAsync(Pass pass, StateRecord state, MoveScan scan, string logical, CancellationToken cancellationToken)
    {
        if (scan.Kind is not { } kind || kind is not (KeyMoveKind.String or KeyMoveKind.Hash))
        {
            Fail(pass);
            return null;
        }

        var outcome = state.State == KeyMoveStates.Done
            ? await _witness.SweepAsync(_group, logical, kind, state, _options.Promotion, cancellationToken).ConfigureAwait(false)
            : await _witness.PromoteAsync(_group, logical, kind, state, _options.Promotion, cancellationToken).ConfigureAwait(false);
        switch (Classify(outcome))
        {
            case KeyResult.Moved:
                pass.Moved++;
                Certificate = null;
                Count(state, logical, moved: true);
                break;
            case KeyResult.Settled:
                break;
            case KeyResult.Held:
                return InstanceMoverStep.Waiting(HeldWait);
            case KeyResult.Rolled:
                _sides.Rolls.Report(_group, logical, outcome == InstancePromotionOutcome.SourceRolled ? pass.Side : Other(pass.Side));
                Fail(pass);
                Count(state, logical, moved: false);
                break;
            default:
                pass.Differs += outcome == InstancePromotionOutcome.TargetDiffers ? 1 : 0;
                pass.HashRefused += outcome is InstancePromotionOutcome.HashTooLarge or InstancePromotionOutcome.HashFieldTtl ? 1 : 0;
                Fail(pass);
                Count(state, logical, moved: false);
                break;
        }

        return RestartReason(pass) is { } why ? await RestartAsync(pass, state, why, cancellationToken).ConfigureAwait(false) : null;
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
        Certificate = drained ? new InstanceDrainCertificate(_group, state.Id, state.MoveId.GetValueOrDefault(), state.Direction, ScanPlan, now, ended.Restarts) : null;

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
