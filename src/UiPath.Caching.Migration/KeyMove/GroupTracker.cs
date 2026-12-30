namespace UiPath.Caching.Migration.KeyMove;

internal sealed class GroupTracker(GroupRegistration registration, TimeProvider time)
{
    private const string IdentityConflict = KeyMoveGateIds.IdentityConflict;

    // Off before any state, under no identity.
    private static readonly StateRecord NoStateYet = new(KeyMoveStates.Off, "none", 0, string.Empty, true, 0, string.Empty, null, string.Empty, string.Empty, string.Empty, string.Empty, string.Empty, string.Empty);

    private readonly Lock _gate = new();
    private readonly long _startedAt = time.GetTimestamp();
    private StateAnswer _answer;
    private StateRecord? _state;
    private bool _recordFound;
    private bool _everPresent;
    private ActedState? _lastKnown;
    private ControlSample? _sample;
    private bool _regressed;
    private long? _readAt;
    private long _reads;
    private long _sampledReads;
    private bool _sampleFresh;
    private string? _released;
    private long? _durZeroSince;
    private string? _durZeroIdentity;
    private bool _dstReadFailed;
    private bool _dstSampleFailed;
    private bool _sampled;
    private long? _sampleDurZeroSince;
    private string? _sampleDurZeroIdentity;
    private string? _srcReadAlert;
    private HashSet<string> _alerted = [];
    private bool _srcRetired;
    private StateRecord? _standing;
    private ActedState? _standingOf;
    private (long Ep, string Id, bool Finished)? _formatCheck;
    private (long Ep, string Id, bool Finished)? _priorKeyMove;
    private (long Ep, string Id, string State)? _priorAttempt;
    private long _conflictGeneration;
    private StateRecord? _awaited;
    private bool _awaitedSettled;
    private (long Ep, string Id, string State)? _priorConflict;

    public GroupRegistration Registration { get; } = registration;

    public long Reads
    {
        get
        {
            lock (_gate)
            {
                return _reads;
            }
        }
    }

    /// <summary>Held across one snapshot read and its alerts, so a refresh never lands before a poll that read earlier.</summary>
    public SemaphoreSlim Reading { get; } = new(1, 1);

    /// <summary>The node has never read a durable state of the group, so it acts on no epoch of it.</summary>
    public bool KnowsNoState
    {
        get
        {
            lock (_gate)
            {
                return _lastKnown is null;
            }
        }
    }

    /// <summary>The last durable state the node read, which a record that is lost later does not change; null before the first.</summary>
    public ActedState? LastDurable
    {
        get
        {
            lock (_gate)
            {
                return _lastKnown;
            }
        }
    }

    /// <summary>The pending state the node awaits, while its latest snapshot still shows it; null once it read a durable one.</summary>
    public StateRecord? Awaited
    {
        get
        {
            lock (_gate)
            {
                return _awaitedSettled && _awaited is { } awaited && Awaitable() is { } pending && pending.Identity == awaited.Identity ? pending : null;
            }
        }
    }

    /// <summary>No state read has ended yet, neither with an answer nor with a failure.</summary>
    public bool Unanswered
    {
        get
        {
            lock (_gate)
            {
                return _answer == StateAnswer.Unknown && !_dstReadFailed;
            }
        }
    }

    public ActedState? Acknowledged
    {
        get
        {
            lock (_gate)
            {
                return field;
            }
        }

        private set;
    }

    /// <summary>The record read; for an absent one, Off when the node never read a state and the source shows no move, or the last durable Off or Done.</summary>
    public StateRecord? FollowedState()
    {
        lock (_gate)
        {
            if (_answer != StateAnswer.Absent)
            {
                return _state;
            }

            if (_lastKnown is not { } last)
            {
                return _awaited is null && _sampled && (_sample is null || IsFinishedFormatMove(_sample)) ? NoStateYet : null;
            }

            // A newer identity on the control records is a move this node missed, so the old state no longer stands.
            if (last.State is not (KeyMoveStates.Off or KeyMoveStates.Done) || (_sample is { } sample && sample.Ep > last.Ep))
            {
                return null;
            }

            if (_standing is not { } standing || _standingOf != last)
            {
                standing = NoStateYet with { State = last.State, Direction = last.Direction, Ep = last.Ep, Id = last.Id, NPop = last.NPop, Swept = last.Swept ? last.Id : string.Empty };
                _standing = standing;
                _standingOf = last;
            }

            return standing;
        }
    }

    /// <summary>Takes <paramref name="current"/> as the active alerts and returns the ones that were not active before. The node's start and the monitor loop both step a group, so the swap is made under the lock and no code is told twice. A <paramref name="deferred"/> code is held back for a later take unless it was told before.</summary>
    public IReadOnlyList<string> TakeNewAlerts(IReadOnlyCollection<string> current, string? deferred = null)
    {
        lock (_gate)
        {
            // A deferred code is not told yet, and stays untold until a later take does not defer it; one that was told before stays told.
            var added = current.Where(code => code != deferred && !_alerted.Contains(code)).ToArray();
            _alerted = [.. current.Where(code => code != deferred || _alerted.Contains(code))];
            return added;
        }
    }

    public void Read(StateRecord? record)
    {
        lock (_gate)
        {
            var now = time.GetTimestamp();
            _answer = record is null ? StateAnswer.Absent : StateAnswer.Present;
            _state = record;
            _readAt = now;
            _reads++;
            if (_sampleFresh)
            {
                // The control sample taken for this very read: the read a release of the streams may stand on.
                _sampledReads = _reads;
                _sampleFresh = false;
            }

            _dstReadFailed = false;
            _dstSampleFailed = false;
            TrackPriorConflict();
            _regressed = false;
            _everPresent |= record is not null;
            TrackPendingIdentity(record, now);
            if (record is null)
            {
                return;
            }

            _regressed = _lastKnown?.Refuses(record) == true;
            if (!record.Durable || _regressed || SampleConflict(record, _sample) is not null)
            {
                return;
            }

            if (_lastKnown is null || record.Ep > _lastKnown.Ep)
            {
                Acknowledged = null;
            }

            _lastKnown = ActedState.From(record);
            if (Registration.InstanceMove && record.State == KeyMoveStates.Done && record.Swept == record.Id && record.Release.Length != 0)
            {
                _srcRetired = true;
            }
        }
    }

    /// <summary>The control record found at the probe slot, null for none; a record makes the group relevant for good.</summary>
    public void Probed(ControlSample? sample, string? srcReadAlert = null)
    {
        lock (_gate)
        {
            _sample = sample;
            _sampled = srcReadAlert is null;
            _sampleFresh = srcReadAlert is null;
            _srcReadAlert = srcReadAlert;
            _recordFound |= sample is not null;
            TrackPriorConflict();
            if (sample is null || sample.Durable)
            {
                _sampleDurZeroIdentity = null;
                _sampleDurZeroSince = null;
            }
            else if (_sampleDurZeroIdentity != $"{sample.Ep}:{sample.Id}")
            {
                _sampleDurZeroIdentity = $"{sample.Ep}:{sample.Id}";
                _sampleDurZeroSince = time.GetTimestamp();
            }
        }
    }

    /// <summary>For a start that keeps this tracker from an earlier one: the control sample it holds is no evidence for a release, and the next read takes a new one even when the destination's record is unchanged.</summary>
    public void ForgetSample()
    {
        lock (_gate)
        {
            _sampledReads = 0;
            _sampleFresh = false;
            _released = null;
        }
    }

    /// <summary>A release of the streams was applied on a fresh sample of this identity: the sample may be reused again until the identity changes or the next start.</summary>
    public void Released(ActedState acted)
    {
        lock (_gate)
        {
            _released = $"{acted.Ep}:{acted.Id}";
        }
    }

    /// <summary>True while a node with no state has not checked this sample identity for a finished format move.</summary>
    public bool NeedsFormatCheck(ControlSample sample)
    {
        lock (_gate)
        {
            return _lastKnown is null && (_formatCheck is not { } check || check.Ep != sample.Ep || check.Id != sample.Id);
        }
    }

    /// <summary>The newer source record that an unused initial enrollment is in conflict with, while that record's identity has not been checked as a finished key move yet: the one case where the source's key move is read for a state that exists. Null otherwise. <see cref="PriorStateDiagnosis.Attempted"/> tells whether a read of it has already been made for that identity, whatever it found.</summary>
    public PriorStateDiagnosis? PriorStateTarget()
    {
        lock (_gate)
        {
            if (_state is not { } record || _sample is not { } sample || _srcReadAlert is not null || !IsPriorToKeyMove(record, sample) || (_priorKeyMove is { } check && check.Ep == sample.Ep && check.Id == sample.Id))
            {
                return null;
            }

            return new PriorStateDiagnosis(sample, record, _priorAttempt == (sample.Ep, sample.Id, record.Identity), _conflictGeneration);
        }
    }

    /// <summary>The view, and whether its plain conflict still waits for its diagnosis, both under one hold: a node tells the plain conflict only once the key move has been read for the identity, so the specific alert replaces it instead of following it. Nothing is pending while the destination cannot be read, as no diagnosis is made then.</summary>
    public (bool DiagnosisPending, GroupView View) ViewWithPendingDiagnosis()
    {
        lock (_gate)
        {
            var view = View();
            return (!_dstReadFailed && PriorStateTarget() is { Attempted: false }, view);
        }
    }

    /// <summary>Applies the answer of a diagnosis, null for a read that failed or ran out of time, to the view it was read for. A view that has been replaced since, in its sample or in its state identity, or whose conflict has cleared or changed identity since, even if it came back, takes nothing and the answer is false. The answer is kept apart from <see cref="FormatChecked"/>, which is the evidence that lets an absent state follow Off: a diagnosis of a conflict never authorizes a write.</summary>
    public bool PriorStateChecked(PriorStateDiagnosis target, FormatMoveCheck? check)
    {
        lock (_gate)
        {
            if (target.Generation != _conflictGeneration || _sample is not { } sample || sample.Ep != target.Sample.Ep || sample.Id != target.Sample.Id || _state is not { } record || record.Ep != target.State.Ep || record.Id != target.State.Id)
            {
                return false;
            }

            _priorAttempt = (sample.Ep, sample.Id, record.Identity);
            if (check is FormatMoveCheck.Finished or FormatMoveCheck.Other)
            {
                _priorKeyMove = (sample.Ep, sample.Id, check == FormatMoveCheck.Finished);
            }

            return true;
        }
    }
    public void FormatChecked(ControlSample sample, FormatMoveCheck check)
    {
        if (check == FormatMoveCheck.Unfinished)
        {
            return;
        }

        lock (_gate)
        {
            _formatCheck = (sample.Ep, sample.Id, check == FormatMoveCheck.Finished);
        }
    }

    public void SourceProbeFailed(string alert)
    {
        lock (_gate)
        {
            _srcReadAlert = alert;
            TrackPriorConflict();
        }
    }

    // After a failed Dst read, a newer Src sample may be a pending transition.
    public void ReadFailed(bool sampling = false)
    {
        lock (_gate)
        {
            _dstReadFailed = true;
            _dstSampleFailed = sampling;
            TrackPriorConflict();
        }
    }

    public bool Acknowledge(long ep, string id)
    {
        lock (_gate)
        {
            if (_lastKnown is not { } known || known.Ep != ep || known.Id != id)
            {
                return false;
            }

            Acknowledged = known;
            return true;
        }
    }

    /// <summary>Notes that the node awaits the pending state of its latest snapshot while <paramref name="settled"/> says that none of its earlier work is left. From the first time on, a lost record admits no write as in off.</summary>
    public bool Await(Func<string, bool> settled)
    {
        lock (_gate)
        {
            if (Awaitable() is not { } pending)
            {
                return false;
            }

            _awaitedSettled = settled(pending.Id) && (!_dstReadFailed || _awaited?.Identity == pending.Identity);
            if (_awaitedSettled)
            {
                _awaited = pending;
            }

            return _awaitedSettled;
        }
    }

    public GroupView View()
    {
        lock (_gate)
        {
            var now = time.GetTimestamp();
            var pending = Registration.InstanceMove && _dstReadFailed;
            var conflict = _regressed ? IdentityConflict : StateConflict(_state, _sample, pending);
            if (conflict == IdentityConflict && !_regressed && _state is { } stale && _sample is { } seen && IsPriorToKeyMove(stale, seen) && _priorKeyMove is { Finished: true } prior && prior.Ep == seen.Ep && prior.Id == seen.Id)
            {
                conflict = KeyMoveGateIds.InstanceStateBeforeKeyMove;
            }

            return new GroupView(
                Registration,
                _answer,
                _state,
                _recordFound,
                _everPresent,
                _lastKnown,
                _sample,
                conflict,
                _readAt is { } read ? time.GetElapsedTime(read, now) : null,
                _durZeroSince is { } since ? time.GetElapsedTime(since, now) : null,
                time.GetElapsedTime(_startedAt, now),
                _dstReadFailed,
                _sampled,
                _sampleDurZeroSince is { } sampleSince ? time.GetElapsedTime(sampleSince, now) : null,
                _dstSampleFailed,
                _srcReadAlert,
                _srcRetired,
                _sample is { } held && IsFinishedFormatMove(held),
                _reads,
                _sampledReads,
                _released);
        }
    }

    // A newer or conflicting record reveals a rollback. A committed record can also outlive the state commit marker.
    private static string? StateConflict(StateRecord? state, ControlSample? sample, bool newerIsPending) =>
        state is null ? null : SampleConflict(state, sample, newerIsPending);

    private static string? SampleConflict(StateRecord state, ControlSample? sample, bool newerIsPending = false) => sample switch
    {
        null => null,
        { Conflicting: true } => IdentityConflict,
        _ when sample.Ep > state.Ep && !newerIsPending => IdentityConflict,
        _ when sample.Ep == state.Ep && sample.Id != state.Id => IdentityConflict,
        _ when sample.Ep == state.Ep && sample.Durable && !state.Durable => "commit_mismatch",
        _ => null,
    };

    // A pending off is left out: the writes of the node go to the source under it. Whether nothing can abandon the state any more is for the gates to say, as the leader can know it before the marker is written.
    private StateRecord? Awaitable() =>
        Registration.InstanceMove && _lastKnown is null && _answer == StateAnswer.Present && !_regressed &&
        _state is { Durable: false, State: not KeyMoveStates.Off } pending && StateConflict(pending, _sample, newerIsPending: false) != IdentityConflict
            ? pending
            : null;

    // An unused initial enrollment that the source's control records have outgrown, with the done record of a key move on top. The epoch alone proves nothing, as the enrollment's comes from the destination's clock, so only a state nothing has moved past qualifies. Both servers have to support it: the record is the source's, and a destination record that is newer than the enrollment, or at its epoch under another identity, leaves the plain conflict.
    private bool IsPriorToKeyMove(StateRecord state, ControlSample sample) =>
        Registration.InstanceMove && state.IsInitialEnrollment && sample is { SrcHome: true, Durable: true, State: KeyMoveStates.Done, Conflicting: false } && sample.Ep > state.Ep && !sample.DestinationContradicts(state);

    // The source keeps a finished format move's control records until the instance move's first transition clears them.
    private bool IsFinishedFormatMove(ControlSample sample) => _formatCheck is { Finished: true } check && check.Ep == sample.Ep && check.Id == sample.Id;

    // A diagnosis, attempted or in flight, belongs to one conflict: once the view stops holding it, whether the enrollment was replaced, the source cannot be read or the destination cannot be, the next time it holds is a new conflict with a diagnosis of its own. The generation moves on each time the conflict is set or cleared, or either of its identities changes. Called under the lock.
    private void TrackPriorConflict()
    {
        (long Ep, string Id, string State)? conflict = _state is { } record && _sample is { } sample && _srcReadAlert is null && !_dstReadFailed && IsPriorToKeyMove(record, sample)
            ? (sample.Ep, sample.Id, record.Identity)
            : null;
        if (conflict != _priorConflict)
        {
            _priorConflict = conflict;
            _conflictGeneration++;
        }

        if (conflict is null)
        {
            _priorAttempt = null;
        }
    }

    private void TrackPendingIdentity(StateRecord? record, long now)
    {
        if (record is null || record.Durable)
        {
            _durZeroIdentity = null;
            _durZeroSince = null;
            return;
        }

        if (_durZeroIdentity != record.Identity)
        {
            _durZeroIdentity = record.Identity;
            _durZeroSince = now;
        }
    }
}
