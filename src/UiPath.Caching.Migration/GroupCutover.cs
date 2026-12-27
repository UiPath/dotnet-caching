namespace UiPath.Caching.Migration;

/// <summary>One group's cutover on this node: applied means the library path and never the source, acknowledged once earlier calls have ended.</summary>
internal sealed class GroupCutover(string group)
{
    private readonly Lock _gate = new();
    private int _applied;
    private int _acked;
    private int _sourceCalls;
    private int _switched;
    private int _durable;
    private int _wanted;
    private int _writing;
    private bool _cutOver;
    private bool _moving;
    private long? _heldByMoveSince;
    private bool _heldByMoveTold;
    private int _switchReadInMove;
    private long _knownAt;
    private int _known;
    private int _unconfirmed;
    private long _withdrawals;
    private long _ackGeneration;
    private bool _released;
    private int _told;
    private long _publishedGeneration;
    private long _wantChanges;
    private (long Request, long Epoch)? _keysRequest;

    /// <summary>Raised, with no lock held, after <see cref="Applied"/> changed. The coordinator's change event follows the acknowledgement, which a cutover that applies while source calls still run does not change.</summary>
    public event Action? AppliedChanged;

    public string Group { get; } = group;

    public bool Applied => Volatile.Read(ref _applied) == 1;

    /// <summary>No call of this node can reach the source any more, whatever took the group to the library path.</summary>
    public bool Acked => Volatile.Read(ref _acked) == 1;

    public bool Switched => Volatile.Read(ref _switched) == 1;

    /// <summary>The setting said yes, or the group is switched. Only this asks for a switch: a key move alone takes the group to the library path and records nothing.</summary>
    public bool CutOver => Volatile.Read(ref _cutOver) || Switched;

    /// <summary>The group's key move was not at off when this node last read it, so the group is on the library path whatever its setting says.</summary>
    public bool Moving => Volatile.Read(ref _moving);

    /// <summary>The switch is recorded in Redis, as far as this node last saw.</summary>
    public bool Durable => Volatile.Read(ref _durable) == 1;

    /// <summary>The group's write format setting asked for MessagePack at its last answer.</summary>
    public bool Wanted => Volatile.Read(ref _wanted) == 1;

    /// <summary>The listing of the stream keys the group's switch waits for (<see cref="IStreamReaders.ListKeys"/>); null while it waits for none, and once the group withdrew or stopped asking after it was asked for (<see cref="SwitchEpoch"/>), since it may have passed a stream created before the group cut over again. Only a refresh pass touches it.</summary>
    public long? KeysRequest => _keysRequest is { } asked && asked.Epoch == SwitchEpoch ? asked.Request : null;

    /// <summary>Counts every change of the acknowledgement and of the wanted format, so it tells a group that cut over or asked again from one that never stopped.</summary>
    public long SwitchEpoch => AckGeneration + Volatile.Read(ref _wantChanges);

    /// <summary>A MessagePack write of the group is in flight.</summary>
    public bool Writing => Volatile.Read(ref _writing) > 0;

    /// <summary>Counts the withdrawals of an acknowledged cutover; a state read confirms only the withdrawal that began before it.</summary>
    public long Withdrawals => Volatile.Read(ref _withdrawals);

    /// <summary>Counts every change of the acknowledgement that a switch may rest on: odd while given, even otherwise. A group that only its key move holds gives none, as the switch cannot be undone. Redis holds the last one this node published.</summary>
    public long AckGeneration => Volatile.Read(ref _ackGeneration);

    /// <summary>The generation the store last took from this node, or an earlier one; never ahead of <see cref="AckGeneration"/>.</summary>
    public long PublishedGeneration => Volatile.Read(ref _publishedGeneration);

    /// <summary>The node may say that it cannot reach the source. When only the key move holds the group, the store first has to hold this process's own record: that of an earlier one may agree to a switch.</summary>
    public bool Advertised => Acked && (CutOver || Volatile.Read(ref _told) == 1);

    /// <summary>The closed gate reason last logged for the group; null while the gate is open for it. Only a refresh pass touches it.</summary>
    public string? LoggedHold { get; set; }

    internal int SourceCalls => Volatile.Read(ref _sourceCalls);

    /// <summary>True when the call was counted: the cutover was not applied before it, so it may still reach the source.</summary>
    public bool TryBeginSource()
    {
        if (Applied)
        {
            return false;
        }

        Interlocked.Increment(ref _sourceCalls);

        // Read again after counting, so a cutover applied in between is never missed by the drain.
        if (Applied)
        {
            Interlocked.Decrement(ref _sourceCalls);
            return false;
        }

        return true;
    }

    public void EndSource() => Interlocked.Decrement(ref _sourceCalls);

    /// <summary>Whether a state read succeeded within <paramref name="validity"/>, and no withdrawn acknowledgement is waiting for its read.</summary>
    public bool StateKnown(TimeProvider clock, TimeSpan validity) =>
        Volatile.Read(ref _unconfirmed) == 0 && Volatile.Read(ref _known) == 1 && clock.GetElapsedTime(Volatile.Read(ref _knownAt)) <= validity;

    /// <summary>Confirms a withdrawal: a state read begun after it was recorded found no switch, so the source may be used again. With <paramref name="moveLost"/> the record of the key move was gone, which does not confirm that the move released the group.</summary>
    public void ConfirmUnswitched(long withdrawals, long generation, bool moveLost)
    {
        lock (_gate)
        {
            if (withdrawals == _withdrawals && generation == _ackGeneration && !Switched && !(moveLost && _released))
            {
                _released = false;
                Volatile.Write(ref _unconfirmed, 0);
            }
        }
    }

    /// <summary>The switch, and the key move of a group that has one, were read; what was read is as old as <paramref name="at"/>.</summary>
    public void StateRead(long at)
    {
        Volatile.Write(ref _knownAt, at);
        Volatile.Write(ref _known, 1);
        Volatile.Write(ref _switchReadInMove, 1);
    }

    /// <summary>The setting's answer; returns whether the acknowledgement changed.</summary>
    public bool SetCutOver(bool cutOver)
    {
        bool changed;
        bool appliedChanged;
        lock (_gate)
        {
            _cutOver = cutOver;
            changed = Recompute(out appliedChanged);
        }

        RaiseAppliedChanged(appliedChanged);
        return changed;
    }

    /// <summary>What the state of the group's key move said; returns whether the acknowledgement changed. A release waits for a read of its own before the source is used again, also when old calls kept the group from being acknowledged.</summary>
    public bool SetMoving(bool moving)
    {
        bool changed;
        bool appliedChanged;
        lock (_gate)
        {
            if (moving && !_moving)
            {
                Volatile.Write(ref _switchReadInMove, 0);
            }
            else if (!moving && _moving)
            {
                // Counted with the setting on too, so the read that found the release never confirms it.
                _released = true;
                _withdrawals++;
            }

            _moving = moving;
            changed = Recompute(out appliedChanged);
        }

        RaiseAppliedChanged(appliedChanged);
        return changed;
    }

    /// <summary>True once for each time the key move alone has kept the group on the library path for <paramref name="wait"/>, with its setting off all that time. The wait begins only once the switch was read since the move began to hold the group, as a switched group stays there without either.</summary>
    public bool TakeHeldByMove(bool settingOff, TimeProvider clock, TimeSpan wait)
    {
        lock (_gate)
        {
            if (!settingOff || !_moving || Switched || Volatile.Read(ref _switchReadInMove) == 0)
            {
                _heldByMoveSince = null;
                _heldByMoveTold = false;
                return false;
            }

            _heldByMoveSince ??= clock.GetTimestamp();
            if (_heldByMoveTold || clock.GetElapsedTime(_heldByMoveSince.Value) < wait)
            {
                return false;
            }

            _heldByMoveTold = true;
            return true;
        }
    }

    public bool LatchSwitched(bool durable)
    {
        bool changed;
        bool appliedChanged;
        lock (_gate)
        {
            Volatile.Write(ref _switched, 1);
            Volatile.Write(ref _durable, durable ? 1 : 0);
            changed = Recompute(out appliedChanged);
        }

        RaiseAppliedChanged(appliedChanged);
        return changed;
    }

    public void EnterWriting() => Interlocked.Increment(ref _writing);

    public void ExitWriting() => Interlocked.Decrement(ref _writing);

    /// <summary>Records the group's answer; returns whether it changed.</summary>
    public bool SetWanted(bool wanted)
    {
        var changed = Interlocked.Exchange(ref _wanted, wanted ? 1 : 0) != (wanted ? 1 : 0);
        if (changed)
        {
            Interlocked.Increment(ref _wantChanges);
        }

        return changed;
    }

    /// <summary>The switch waits for the listing <paramref name="request"/>, asked for when <see cref="SwitchEpoch"/> was <paramref name="epoch"/>.</summary>
    public void AwaitKeys(long request, long epoch) => _keysRequest = (request, epoch);

    public void ForgetKeys() => _keysRequest = null;

    /// <summary>The store took <paramref name="generation"/> from this node; returns whether the group is advertised only from now on.</summary>
    public bool SetPublished(long generation)
    {
        lock (_gate)
        {
            var before = Advertised;
            Volatile.Write(ref _publishedGeneration, generation);
            if (Acked && generation == _ackGeneration)
            {
                Volatile.Write(ref _told, 1);
            }

            return Advertised && !before;
        }
    }

    public void SetDurable(bool durable) => Volatile.Write(ref _durable, durable ? 1 : 0);

    /// <summary>Acknowledges once nothing admitted before the cutover applied is still running; returns whether it changed.</summary>
    public bool UpdateAck()
    {
        lock (_gate)
        {
            return Recompute(out _);
        }
    }

    private void RaiseAppliedChanged(bool appliedChanged)
    {
        if (appliedChanged)
        {
            AppliedChanged?.Invoke();
        }
    }

    private bool Recompute(out bool appliedChanged)
    {
        var agrees = _cutOver || Switched;
        var applied = agrees || _moving;
        appliedChanged = applied != Applied;
        var before = Acked;
        if (appliedChanged && !applied && (before || _released))
        {
            // A peer may hold the acknowledgement it read and record the switch: the source stays closed until a read made after this shows none, and the flag is set before the source can be admitted.
            _withdrawals++;
            Volatile.Write(ref _unconfirmed, 1);
        }

        Interlocked.Exchange(ref _applied, applied ? 1 : 0);

        // The drain reads the counter after the flag is published; a call that counts after that sees the flag and never counts.
        var acked = applied && (before || Volatile.Read(ref _sourceCalls) == 0);
        Volatile.Write(ref _acked, acked ? 1 : 0);
        if (!acked)
        {
            Volatile.Write(ref _told, 0);
        }

        var given = _ackGeneration % 2 == 1;
        if ((acked && agrees) == given)
        {
            return acked != before;
        }

        Interlocked.Increment(ref _ackGeneration);
        return true;
    }
}
