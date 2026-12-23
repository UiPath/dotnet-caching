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
    private long _knownAt;
    private int _known;
    private int _unconfirmed;
    private long _withdrawals;
    private long _ackGeneration;
    private long _wantChanges;
    private (long Request, long Epoch)? _keysRequest;

    /// <summary>Raised, with no lock held, after <see cref="Applied"/> changed. The coordinator's change event follows the acknowledgement, which a cutover that applies while source calls still run does not change.</summary>
    public event Action? AppliedChanged;

    public string Group { get; } = group;

    public bool Applied => Volatile.Read(ref _applied) == 1;

    public bool Acked => Volatile.Read(ref _acked) == 1;

    public bool Switched => Volatile.Read(ref _switched) == 1;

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

    /// <summary>Counts every change of the acknowledgement: odd while acknowledged, even otherwise. Redis holds the last one this node published.</summary>
    public long AckGeneration => Volatile.Read(ref _ackGeneration);

    /// <summary>The generation the store last took from this node, or an earlier one; never ahead of <see cref="AckGeneration"/>.</summary>
    public long PublishedGeneration
    {
        get => Volatile.Read(ref field);
        set => Volatile.Write(ref field, value);
    }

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

    /// <summary>Confirms a withdrawal: a state read begun after it was recorded found no switch, so the source may be used again.</summary>
    public void ConfirmUnswitched(long withdrawals, long generation)
    {
        lock (_gate)
        {
            if (withdrawals == _withdrawals && generation == _ackGeneration && !Switched)
            {
                Volatile.Write(ref _unconfirmed, 0);
            }
        }
    }

    public void StateRead(TimeProvider clock)
    {
        Volatile.Write(ref _knownAt, clock.GetTimestamp());
        Volatile.Write(ref _known, 1);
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
        var applied = _cutOver || Switched;
        appliedChanged = applied != Applied;
        var before = Acked;
        if (before && !applied)
        {
            // A peer may hold the acknowledgement it read and record the switch: the source stays closed until a read made after this shows none, and the flag is set before the source can be admitted.
            _withdrawals++;
            Volatile.Write(ref _unconfirmed, 1);
        }

        Interlocked.Exchange(ref _applied, applied ? 1 : 0);

        // The drain reads the counter after the flag is published; a call that counts after that sees the flag and never counts.
        var acked = applied && (before || Volatile.Read(ref _sourceCalls) == 0);
        Volatile.Write(ref _acked, acked ? 1 : 0);
        if (acked != before)
        {
            Interlocked.Increment(ref _ackGeneration);
        }

        return acked != before;
    }
}
