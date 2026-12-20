namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The leader's cleanup of the markers no writer will clear in the two-copy states of an instance move, one scan page of the marking side per step (the destination forward, the source in reverse). A marker that stood unchanged for the orphan time gets the writer's own cleanup.</summary>
internal sealed class InstanceMarkerSweeper
{
    internal const string FailedAlert = "instance_marker_sweep_failed";

    private readonly string _group;
    private readonly InstanceWitness _witness;
    private readonly InstanceMoverSides _sides;
    private readonly Func<string, InstanceKeyOwnership> _ownership;
    private readonly Func<CancellationToken, Task<StateRecord?>> _readState;
    private readonly ConnectionChanges? _changes;
    private readonly TimeSpan _orphanAfter;
    private readonly TimeProvider _time;
    private readonly Action<string, string>? _report;
    private readonly Action<Task>? _scheduled;
    private readonly int _count;
    private readonly Func<string, int>? _hashFields;
    private readonly IInstanceAllowedKeyRecords? _records;
    private readonly Dictionary<string, long> _firstSeen = [with(StringComparer.Ordinal)];
    private readonly HashSet<string> _seen = [with(StringComparer.Ordinal)];
    private Pass? _pass;
    private string? _stateId;
    private bool _failing;
    private string? _unreadableAlerted;

    public InstanceMarkerSweeper(
        string group,
        InstanceWitness witness,
        InstanceMoverSides sides,
        Func<string, InstanceKeyOwnership> ownership,
        Func<CancellationToken, Task<StateRecord?>> readState,
        ConnectionChanges? changes,
        TimeSpan orphanAfter,
        TimeProvider time,
        Action<string, string>? report = null,
        Action<Task>? scheduled = null,
        int count = 500,
        Func<string, int>? hashFields = null,
        IInstanceAllowedKeyRecords? records = null)
    {
        _records = records;
        ArgumentException.ThrowIfNullOrEmpty(group);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(count);
        _group = group;
        _witness = witness ?? throw new ArgumentNullException(nameof(witness));
        _sides = sides ?? throw new ArgumentNullException(nameof(sides));
        _ownership = ownership ?? throw new ArgumentNullException(nameof(ownership));
        _readState = readState ?? throw new ArgumentNullException(nameof(readState));
        _changes = changes;
        _orphanAfter = orphanAfter;
        _time = time ?? throw new ArgumentNullException(nameof(time));
        _report = report;
        _scheduled = scheduled;
        _count = count;
        _hashFields = hashFields;
    }

    /// <summary>Whether markers are cleaned in the state: durable, unheld, and copying or copied in either direction.</summary>
    public static bool Applies([NotNullWhen(true)] StateRecord? state) =>
        state is { Durable: true, State: KeyMoveStates.Copying or KeyMoveStates.Copied, Direction: MoverPasses.Forward or MoverPasses.Reverse }
        && state.HoldOp.Length == 0 && state.HoldAuto.Length == 0;

    /// <summary>Drops the pass and every marker seen, so a later lease starts the orphan time again.</summary>
    public void Reset()
    {
        _pass = null;
        _stateId = null;
        _firstSeen.Clear();
        _seen.Clear();
    }

    /// <summary>Scans one page; false when the pass ended or the state does not apply, so the next pass waits.</summary>
    public async Task<bool> StepAsync(CancellationToken cancellationToken)
    {
        var state = await _readState(cancellationToken).ConfigureAwait(false);
        if (!Applies(state))
        {
            Reset();
            return false;
        }

        // A move whose allowed-keys record cannot be read has no key this sweep may judge, so it waits.
        if (_records is null || await _records.ReadAsync(_group, cancellationToken).ConfigureAwait(false) is not { } allowed)
        {
            if (_unreadableAlerted != state.Id)
            {
                _unreadableAlerted = state.Id;
                _report?.Invoke(InstanceMover.AllowedKeysAlert, $"{_group}:{state.Id}:missing_or_unreadable");
            }

            return false;
        }

        // The ages and the pass belong to one state identity.
        if (_stateId != state.Id)
        {
            Reset();
            _stateId = state.Id;
        }

        if (_pass is null)
        {
            var side = state.Direction == MoverPasses.Reverse ? RecordSide.Src : RecordSide.Dst;
            var units = await _sides.Primaries(side, cancellationToken).ConfigureAwait(false);
            if (units.Count == 0)
            {
                return false;
            }

            _pass = new Pass(side, [.. units]);
        }

        await PageAsync(_pass, state, allowed, cancellationToken).ConfigureAwait(false);
        if (!_pass.Ended)
        {
            return true;
        }

        // A marker not seen in a whole pass is gone, so its age is dropped.
        _firstSeen.Keys.Where(seen => !_seen.Contains(seen)).ToList().ForEach(seen => _firstSeen.Remove(seen));
        _seen.Clear();
        _pass = null;
        return false;
    }

    /// <summary>Steps while this node leads the group: pages go on at once, and a pass waits <paramref name="between"/> before the next.</summary>
    public async Task LoopAsync(Func<bool> leads, TimeSpan poll, TimeSpan between, CancellationToken cancellationToken)
    {
        try
        {
            while (true)
            {
                TimeSpan? pause = between;
                if (!leads())
                {
                    Reset();
                    pause = poll;
                }
                else if (await TryStepAsync(cancellationToken).ConfigureAwait(false))
                {
                    pause = null;
                }

                if (pause is { } delay)
                {
                    var wait = Task.Delay(delay, _time, cancellationToken);
                    _scheduled?.Invoke(wait);
                    await wait.ConfigureAwait(false);
                }
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Stopped.
        }
    }

    // An unreachable instance keeps the pass, as the mover does, so the primaries after it are still swept; any other error starts again.
    // The alert is raised once per run of failed steps.
    private async Task<bool> TryStepAsync(CancellationToken cancellationToken)
    {
        try
        {
            var goesOn = await StepAsync(cancellationToken).ConfigureAwait(false);
            _failing = false;
            return goesOn;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            Failed(ex);
            return false;
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            Failed(ex);
            Reset();
            return false;
        }
    }

    private void Failed(Exception exception)
    {
        if (!_failing)
        {
            _report?.Invoke(FailedAlert, $"{_group}:{exception.GetType().Name}");
            _failing = true;
        }
    }

    private async Task PageAsync(Pass pass, StateRecord state, InstanceAllowedKeys allowed, CancellationToken cancellationToken)
    {
        var view = _sides.View(pass.Side);
        var page = await view.ScanPageAsync(pass.Units[pass.Unit], view.MarkerScan(), pass.Cursor, _count, cancellationToken).ConfigureAwait(false);
        var now = _time.GetTimestamp();
        foreach (var key in page.Keys)
        {
            if (view.TryGetMarkedKey(key, out var logical) && _ownership(logical) == InstanceKeyOwnership.Group && !allowed.Covers(_sides, pass.Side, view.ToPhysical(logical), logical))
            {
                await VisitAsync(view, state, logical, now, cancellationToken).ConfigureAwait(false);
            }
        }

        pass.Advance(page.Cursor);
    }

    // The age is kept per marker value, so a writer that sets a new marker starts it again.
    private async Task VisitAsync(InstanceSide view, StateRecord state, string logical, long now, CancellationToken cancellationToken)
    {
        var marker = await view.Database.StringGetAsync(view.Records(_group, logical).Effect.Marker, CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
        if (marker.IsNull)
        {
            return;
        }

        var seen = logical + "\n" + marker;
        _seen.Add(seen);
        if (!_firstSeen.TryGetValue(seen, out var first))
        {
            _firstSeen[seen] = now;
            return;
        }

        if (_time.GetElapsedTime(first, now) >= _orphanAfter
            && await _witness.CleanMarkerAsync(_group, logical, state, marker, _hashFields?.Invoke(logical) ?? 0, _changes, cancellationToken).ConfigureAwait(false) == InstancePromotionOutcome.MarkerCleaned)
        {
            _firstSeen.Remove(seen);
        }
    }

    // One walk of the marker scan on every primary of the marking side.
    private sealed class Pass(RecordSide side, IServer[] units)
    {
        public RecordSide Side { get; } = side;

        public IServer[] Units { get; } = units;

        public int Unit { get; private set; }

        public string Cursor { get; private set; } = "0";

        public bool Ended { get; private set; }

        public void Advance(string cursor)
        {
            Cursor = cursor;
            if (cursor == "0")
            {
                Ended = ++Unit >= Units.Length;
            }
        }
    }
}
