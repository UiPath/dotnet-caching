using UiPath.Caching.FeatureFlags;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>Runs the cutover of a node and answers the format gate; nothing here throws to a caller.</summary>
internal sealed partial class CutoverCoordinator(RouterCore core, PolledGroups<bool> cutoverWhen, ICutoverStore? store, string? scope, TimeSpan refreshInterval, TimeSpan maxViewAge, ILogger logger) : IFormatWriteGate, IAdvertisementTokens
{
    private const string NotWanted = "format_not_wanted";
    private const string NoCutover = "no_cutover";
    private const string CutoverLost = "cutover_lost";
    private const string GroupNotCutOver = "group_not_cut_over";
    private const string NodeListUnreadable = "node_list_unreadable";
    private const string StreamReadersUnreadable = "stream_readers_unreadable";
    private const string StreamKeysPending = "stream_keys_pending";
    private const string ViewStale = "view_stale";
    private const string StateNotWritten = "state_not_written";
    private const string AckNotRecorded = "ack_not_recorded";
    private const string AckChanged = "ack_changed";

    private static readonly TimeSpan StreamReaderLogEvery = TimeSpan.FromMinutes(10);

    // A setting that waits for something, such as the node list, says no for the first seconds of every node.
    private static readonly TimeSpan HeldByMoveWait = TimeSpan.FromSeconds(60);

    private readonly Dictionary<string, GroupCutover> _byName = [with(StringComparer.Ordinal)];
    private readonly HashSet<string> _failedPredicate = [];
    private readonly Lock _evaluating = new();
    private readonly SemaphoreSlim _refreshing = new(1, 1);
    private readonly string _incarnation = Guid.NewGuid().ToString("N");
    private volatile GroupCutover[] _groups = [];
    private volatile GateSnapshot? _snapshot;
    private int _wanted;
    private int _refreshRequested;
    private string? _loggedStreamReaders;
    private long _loggedStreamReadersAt;

    /// <summary>Raised when an acknowledgement or a switch changed, so the entry is written at once.</summary>
    public event Action? Changed;

    public TimeSpan PollInterval { get; init; } = TimeSpan.FromSeconds(1);

    public PolledGroups<bool> CutoverSetting { get; } = cutoverWhen;

    /// <summary>The per-group write format setting; with it the gate covers the groups that want MessagePack, without it every group, as soon as the gate is asked.</summary>
    public PolledGroups<string?>? WriteFormat { get; init; }

    /// <summary>True while a key move holds a group's pending format switch.</summary>
    public Func<string, bool>? SwitchHold { get; init; }

    /// <summary>The key moves of the router's groups, which hold a group on the library path; null with none.</summary>
    public MoveRoutes? Moves { get; init; }

    public string? Scope { get; } = scope;

    /// <summary>The nodes that read the application's streams and advertise nothing, which a node of an older build can be; null with no such check. They are listed in a loop of their own, never in a pass.</summary>
    public IStreamReaders? StreamReaders { get; init; }

    /// <summary>The field of this node's router entry; the gate needs it in the node list.</summary>
    public string OwnField { get; set; } = string.Empty;

    /// <summary>How long a node's entry counts as live.</summary>
    public TimeSpan Fresh { get; set; } = TimeSpan.FromSeconds(150);

    /// <summary>How long a successful read of the switch state lets a group that has not cut over take the source path.</summary>
    public TimeSpan StateValidity => TimeSpan.FromTicks(refreshInterval.Ticks * 3);

    public IReadOnlyList<GroupCutover> Groups => _groups;

    /// <summary>Whether the cutover of any group is applied on this node: such a group is answered by the library alone.</summary>
    public bool AnyApplied
    {
        get
        {
            foreach (var group in _groups)
            {
                if (group.Applied)
                {
                    return true;
                }
            }

            return false;
        }
    }

    public GroupCutover GroupFor(string group)
    {
        if (!RouterGroupNames.IsValid(group))
        {
            throw new InvalidOperationException($"Group '{group}' cannot cut over because its name contains one of {RouterGroupNames.ForbiddenText}.");
        }

        lock (_byName)
        {
            if (!_byName.TryGetValue(group, out var cutover))
            {
                _byName[group] = cutover = new GroupCutover(group);
                if (Moves?.Always(group) == true)
                {
                    cutover.SetMoving(true);
                }

                cutover.AppliedChanged += core.CutoverAppliedChanged;
                _groups = [.. _byName.Values];
            }

            return cutover;
        }
    }

    /// <summary>The tokens this node advertises: <c>cut=g</c> for a group whose calls no longer reach the source and <c>sw=g</c> for one it knows is switched.</summary>
    public void AddTo(List<string> tokens)
    {
        foreach (var group in _groups)
        {
            if (group.Advertised)
            {
                tokens.Add(RouterAdvertisement.Cutover + group.Group);
            }

            if (group.Switched)
            {
                tokens.Add(RouterAdvertisement.SwitchedPrefix + group.Group);
            }
        }
    }

    /// <summary>Null when MessagePack writes may go ahead. Asking is what makes the cutover a switch: the state is written only once a format write is wanted.</summary>
    public string? Hold() => HoldFor(null);

    /// <summary><see cref="Hold"/>, and the writing group must itself be covered.</summary>
    public string? HoldFor(GroupCutover? writing)
    {
        if (WriteFormat is null && Volatile.Read(ref _wanted) == 0 && Interlocked.Exchange(ref _wanted, 1) == 0)
        {
            RequestRefresh();
        }

        var snapshot = _snapshot;
        if (ViewHold(snapshot) is { } viewHold)
        {
            return viewHold;
        }

        // Every group that wants it, not the ones that had cut over when the gate opened: one that lost its cutover since closes it.
        var wanted = Wanted(_groups);
        if (wanted.Length == 0)
        {
            return NotWanted;
        }

        foreach (var group in wanted)
        {
            if (GroupHold(snapshot!, group) is { } groupHold)
            {
                return groupHold;
            }
        }

        return writing is not null ? GroupHold(snapshot!, writing) : null;
    }

    /// <summary>Records what the group's write format setting asked for on this call; a group that newly asks starts a pass at once.</summary>
    public void Want(GroupCutover group, bool wanted)
    {
        if (group.SetWanted(wanted) && wanted)
        {
            RequestRefresh();
        }
    }

    public void RequestRefresh() => Volatile.Write(ref _refreshRequested, 1);

    /// <summary>Reads the setting and the state once before the first call is admitted, for at most <paramref name="bound"/> on <paramref name="clock"/>; a group that is not known by then fails closed.</summary>
    public void Initialize(TimeSpan bound, TimeProvider clock)
    {
        CutoverSetting.Changed += OnCutoverChanged;
        EvaluateCutovers();
        // Not disposed until the read ends, so a read that outlives the wait is still cut off at the bound.
        var system = ReferenceEquals(clock, TimeProvider.System);
#pragma warning disable RS0030 // The system clock keeps its own timer and a blocking wait: no promise or second timer per start.
        var limit = system ? new CancellationTokenSource(bound) : new CancellationTokenSource(bound, clock);
#pragma warning restore RS0030
        var read = Task.Run(() => RefreshAsync(limit.Token), CancellationToken.None);
        _ = read.ContinueWith(_ => limit.Dispose(), CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        try
        {
            if (system)
            {
#pragma warning disable RS0030 // See above.
                read.Wait(bound + TimeSpan.FromSeconds(1), CancellationToken.None);
#pragma warning restore RS0030
            }
            else
            {
                read.WaitAsync(bound + TimeSpan.FromSeconds(1), clock, CancellationToken.None).GetAwaiter().GetResult();
            }
        }
        catch (TimeoutException)
        {
            // A read that is late leaves the groups it did not reach closed.
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogInitializeFailed(ex);
        }
    }

    public void Start()
    {
        core.Run(RunAsync);
        if (StreamReaders is { } readers)
        {
            readers.Changed += RequestRefresh;
            core.Run(readers.RunAsync);
        }
    }

    /// <summary>Applies the setting to every group; false when it changed anything. A setting that throws leaves the group as it was.</summary>
    public bool EvaluateCutovers()
    {
        bool changed;
        lock (_evaluating)
        {
            changed = ApplyCutovers();
        }

        if (changed)
        {
            Changed?.Invoke();
        }

        foreach (var group in _groups)
        {
            TellHeldByMove(group);
        }

        return changed;
    }

    /// <summary>One pass over the switch state, the key moves, the node list and the gate; false when something could not be read, which the next pass retries.</summary>
    public async Task<bool> RefreshAsync(CancellationToken cancellationToken)
    {
        // One pass at a time: acknowledgements reach the store in the order they were made.
        await _refreshing.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var nodes = new NodeCache(store, core.Clock, LogNodesFailed, cancellationToken);
            var healthy = true;
            var groups = _groups;
            var moves = ReadMoves(groups, cancellationToken);

            // The groups with no key move go first and the others as their reads end, so none waits for the state of another group's move.
            foreach (var group in groups.Where(group => Moves?.Follows(group.Group) != true))
            {
                healthy &= await RefreshGroupAsync(group, null, nodes, cancellationToken).ConfigureAwait(false);
            }

            await foreach (var ended in Task.WhenEach(moves).WithCancellation(cancellationToken).ConfigureAwait(false))
            {
                var move = await ended.ConfigureAwait(false);
                cancellationToken.ThrowIfCancellationRequested();
                healthy &= await RefreshGroupAsync(move.Group, move, nodes, cancellationToken).ConfigureAwait(false);
            }

            healthy &= await EvaluateGateAsync(groups, nodes, cancellationToken).ConfigureAwait(false);
            return healthy;
        }
        finally
        {
            _refreshing.Release();
        }
    }

    private static string? GroupHold(GateSnapshot snapshot, GroupCutover group)
    {
        if (!snapshot.Covers(group.Group))
        {
            return "group_not_evaluated";
        }

        return !group.Acked || !group.Durable ? CutoverLost : null;
    }

    private static bool IsAcknowledgement(string record)
    {
        var separator = record.LastIndexOf(':');
        return separator > 0 && long.TryParse(record.AsSpan(separator + 1), System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out var generation) && generation % 2 == 1;
    }

    // The stream keys are listed again for a switch, since a stream that a node of an older build created after the last listing is not in it. The pass that asks holds the gate, and the one the listing wakes records the switch. One request serves every group that waits when it is made; a group that cuts over later, or again, makes its own, so the keys it is recorded on were listed after it last cut over.
    private static bool ListedForSwitch(IStreamReaders source, GroupCutover[] cutOver, GroupCutover group, StreamReaderView readers)
    {
        if (group.KeysRequest is null)
        {
            // Each count is read before the listing is asked for, so a group that changes as it is asked is not served by it.
            var waiting = cutOver.Where(waiting => !waiting.Durable && waiting.KeysRequest is null).Select(waiting => (Group: waiting, Epoch: waiting.SwitchEpoch)).ToList();
            var request = source.ListKeys();
            foreach (var (waiter, epoch) in waiting)
            {
                waiter.AwaitKeys(request, epoch);
            }
        }

        return ListedFor(group, readers);
    }

    // False also for a request that is void, which no listing answers.
    private static bool ListedFor(GroupCutover group, StreamReaderView readers) => readers.KeysRequest >= group.KeysRequest;

    private string? ViewHold(GateSnapshot? snapshot)
    {
        if (snapshot is null)
        {
            return "no_view";
        }

        if (snapshot.Reason is not null)
        {
            return snapshot.Reason;
        }

        var now = core.Clock.GetTimestamp();
        if (core.Clock.GetElapsedTime(snapshot.Stamp, now) > maxViewAge)
        {
            return ViewStale;
        }

        return KeysAged(snapshot.KeysAt, now) ? ViewStale : null;
    }

    // The stream keys may be older than the reads, but not as old as the hold a switch begins: a stream created while they were listed is then found before the hold ends, or the gate is closed by then.
    private bool KeysAged(long? keysAt, long now) =>
        keysAt is { } listed && StreamReaders is { } source && core.Clock.GetElapsedTime(listed, now) >= source.MaxKeyAge;

    private bool ApplyCutovers()
    {
        var changed = false;
        foreach (var group in _groups)
        {
            var reading = CutoverSetting.Get(group.Group);
            if (reading.Failure is { } failure)
            {
                if (_failedPredicate.Add(group.Group))
                {
                    LogPredicateFailed(failure, group.Group);
                }
            }
            else
            {
                _failedPredicate.Remove(group.Group);
            }

            if (!reading.Read)
            {
                changed |= group.UpdateAck();
                continue;
            }

            changed |= group.SetCutOver(reading.Value);
            ClearWanted(group);
        }

        return changed;
    }

    // A group whose setting went back to JSON or null stops counting at once, without waiting for a write; asking again is what makes it count, so this never starts a switch.
    private void ClearWanted(GroupCutover group)
    {
        if (WriteFormat is not { } format || !group.Wanted)
        {
            return;
        }

        // The write path sends the envelope for an answer that has not landed and clears the bit, so this does the same.
        var reading = format.Get(group.Group);
        if (!reading.Read || !WriteFormats.WantsMessagePack(reading.Value))
        {
            group.SetWanted(false);
        }
    }

    private void OnCutoverChanged(string group)
    {
        EvaluateCutovers();
        RequestRefresh();
    }

    private GroupCutover[] Wanted(GroupCutover[] groups)
    {
        if (WriteFormat is not null)
        {
            return [.. groups.Where(group => (group.Wanted || group.Writing) && !SwitchHeld(group))];
        }

        if (Volatile.Read(ref _wanted) == 0)
        {
            return [];
        }

        return SwitchHold is null ? groups : [.. groups.Where(group => !SwitchHeld(group))];
    }

    private bool SwitchHeld(GroupCutover group)
    {
        if (group.Switched || SwitchHold?.Invoke(group.Group) != true)
        {
            return false;
        }

        group.SetWanted(false);
        return true;
    }

    // The states are read together, so a pass waits once for a connection that does not answer.
    private List<Task<MoveRead>> ReadMoves(GroupCutover[] groups, CancellationToken cancellationToken) =>
        Moves is { } moves ? [.. groups.Where(group => moves.Follows(group.Group)).Select(group => ReadMoveAsync(moves, group, cancellationToken))] : [];

    private async Task<MoveRead> ReadMoveAsync(MoveRoutes moves, GroupCutover group, CancellationToken cancellationToken)
    {
        // Taken before the read begins: only an earlier withdrawal is covered by what it finds, and the state may change as soon as the server read it.
        var began = new MoveRead(group, group.Withdrawals, core.Clock.GetTimestamp(), null);
        try
        {
            var read = moves.ReadAsync(group.Group, cancellationToken);
            read.Forget();
            return began with { Stage = await read.WaitAsync(refreshInterval, core.Clock, cancellationToken).ConfigureAwait(false) };
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            if (!cancellationToken.IsCancellationRequested)
            {
                LogMoveReadFailed(ex, group.Group);
            }

            return began;
        }
    }

    // A record that is gone releases nothing: the other nodes keep to the stage they last read.
    private void ApplyMove(GroupCutover group, MoveStage? stage)
    {
        if (stage == MoveStage.Moving)
        {
            Notify(group.SetMoving(true));
        }
        else if (stage == MoveStage.Off && group.Moving)
        {
            Notify(group.SetMoving(false));

            // The next pass confirms the withdrawal, with a state read that begins after it.
            RequestRefresh();
        }
    }

    private void TellHeldByMove(GroupCutover group)
    {
        if (Moves is not { } moves)
        {
            return;
        }

        // A setting that has not answered yet may still say yes; one that only fails does not exist.
        var reading = CutoverSetting.Get(group.Group);
        if (group.TakeHeldByMove(reading.Read ? !reading.Value : reading.Failed, core.Clock, HeldByMoveWait))
        {
            LogHeldByMove(group.Group);
            moves.TellSettingMissing(group.Group);
        }
    }

    private async Task<bool> RefreshGroupAsync(GroupCutover group, MoveRead? move, NodeCache nodes, CancellationToken cancellationToken)
    {
        // The withdrawal this read can confirm: one that happened after it began would not be covered by what it finds.
        var withdrawals = move?.Withdrawals ?? group.Withdrawals;
        var moveKnown = move is not { Stage: null };
        ApplyMove(group, move?.Stage);
        var generation = group.AckGeneration;
        SwitchRead read;
        try
        {
            var step = await ReadOrPublishAsync(group, generation, cancellationToken).ConfigureAwait(false);
            if (!step.Applied)
            {
                LogAckSuperseded(group.Group);
                return false;
            }

            read = step.State;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && !cancellationToken.IsCancellationRequested)
        {
            LogStateReadFailed(ex, group.Group);
            return false;
        }

        switch (read)
        {
            case SwitchRead.Unreadable:
                // Neither switched nor not: the group stays unknown, and fails closed once the last good read is too old.
                LogStateUnreadable(group.Group);
                return false;
            case SwitchRead.Switched:
                Notify(group.LatchSwitched(durable: true));
                break;
            default:
                if (!await ResolveMissingAsync(group, nodes, cancellationToken).ConfigureAwait(false) || !moveKnown)
                {
                    return false;
                }

                group.ConfirmUnswitched(withdrawals, generation, moveLost: move is { Stage: MoveStage.Absent });
                break;
        }

        group.StateRead(move?.BeganAt ?? core.Clock.GetTimestamp());
        TellHeldByMove(group);
        return moveKnown;
    }

    // Every change of the acknowledgement goes to the store before the state is read with it, so a withdrawal and the read that confirms it are one step there.
    private async Task<AckPublish> ReadOrPublishAsync(GroupCutover group, long generation, CancellationToken cancellationToken)
    {
        var cutoverStore = store ?? throw new InvalidOperationException("The router has no connection to keep the cutover state on.");

        // Told on every pass while the node is advertised without agreeing: Redis may have come back with the record of an earlier agreement.
        if (generation % 2 == 0 && group.PublishedGeneration == generation && !group.Acked)
        {
            return new AckPublish(true, await cutoverStore.ReadStateAsync(group.Group, cancellationToken).ConfigureAwait(false));
        }

        if (OwnField.Length == 0)
        {
            throw new InvalidOperationException("The router has no node field to record its acknowledgement under.");
        }

        var published = await cutoverStore.PublishAckAsync(group.Group, OwnField, _incarnation, generation, cancellationToken).ConfigureAwait(false);
        if (published.Applied)
        {
            Notify(group.SetPublished(generation));
        }

        return published;
    }

    // No key: never switched, or lost. A node that saw the switch, or a peer that reports it, restores the key; with neither, the group is not switched.
    private async Task<bool> ResolveMissingAsync(GroupCutover group, NodeCache nodes, CancellationToken cancellationToken)
    {
        if (!group.Switched)
        {
            var list = await nodes.GetAsync().ConfigureAwait(false);
            if (list is null)
            {
                return false;
            }

            if (!CutoverGateEvaluator.SwitchedBy(list, Scope, group.Group, Fresh))
            {
                return true;
            }

            Notify(group.LatchSwitched(durable: false));
            LogSwitchFromPeers(group.Group);
        }
        else
        {
            group.SetDurable(false);
            LogStateLost(group.Group);
        }

        return await WriteStateAsync(group, cancellationToken).ConfigureAwait(false);
    }

    private async Task<bool> WriteStateAsync(GroupCutover group, CancellationToken cancellationToken)
    {
        try
        {
            await store!.RestoreSwitchAsync(group.Group, cancellationToken).ConfigureAwait(false);
            group.SetDurable(true);
            return true;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && !cancellationToken.IsCancellationRequested)
        {
            LogStateWriteFailed(ex, group.Group);
            return false;
        }
    }

    private async Task<bool> EvaluateGateAsync(GroupCutover[] groups, NodeCache nodes, CancellationToken cancellationToken)
    {
        var wanted = Wanted(groups);
        // Read once, so the pass judges and stamps the same listing.
        var readers = StreamReaders?.View;
        var reason = await GateReasonAsync(wanted, nodes, readers, cancellationToken).ConfigureAwait(false);
        // A listing is asked for again by the pass that next comes to record a switch, and a group that is not wanted waits for none: the one it had may be over before it is wanted again.
        foreach (var group in groups.Where(group => reason != StreamKeysPending || Array.IndexOf(wanted, group) < 0))
        {
            group.ForgetKeys();
        }

        await AccountForReadersAsync(nodes).ConfigureAwait(false);
        if (reason == NodeListUnreadable && _snapshot is not null)
        {
            // As the format negotiation does: the last view stands until it is too old. A view that is too old holds every group, asking or not.
            var held = ViewHold(_snapshot);
            LogGroupHolds(groups, held == ViewStale ? [] : wanted, held);
            return false;
        }

        var snapshot = new GateSnapshot(reason, ViewStamp(nodes, readers), [.. wanted.Select(group => group.Group)]) { KeysAt = readers?.KeysAt };
        var wasOpen = _snapshot is { Reason: null };
        _snapshot = snapshot;
        if (wasOpen != (reason is null))
        {
            LogGate(reason ?? "open");
        }

        LogGroupHolds(groups, wanted, reason);

        return reason is not (NodeListUnreadable or StreamReadersUnreadable or StateNotWritten or AckNotRecorded or AckChanged or ViewStale);
    }

    // A group that does not ask while others do is held for that, whatever holds the ones that ask.
    private void LogGroupHolds(GroupCutover[] groups, GroupCutover[] wanted, string? reason)
    {
        foreach (var group in groups)
        {
            var hold = wanted.Length > 0 && Array.IndexOf(wanted, group) < 0 ? NotWanted : reason;

            // A reason that could not be logged is not recorded, so it is logged once Debug is turned on.
            if (!logger.IsEnabled(LogLevel.Debug))
            {
                hold = null;
            }

            if (hold == group.LoggedHold)
            {
                continue;
            }

            group.LoggedHold = hold;
            if (hold is not null)
            {
                LogGroupHold(group.Group, hold);
            }
        }
    }

    // The listing is told which groups a live router entry accounts for, so it looks up only the others. It is told on every pass, since it lists whether a format is wanted or not. An entry counts until it is three intervals short of stale: by the time it is stale, a listing made after it stopped counting has looked its group up, so a node that went without a word does not close the gate.
    private async Task AccountForReadersAsync(NodeCache nodes)
    {
        if (StreamReaders is { } source && await nodes.GetAsync().ConfigureAwait(false) is { } list)
        {
            var young = Fresh - (3 * refreshInterval);
            source.Account(CutoverGateEvaluator.LiveIdentities(list, Scope, young, ownStreams: true), CutoverGateEvaluator.LiveIdentities(list, Scope, young, ownStreams: false));
        }
    }

    // A view is as old as the oldest read it rests on, not as the pass that ended on it.
    private long ViewStamp(NodeCache nodes, StreamReaderView? readers)
    {
        var stamp = nodes.ReadAt ?? core.Clock.GetTimestamp();
        return readers is null ? stamp : Math.Min(stamp, readers.GroupsAt);
    }

    // A switch also rests on the listing of the stream keys, which began before the groups were read: the time it took counts.
    private long SwitchStamp(NodeCache nodes, StreamReaderView? readers)
    {
        var stamp = ViewStamp(nodes, readers);
        return readers is null ? stamp : Math.Min(stamp, readers.KeysAt);
    }

    // The gate is one for the whole stack while the choice is per group: it opens only when every group that wants MessagePack is cut over, acknowledged and switched, so one closed group holds them all and a group that does not want it never does.
    private async Task<string?> GateReasonAsync(GroupCutover[] cutOver, NodeCache nodes, StreamReaderView? readers, CancellationToken cancellationToken)
    {
        if (cutOver.Length == 0)
        {
            return WriteFormat is null && Volatile.Read(ref _wanted) == 1 ? NoCutover : NotWanted;
        }

        if (cutOver.Any(group => !group.CutOver))
        {
            return GroupNotCutOver;
        }

        if (cutOver.Any(group => !group.Acked))
        {
            return "unacknowledged";
        }

        var list = await nodes.GetAsync().ConfigureAwait(false);
        if (list is null)
        {
            return NodeListUnreadable;
        }

        // The node list is judged first, so what it shows holds the gate whatever the streams show. A listing that is missing or too old shows no reader and opens nothing.
        var reads = ReadsOf(readers, nodes);
        var listed = StreamReaders is null || reads is not null;
        var verdict = CutoverGateEvaluator.Evaluate(list, Scope, OwnField, [.. cutOver.Select(group => group.Group)], Fresh, reads);
        if (verdict.Blocker is not null)
        {
            if (verdict.StreamReaders is { } unaccounted)
            {
                LogUnaccountedStreamReaders(unaccounted);
            }

            return verdict.Blocker;
        }

        if (cutOver.Any(group => !verdict.Satisfied.Contains(group.Group)))
        {
            return "node_not_cut_over";
        }

        if (!listed)
        {
            return StreamReadersUnreadable;
        }

        return await RecordSwitchesAsync(cutOver, verdict.Required, nodes, readers, cancellationToken).ConfigureAwait(false);
    }

    // Null with no check, and with a listing that is missing, too old, or of stream keys that are too old. A departing entry is given the slack the format negotiation gives an advertisement.
    private StreamReads? ReadsOf(StreamReaderView? readers, NodeCache nodes)
    {
        if (StreamReaders is null || readers is null)
        {
            return null;
        }

        var now = core.Clock.GetTimestamp();
        if (core.Clock.GetElapsedTime(readers.GroupsAt, now) > maxViewAge || KeysAged(readers.KeysAt, now))
        {
            return null;
        }

        return new StreamReads(readers.SinceRead, readers.SinceOwnRead, core.Clock.GetElapsedTime(readers.GroupsAt, nodes.ReadAt ?? readers.GroupsAt), refreshInterval + refreshInterval);
    }

    // The point of no return is recorded before any write can use it, and only against the acknowledgements as they are in the store at that moment.
    private async Task<string?> RecordSwitchesAsync(GroupCutover[] cutOver, IReadOnlyList<string> required, NodeCache nodes, StreamReaderView? readers, CancellationToken cancellationToken)
    {
        foreach (var group in cutOver.Where(group => !group.Durable))
        {
            if (SwitchHeld(group))
            {
                return NotWanted;
            }

            if (StreamReaders is { } source)
            {
                // A node may not agree for as long as its setting is off, and a listing reads every key name, so none is asked for before.
                if (group.KeysRequest is null && (await ReadAgreementsAsync(group, required, cancellationToken).ConfigureAwait(false)).Refused is { } early)
                {
                    return early;
                }

                if (!ListedForSwitch(source, cutOver, group, readers!))
                {
                    return StreamKeysPending;
                }
            }

            var refused = await CommitAsync(group, required, SwitchStamp(nodes, readers), readers, cancellationToken).ConfigureAwait(false);
            if (refused is not null)
            {
                return refused;
            }
        }

        return null;
    }

    // Not latched until the store has taken it: a commit that is refused, or whose answer never came, is validated again when it runs, so a node that withdrew meanwhile is not bound by it, and a later read finds it if it did run.
    private async Task<string?> CommitAsync(GroupCutover group, IReadOnlyList<string> required, long viewStamp, StreamReaderView? readers, CancellationToken cancellationToken)
    {
        var (expected, refused) = await ReadAgreementsAsync(group, required, cancellationToken).ConfigureAwait(false);
        if (refused is not null)
        {
            return refused;
        }

        try
        {
            if (SwitchHeld(group))
            {
                return NotWanted;
            }

            // A view that grew too old while the pass ran no longer shows who joined since, and stream keys that did no longer show the streams created since.
            var now = core.Clock.GetTimestamp();
            if (core.Clock.GetElapsedTime(viewStamp, now) > maxViewAge || KeysAged(readers?.KeysAt, now))
            {
                return ViewStale;
            }

            // A group that withdrew or stopped asking while the acknowledgements were read has no listing made for it any more, as one that did so between two passes.
            if (readers is not null && !ListedFor(group, readers))
            {
                return StreamKeysPending;
            }

            // The store learns of a setting that went off only with the next pass, and a group that its key move holds stays acknowledged here.
            if (!group.CutOver)
            {
                return GroupNotCutOver;
            }

            if (!await store!.CommitSwitchAsync(group.Group, expected, cancellationToken).ConfigureAwait(false))
            {
                return AckChanged;
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && !cancellationToken.IsCancellationRequested)
        {
            LogStateWriteFailed(ex, group.Group);
            return StateNotWritten;
        }

        Notify(group.LatchSwitched(durable: true));
        return null;
    }

    // The acknowledgement records a switch of the group rests on, or why it cannot rest on them.
    private async Task<(List<KeyValuePair<string, string>> Records, string? Refused)> ReadAgreementsAsync(GroupCutover group, IReadOnlyList<string> required, CancellationToken cancellationToken)
    {
        var agreed = new List<KeyValuePair<string, string>>(required.Count);
        try
        {
            var records = await store!.ReadAcksAsync(group.Group, cancellationToken).ConfigureAwait(false);
            foreach (var field in required)
            {
                if (!records.TryGetValue(field, out var record) || !IsAcknowledgement(record))
                {
                    return ([], AckNotRecorded);
                }

                agreed.Add(new(field, record));
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && !cancellationToken.IsCancellationRequested)
        {
            LogStateWriteFailed(ex, group.Group);
            return ([], StateNotWritten);
        }

        return (agreed, null);
    }

    private void Notify(bool changed)
    {
        if (changed)
        {
            Changed?.Invoke();
        }
    }

    // On a change of the names, and again after StreamReaderLogEvery, so a group that stays does not flood the log.
    private void LogUnaccountedStreamReaders(IReadOnlyList<string> groups)
    {
        var names = string.Join(", ", groups);
        var now = core.Clock.GetTimestamp();
        if (names == _loggedStreamReaders && core.Clock.GetElapsedTime(_loggedStreamReadersAt, now) < StreamReaderLogEvery)
        {
            return;
        }

        _loggedStreamReaders = names;
        _loggedStreamReadersAt = now;
        LogStreamReadersWithoutRouter(names);
    }

    private async Task RunAsync(CancellationToken cancellationToken)
    {
        var last = core.Clock.GetTimestamp();
        var failures = 0;
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(PollInterval, core.Clock, cancellationToken).ConfigureAwait(false);
                if (EvaluateCutovers())
                {
                    RequestRefresh();
                }

                var wait = failures == 0 ? refreshInterval : RouterAdvertiser.Backoff(failures, refreshInterval);
                if (Interlocked.Exchange(ref _refreshRequested, 0) == 1 || core.Clock.GetElapsedTime(last) >= wait)
                {
                    var began = core.Clock.GetTimestamp();
                    failures = await RefreshAsync(cancellationToken).ConfigureAwait(false) ? 0 : failures + 1;
                    last = DueFrom(began, failures);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                failures++;
                last = core.Clock.GetTimestamp();
                LogLoopFailed(ex);
            }
        }
    }

    // A pass that succeeded keeps its cadence from its start. One that failed waits for its backoff from its end, so a pass that took long to fail still waits.
    private long DueFrom(long began, int failures) => failures == 0 ? began : core.Clock.GetTimestamp();

    [LoggerMessage(Level = LogLevel.Warning, Message = "The cutover setting for group {Group} threw. The group keeps its previous cutover decision.")]
    private partial void LogPredicateFailed(Exception exception, string group);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The switch state of group {Group} could not be read; the group fails closed once its last good read is too old.")]
    private partial void LogStateReadFailed(Exception exception, string group);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The switch state of group {Group} holds a value this version does not know; the group fails closed once its last good read is too old.")]
    private partial void LogStateUnreadable(string group);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The switch state of group {Group} is gone from Redis; this node, which saw the group switched, writes it again.")]
    private partial void LogStateLost(string group);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The switch state of group {Group} is missing from Redis, but a node reports the group switched; it is treated as switched and written again.")]
    private partial void LogSwitchFromPeers(string group);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The switch state of group {Group} could not be written; MessagePack writes stay held.")]
    private partial void LogStateWriteFailed(Exception exception, string group);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The store holds a later acknowledgement of this node for group {Group}; the group stays unconfirmed until the next pass.")]
    private partial void LogAckSuperseded(string group);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The state of the key move of group {Group} could not be read; the group keeps its path, and one that has not cut over fails closed once its last good read is too old.")]
    private partial void LogMoveReadFailed(Exception exception, string group);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The cutover setting of group {Group} is off or missing, but its key move is not at off: the group stays on the library path. Turn the setting on and keep it on.")]
    private partial void LogHeldByMove(string group);

    [LoggerMessage(Level = LogLevel.Information, Message = "The format gate is {State}.")]
    private partial void LogGate(string state);

    [LoggerMessage(Level = LogLevel.Debug, Message = "The format gate is closed for group {Group}: {Reason}.")]
    private partial void LogGroupHold(string group, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The first read of the cutover state failed or was late. Groups with unknown state fail closed until a read succeeds.")]
    private partial void LogInitializeFailed(Exception exception);

    [LoggerMessage(Level = LogLevel.Warning, Message = "A cutover step failed and will be retried.")]
    private partial void LogLoopFailed(Exception exception);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The node list could not be read for the cutover. The gate stays closed and the state of an absent key cannot be told from a lost one.")]
    private partial void LogNodesFailed(Exception exception);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The cutover gate stays closed: consumer groups on the application's streams are read by nodes that have no router entry (an older application build can be one): {Groups}. Stop those nodes, or attest that they read the new format with Cutover:IgnoreStreamReaders (all groups) or Cutover:IgnoredStreamReaders (named groups).")]
    private partial void LogStreamReadersWithoutRouter(string groups);

    /// <summary>One read of the state of a group's key move: the withdrawals counted before it began, when it began, and what it found; null when the state could not be read, which says nothing about the move.</summary>
    private sealed record MoveRead(GroupCutover Group, long Withdrawals, long BeganAt, MoveStage? Stage);

    private sealed record GateSnapshot(string? Reason, long Stamp, string[] Groups)
    {
        /// <summary>When the listing of the stream keys the view rests on began; null with no stream listing.</summary>
        public long? KeysAt { get; init; }

        public bool Covers(string group) => Array.IndexOf(Groups, group) >= 0;
    }

    /// <summary>One read of the node hash per pass, shared by the groups; null when it failed.</summary>
    private sealed class NodeCache(ICutoverStore? store, TimeProvider clock, Action<Exception> onFailure, CancellationToken cancellationToken)
    {
        private IReadOnlyList<NodeEntry>? _nodes;
        private bool _failed;

        /// <summary>When the read of the node hash began; null before it.</summary>
        public long? ReadAt { get; private set; }

        public async Task<IReadOnlyList<NodeEntry>?> GetAsync()
        {
            if (_nodes is not null || _failed)
            {
                return _nodes;
            }

            try
            {
                ReadAt ??= clock.GetTimestamp();
                _nodes = await (store ?? throw new InvalidOperationException("The router has no connection to read the node list on.")).ReadNodesAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException && !cancellationToken.IsCancellationRequested)
            {
                _failed = true;
                onFailure(ex);
            }

            return _nodes;
        }
    }
}
