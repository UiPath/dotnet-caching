using System.Collections.Concurrent;
using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The leader step that retires the drained side of a stream and marks it, with the two approvals that resolve a stuck stream.</summary>
internal sealed class StreamDrainGate(MovePlacement placement, TimeProvider time, Action<string, string>? report = null, TimeSpan? pendingAlert = null, TimeSpan? abandonIdle = null, Func<CancellationToken, Task<DrainNodeList?>>? nodeList = null, StreamMoveHold? hold = null, Func<IDatabase, bool>? countsAttempts = null, Func<string, long?>? leaderTerm = null)
{
    public const string AbandonConfirmation = ApprovalKinds.StreamGroupAbandonConfirmation;
    public const string DiscardConfirmation = ApprovalKinds.StreamDrainDiscardConfirmation;

    internal const string DrainPendingAlert = "drain_pending";
    internal const string SideMismatchAlert = "side_mismatch";
    internal const string DrainDiscardedAlert = "drain_discarded";

    private const string BadMark = "The drain mark was refused as a bad argument.";
    private const string BadSnapshot = "The snapshot of the stream came back in another shape.";
    private const string NoSuchKey = "no such key";
    private const string UnknownSubcommand = "unknown subcommand";
    private const string NoGroup = "NOGROUP";
    private const string StreamStart = "-";
    private const char CountSeparator = ':';
    private const char GroupSeparator = '/';
    private const int NamedInAlert = 5;

    // The evidence of a discard approval that a retire has used: it allows no further delete.
    private const string SpentEvidence = "spent";

    // The term of a node that does not hold the lease.
    private const long NoTerm = -1;

    // Told apart from "no group holds the stream", whose list of names is empty.
    private const string NoGroupLeft = "\0";

    private static readonly TimeSpan DefaultPendingAlert = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan DefaultAbandonIdle = TimeSpan.FromMinutes(5);

    private readonly ConcurrentDictionary<(string Group, string Stream, string StateId), Waiting> _waiting = new();
    // By group, stream and identity: the newest entry of the source's stream when this node first looked as the leader with every node at forward copied.
    // It stays right for as long as the identity does, also when the lease was lost and taken again.
    private readonly ConcurrentDictionary<(string Group, string Stream, string StateId), string> _upTo = new();
    // The groups whose retire told the hold which nodes are departed.
    private readonly ConcurrentDictionary<string, bool> _departedHeld = new(StringComparer.Ordinal);
    private readonly TimeSpan _pendingAlert = pendingAlert ?? DefaultPendingAlert;
    private readonly TimeSpan _abandonIdle = abandonIdle ?? DefaultAbandonIdle;
    private readonly AbsentStreamGroups _absent = new(time, leaderTerm is { } termOf ? group => termOf(group) ?? NoTerm : null);
    private readonly Func<IDatabase, bool> _countsAttempts = countsAttempts ?? CutoverStreamGroups.PrimariesCountAttempts;

    /// <summary>Whether the drained side of the stream is marked for this move and direction; a mark of an earlier move does not count.</summary>
    public static bool IsDrained(StateRecord state, string stream)
    {
        var (_, drained) = DrainedSide(state);
        var mark = state.Field(MoveScripts.DrainMarkField(stream, drained));
        return state.MoveId is { } moveId && mark.StartsWith(string.Create(CultureInfo.InvariantCulture, $"{moveId}:{state.Direction}:{drained}:"), StringComparison.Ordinal);
    }

    public static void RequireConsent(string kind, string text, string confirm, string operatorId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operatorId);
        if (confirm != text)
        {
            throw new ArgumentException($"The {kind} approval needs exactly this text: \"{text}\".", nameof(confirm));
        }
    }

    /// <summary>The kind of a stream approval stored in <paramref name="field"/> that can still be used, or null.</summary>
    public static string? StandingStreamApproval(StateRecord state, string field)
    {
        var name = field[StateFields.ApprovalPrefix.Length..];
        var colon = name.IndexOf(CountSeparator, StringComparison.Ordinal);
        var kind = colon < 0 ? string.Empty : name[..colon];
        if (kind == ApprovalKinds.StreamGroupAbandon)
        {
            return IsUsableAbandonment(state, field, name[(colon + 1)..]) ? kind : null;
        }

        return kind == ApprovalKinds.StreamDrainDiscard
            && Approval.TryParse(kind, state.Field(field)) is { } approval && approval.Identity == state.Identity && approval.Evidence != SpentEvidence
                ? kind
                : null;
    }

    /// <summary>Retires the drained side of the stream once it is drained or an approved discard still matches, then writes the mark; safe to run again.</summary>
    public async Task<StreamRetireOutcome> RetireAsync(string group, StateRecord state, string stream, CancellationToken cancellationToken, Func<Task<DrainNodeList?>>? nodes = null)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (!IsRetirable(state) || state.MoveId is not { } moveId)
        {
            return StreamRetireOutcome.NotReady;
        }

        var (side, drained) = DrainedSide(state);
        MoveScripts.CheckDrainMarkField(stream, drained);
        PruneWaiting(group, stream, state.Id);
        var upTo = await UpToAsync(group, state, stream).WaitAsync(cancellationToken).ConfigureAwait(false);
        await DestroyDepartedAsync(group, state, stream, nodes, cancellationToken).ConfigureAwait(false);
        var abandoned = await AbandonedAsync(state, stream).ConfigureAwait(false);
        var (discard, spent) = await TakeDiscardAsync(group, state, stream).ConfigureAwait(false);
        var control = placement.Names(side).ControlFor(group, stream);
        var scripts = placement.WitnessScripts(side);
        var code = await scripts.StreamRetireAsync(stream, control, state.Id, drained, discard, abandoned, upTo).WaitAsync(cancellationToken).ConfigureAwait(false);
        if (code == MoveScripts.DrainCountChanged)
        {
            // The approved counts no longer hold; a stream that drained meanwhile needs no discard.
            discard = null;
            code = await scripts.StreamRetireAsync(stream, control, state.Id, drained, null, abandoned, upTo).WaitAsync(cancellationToken).ConfigureAwait(false);
        }

        if (code == MoveScripts.StreamNotDrained && spent)
        {
            return StreamRetireOutcome.DiscardVoid;
        }

        return await OutcomeAsync(code, group, state, stream, new Retired(drained, abandoned.Count, discard is not null, moveId)).ConfigureAwait(false);
    }

    /// <summary>The node list as one read, or null where there is none to read.</summary>
    public Task<DrainNodeList?> ReadNodeListAsync(CancellationToken cancellationToken) =>
        nodeList is null ? Task.FromResult<DrainNodeList?>(null) : nodeList(cancellationToken);

    /// <summary>Counts how long the groups of absent nodes have stood still; it destroys nothing and releases nothing from the hold.</summary>
    public async Task LookAsync(string group, StateRecord state, string stream, Func<Task<DrainNodeList?>> nodes, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (nodeList is not null)
        {
            await JudgeAsync(group, state, stream, await nodes().WaitAsync(cancellationToken).ConfigureAwait(false), cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>Drops what was judged and waited for in a move of the group, so the next one starts again.</summary>
    public void Forget(string group)
    {
        ForgetWaiting(group);
        _absent.Forget(group);
        if (_departedHeld.TryRemove(group, out _))
        {
            hold?.UpdateDeparted(null);
        }
    }

    /// <summary>What a discard would delete now: the entries of the stream and the pending total of the groups not abandoned.</summary>
    public async Task<StreamDrainCounts> InspectAsync(StateRecord state, string stream)
    {
        var (side, _) = DrainedSide(state);
        var snapshot = await SnapshotAsync(side, stream).ConfigureAwait(false);
        return new StreamDrainCounts(snapshot.Length, LivePending(state, stream, snapshot));
    }

    /// <summary>Stores the consent to skip a group of the stream that exists and has no consumer active within the idle threshold; it holds only while the group stays where it is.</summary>
    public async Task<ApproveResult> ApproveAbandonAsync(string group, StateRecord state, string stream, string consumerGroup, string confirm, string operatorId, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerGroup);
        RequireConsent(ApprovalKinds.StreamGroupAbandon, AbandonConfirmation, confirm, operatorId);
        if (!IsRetirable(state) || IsDrained(state, stream))
        {
            return ApproveResult.NotApplicable;
        }

        var (side, _) = DrainedSide(state);
        var found = (await GroupsAsync(side, stream).WaitAsync(cancellationToken).ConfigureAwait(false)).FirstOrDefault(g => g.Name == consumerGroup);
        if (found.Name is null || await HasLiveConsumerAsync(side, stream, consumerGroup).WaitAsync(cancellationToken).ConfigureAwait(false))
        {
            return ApproveResult.NotApplicable;
        }

        return await StoreAsync(group, state, AbandonField(stream) + consumerGroup, ApprovalKinds.StreamGroupAbandon, found.LastDeliveredId ?? string.Empty, confirm, operatorId, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Whether the drained side of the stream holds an entry or a pending delivery, which outlives an entry that was trimmed; false for one that is gone.</summary>
    public async Task<bool> HoldsWorkAsync(StateRecord state, string stream)
    {
        var (side, _) = DrainedSide(state);
        var snapshot = await SnapshotAsync(side, stream).ConfigureAwait(false);
        return snapshot.Length > 0 || snapshot.Groups.Any(g => g.Pending > 0);
    }

    /// <summary>Stores the consent to delete the stream while it still holds the counts <see cref="InspectAsync"/> shows now and the same last entry, so a stream written again after a discard needs consent of its own.</summary>
    public async Task<ApproveResult> ApproveDiscardAsync(string group, StateRecord state, string stream, string confirm, string operatorId, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        RequireConsent(ApprovalKinds.StreamDrainDiscard, DiscardConfirmation, confirm, operatorId);
        if (!IsRetirable(state))
        {
            return ApproveResult.NotApplicable;
        }

        // The counts, the group positions and the last entry come from one read, so the approval describes one stream and not parts of two.
        var (side, _) = DrainedSide(state);
        var snapshot = await SnapshotAsync(side, stream).WaitAsync(cancellationToken).ConfigureAwait(false);
        var pending = LivePending(state, stream, snapshot);
        if (snapshot.Length == 0 && pending == 0)
        {
            return ApproveResult.NotApplicable;
        }

        var evidence = string.Create(CultureInfo.InvariantCulture, $"{snapshot.Length}{CountSeparator}{pending}{CountSeparator}{snapshot.Last}");
        return await StoreAsync(group, state, DiscardField(stream), ApprovalKinds.StreamDrainDiscard, evidence, confirm, operatorId, cancellationToken).ConfigureAwait(false);
    }

    // The rest of the field is the length of the stream name, the name and the group. Where the group stands now is not in the state.
    private static bool IsUsableAbandonment(StateRecord state, string field, string rest)
    {
        var colon = rest.IndexOf(CountSeparator, StringComparison.Ordinal);
        if (colon < 0 || !int.TryParse(rest.AsSpan(0, colon), NumberStyles.None, CultureInfo.InvariantCulture, out var length) || length > rest.Length - colon - 2)
        {
            return false;
        }

        var stream = rest.Substring(colon + 1, length);
        return Approved(state, stream).ContainsKey(field[AbandonField(stream).Length..]);
    }

    private static bool IsNoGroup(RedisServerException ex) => ex.Message.StartsWith(NoGroup, StringComparison.OrdinalIgnoreCase);

    private static bool Holds(SnapshotGroup group, string last) => group.Pending > 0 || AbsentStreamGroups.Before(group.Delivered, last);

    private static bool HasUsableDiscard(StateRecord state, string stream) =>
        Approval.TryParse(ApprovalKinds.StreamDrainDiscard, state.Field(DiscardField(stream))) is { } approval && approval.Identity == state.Identity && Counts(approval.Evidence) is not null;

    private static bool IsReadRefused(Exception ex) =>
        RedisUtils.IsDenied(ex) || RedisUtils.IsUnsupportedCommand(ex) || (ex is RedisServerException && ex.Message.Contains(UnknownSubcommand, StringComparison.OrdinalIgnoreCase));

    private static bool IsRetirable(StateRecord state) => state is { State: KeyMoveStates.Copied, NPop: 1, Durable: true } && state.AllAck == state.Id;

    // The forward move drains the Src, whose copy the move calls old; the way back drains the Dst, the new side of the forward move.
    private static (RecordSide Side, string Drained) DrainedSide(StateRecord state) =>
        state.Direction == MoverPasses.Forward ? (RecordSide.Src, DrainSides.Old) : (RecordSide.Dst, DrainSides.New);

    // The stream's length is part of the field, so the groups of stream a and of stream a/b never share a prefix.
    private static string AbandonField(string stream) =>
        string.Create(CultureInfo.InvariantCulture, $"{StateFields.ApprovalPrefix}{ApprovalKinds.StreamGroupAbandon}{CountSeparator}{stream.Length}{CountSeparator}{stream}{GroupSeparator}");

    private static string DiscardField(string stream) => $"{StateFields.ApprovalPrefix}{ApprovalKinds.StreamDrainDiscard}{CountSeparator}{stream}";

    // The abandonments that count for the stream. One marked for this move was retired once and written again since: an abandonment approved before that
    // names a group of the earlier stream, which a subscriber may have made again at the same position, so none counts.
    private static Dictionary<string, string> Approved(StateRecord state, string stream)
    {
        var found = new Dictionary<string, string>(StringComparer.Ordinal);
        if (IsDrained(state, stream))
        {
            return found;
        }

        var prefix = AbandonField(stream);
        foreach (var (field, value) in state.Values ?? new Dictionary<string, string>())
        {
            if (field.StartsWith(prefix, StringComparison.Ordinal) && Approval.TryParse(ApprovalKinds.StreamGroupAbandon, value) is { } approval && approval.Identity == state.Identity)
            {
                found[field[prefix.Length..]] = approval.Evidence;
            }
        }

        return found;
    }

    private static long LivePending(StateRecord state, string stream, StreamSnapshot snapshot) => Live(state, stream, snapshot).Sum(g => g.Pending);

    private static IEnumerable<SnapshotGroup> Live(StateRecord state, string stream, StreamSnapshot snapshot)
    {
        var approved = Approved(state, stream);
        return snapshot.Groups.Where(g => !(approved.TryGetValue(g.Name, out var at) && at == g.Delivered));
    }

    private static List<(string Group, string Position)> Abandoned(StateRecord state, string stream, StreamGroupInfo[] groups)
    {
        var approved = Approved(state, stream);
        return [.. groups.Where(g => approved.TryGetValue(g.Name ?? string.Empty, out var evidence) && evidence == g.LastDeliveredId).Select(g => (g.Name, g.LastDeliveredId ?? string.Empty))];
    }

    private static (long Length, long Pending, string Last)? Counts(string evidence)
    {
        var parts = evidence.Split(CountSeparator);
        return parts.Length == 3
            && long.TryParse(parts[0], NumberStyles.None, CultureInfo.InvariantCulture, out var length)
            && long.TryParse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture, out var pending)
                ? (length, pending, parts[2])
                : null;
    }

    // The approved discard, spent before the retire that may delete by it: a delete whose mark was not written leaves no approval behind for a stream made
    // again with the same last entry and counts. Spent says that an approval was used, on this pass or before.
    private async Task<((long Length, long Pending, string Last)? Discard, bool Spent)> TakeDiscardAsync(string group, StateRecord state, string stream)
    {
        var field = DiscardField(stream);
        var text = state.Field(field);
        if (Approval.TryParse(ApprovalKinds.StreamDrainDiscard, text) is not { } approval || approval.Identity != state.Identity)
        {
            return (null, false);
        }

        if (Counts(approval.Evidence) is not { } counts)
        {
            return (null, approval.Evidence == SpentEvidence);
        }

        var spent = approval with { Evidence = SpentEvidence };
        var taken = await placement.WitnessScripts(RecordSide.Dst).DiscardTakeAsync(placement.State(group).Key, state.Id, field, text, spent.Encode()).ConfigureAwait(false);
        return (taken ? counts : null, taken);
    }

    // A group is named for its node. One whose node left, went stale or is judged absent can never read again, so it must not hold the retire.
    private async Task DestroyDepartedAsync(string group, StateRecord state, string stream, Func<Task<DrainNodeList?>>? pass, CancellationToken cancellationToken)
    {
        if (nodeList is null)
        {
            return;
        }

        var nodes = await (pass?.Invoke() ?? nodeList(cancellationToken)).ConfigureAwait(false);
        var term = leaderTerm?.Invoke(group);
        var (holding, absent) = await JudgeAsync(group, state, stream, nodes, cancellationToken).ConfigureAwait(false);

        // Only the drain acts on a judgement of an absent node: the hold lets go of the nodes that left or went stale, and of no other.
        hold?.UpdateDeparted(nodes?.Departed);
        _departedHeld[group] = true;
        // A discard that this pass takes names the pending total, which a removal would change.
        if (HasUsableDiscard(state, stream))
        {
            return;
        }

        var stillAbsent = await StillAbsentAsync(group, absent, term, cancellationToken).ConfigureAwait(false);
        var doomed = holding
            .Where(g => nodes?.Departed?.Contains(g.Name) ?? false)
            .Select(g => new StreamGroupEvidence(g.Name))
            .Concat(stillAbsent)
            .ToList();
        if (doomed.Count == 0)
        {
            return;
        }

        // A removed group that its node makes again starts its wait again, also when the reply of the removal is lost.
        foreach (var judged in stillAbsent)
        {
            _absent.Restart(group, stream, judged.Name);
        }

        var (side, drained) = DrainedSide(state);
        var control = placement.Names(side).ControlFor(group, stream);
        foreach (var chunk in doomed.Chunk(MoveScripts.MaxDrainMembers))
        {
            await placement.WitnessScripts(side).StreamGroupsDestroyAsync(stream, control, state.Id, drained, chunk).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    // The absent groups that may still go: the node list is read again, as a node may have come back since the pass read it, and only the leader that
    // judged them removes them.
    private async Task<List<StreamGroupEvidence>> StillAbsentAsync(string group, List<StreamGroupEvidence> absent, long? term, CancellationToken cancellationToken)
    {
        if (absent.Count == 0 || (await nodeList!(cancellationToken).ConfigureAwait(false))?.Listed is not { } listed || !StillLeads(group, term))
        {
            return [];
        }

        return [.. absent.Where(judged => !listed.Contains(judged.Name))];
    }

    private bool StillLeads(string group, long? term) => leaderTerm is null || (term is not null && leaderTerm(group) == term);

    // The groups that hold the retire and are not of a listed node, or are of a departed one, and those of them judged absent.
    private async Task<(List<SnapshotGroup> Holding, List<StreamGroupEvidence> Absent)> JudgeAsync(string group, StateRecord state, string stream, DrainNodeList? nodes, CancellationToken cancellationToken)
    {
        var (side, _) = DrainedSide(state);
        var judges = nodes is { Departed: not null } or { Listed: not null };
        var snapshot = judges ? await SnapshotAsync(side, stream, KnownUpTo(group, state, stream)).WaitAsync(cancellationToken).ConfigureAwait(false) : new StreamSnapshot(0, string.Empty, string.Empty, []);
        var holding = await HoldingAsync(group, state, stream, snapshot, MayGo).WaitAsync(cancellationToken).ConfigureAwait(false);
        var idleTimes = nodes?.Listed is not null && _countsAttempts(placement.Database(side))
            ? name => JudgedIdleTimesAsync(side, stream, name).WaitAsync(cancellationToken)
            : (Func<string, Task<IReadOnlyList<TimeSpan>?>>?)null;
        var move = string.Create(CultureInfo.InvariantCulture, $"{state.MoveId}:{state.Direction}");

        // Whether a group stands still shows in all it has not read, so by the newest entry of the stream and not by the one it must have passed.
        return (holding, await _absent.JudgeAsync(group, stream, move, nodes, snapshot.Last, [.. holding.Select(g => (g.Name, g.Delivered, g.Pending))], idleTimes).ConfigureAwait(false));

        bool MayGo(SnapshotGroup held) => nodes?.Listed?.Contains(held.Name) != true || nodes.Departed?.Contains(held.Name) == true;
    }

    // The groups of the snapshot, of those asked for, that hold the retire.
    private async Task<List<SnapshotGroup>> HoldingAsync(string group, StateRecord state, string stream, StreamSnapshot snapshot, Func<SnapshotGroup, bool> asked)
    {
        var (side, _) = DrainedSide(state);
        var upTo = KnownUpTo(group, state, stream);
        var holding = new List<SnapshotGroup>();
        foreach (var candidate in snapshot.Groups.Where(asked))
        {
            if (await HoldsRetireAsync(side, stream, candidate, snapshot.Newest, upTo).ConfigureAwait(false))
            {
                holding.Add(candidate);
            }
        }

        return holding;
    }

    // Null for a group that is gone.
    private async Task<IReadOnlyList<TimeSpan>?> IdleTimesAsync(RecordSide side, string stream, string consumerGroup)
    {
        try
        {
            var consumers = await placement.Database(side).StreamConsumerInfoAsync(stream, consumerGroup, CommandFlags.DemandMaster).ConfigureAwait(false);
            return [.. consumers.Select(c => TimeSpan.FromMilliseconds(c.IdleTimeInMilliseconds))];
        }
        catch (RedisServerException ex) when (IsNoGroup(ex) || ex.Message.Contains(NoSuchKey, StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }
    }

    // A server that refuses the read gives no idle time, so the position decides.
    private async Task<IReadOnlyList<TimeSpan>?> JudgedIdleTimesAsync(RecordSide side, string stream, string consumerGroup)
    {
        try
        {
            return await IdleTimesAsync(side, stream, consumerGroup).ConfigureAwait(false);
        }
        catch (Exception ex) when (IsReadRefused(ex))
        {
            return null;
        }
    }

    // The entry every group must have passed before the close retires the source's stream. At forward copied every node publishes on both instances and
    // takes both, so what came after it is on the destination too, and a stream that keeps growing can be retired. An event that reached the source
    // alone is covered as well: a node that reads on finds its consumer group gone with the stream, which clears its local tier. The way back stops the
    // growth instead, so null there, and also where the stream is absent or the read is refused: the groups must then reach the newest entry.
    private async Task<string?> UpToAsync(string group, StateRecord state, string stream)
    {
        var (side, drained) = DrainedSide(state);
        if (drained != DrainSides.Old)
        {
            return null;
        }

        if (_upTo.TryGetValue((group, stream, state.Id), out var known))
        {
            return known;
        }

        try
        {
            var info = await placement.Database(side).StreamInfoAsync(stream, CommandFlags.DemandMaster).ConfigureAwait(false);
            return _upTo.GetOrAdd((group, stream, state.Id), info.LastGeneratedId.ToString());
        }
        catch (Exception ex) when (IsReadRefused(ex) || (ex is RedisServerException && ex.Message.Contains(NoSuchKey, StringComparison.OrdinalIgnoreCase)))
        {
            return null;
        }
    }

    private string? KnownUpTo(string group, StateRecord state, string stream) => _upTo.GetValueOrDefault((group, stream, state.Id));

    // Whether the group still holds the retire, by the test of its script: it has not reached the newest entry it must, or an entry up to there is pending.
    private async Task<bool> HoldsRetireAsync(RecordSide side, string stream, SnapshotGroup group, string newest, string? upTo)
    {
        if (upTo is null || group.Pending == 0 || AbsentStreamGroups.Before(group.Delivered, newest))
        {
            return Holds(group, newest);
        }

        try
        {
            return (await placement.Database(side).StreamPendingMessagesAsync(stream, group.Name, 1, RedisValue.Null, StreamStart, upTo, CommandFlags.DemandMaster).ConfigureAwait(false)).Length > 0;
        }
        catch (Exception ex) when (IsReadRefused(ex))
        {
            return true;
        }
    }

    // The alert text, and the names of all groups that hold the stream, which is null when they could not be read.
    private async Task<(string Detail, string? Holding)> WaitingDetailAsync(string group, StateRecord state, string stream)
    {
        try
        {
            var (side, _) = DrainedSide(state);
            var snapshot = await SnapshotAsync(side, stream, KnownUpTo(group, state, stream)).ConfigureAwait(false);
            var live = Live(state, stream, snapshot).ToList();
            var found = await HoldingAsync(group, state, stream, snapshot, live.Contains).ConfigureAwait(false);
            var holding = found.OrderBy(g => g.Name, StringComparer.Ordinal).ToList();
            var names = string.Join(GroupSeparator, holding.Select(g => g.Name));
            if (holding.Count == 0)
            {
                return live.Count == 0 && snapshot.Length > 0
                    ? ($"{stream} held by no consumer group: only a discard removes its entries", NoGroupLeft)
                    : (stream, names);
            }

            var lags = (await GroupsAsync(side, stream).ConfigureAwait(false)).ToDictionary(g => g.Name, g => g.Lag, StringComparer.Ordinal);
            return ($"{stream} held by {string.Join(", ", holding.Take(NamedInAlert).Select(g => lags.GetValueOrDefault(g.Name) is { } lag
                ? string.Create(CultureInfo.InvariantCulture, $"{g.Name} (pending {g.Pending}, lag {lag})")
                : string.Create(CultureInfo.InvariantCulture, $"{g.Name} (pending {g.Pending})")))}", names);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return (stream, null);
        }
    }

    private async Task<List<(string Group, string Position)>> AbandonedAsync(StateRecord state, string stream)
    {
        if (Approved(state, stream).Count == 0)
        {
            return [];
        }

        var (side, _) = DrainedSide(state);
        return Abandoned(state, stream, await GroupsAsync(side, stream).ConfigureAwait(false));
    }

    // The length, the last entry id and the newest one left up to upTo (empty for none), and each group's name, pending count and last-delivered id, read
    // in one script. A reply of another shape is a failed read, never an empty stream.
    private async Task<StreamSnapshot> SnapshotAsync(RecordSide side, string stream, string? upTo = null)
    {
        var reply = await placement.Database(side).ScriptEvaluateAsync(MoveScripts.StreamSnapshotScript, [stream], [upTo ?? string.Empty], CommandFlags.DemandMaster).ConfigureAwait(false);
        if ((RedisResult[]?)reply is not [var length, var last, var newest, var rest] || (RedisResult[]?)rest is not { } flat || flat.Length % 3 != 0)
        {
            throw new RedisException(BadSnapshot);
        }

        var groups = new List<SnapshotGroup>(flat.Length / 3);
        for (var n = 0; n < flat.Length; n += 3)
        {
            groups.Add(new SnapshotGroup(flat[n].ToString(), (long)flat[n + 1], flat[n + 2].ToString()));
        }

        return new StreamSnapshot((long)length, last.ToString(), newest.ToString(), groups);
    }

    private async Task<StreamGroupInfo[]> GroupsAsync(RecordSide side, string stream)
    {
        try
        {
            return await placement.Database(side).StreamGroupInfoAsync(stream, CommandFlags.DemandMaster).ConfigureAwait(false);
        }
        catch (RedisServerException ex) when (ex.Message.Contains(NoSuchKey, StringComparison.OrdinalIgnoreCase))
        {
            return [];
        }
    }

    // A group that is gone counts as live, so it cannot be abandoned.
    private async Task<bool> HasLiveConsumerAsync(RecordSide side, string stream, string consumerGroup) =>
        await IdleTimesAsync(side, stream, consumerGroup).ConfigureAwait(false) is not { } idle || idle.Any(since => since < _abandonIdle);

    private async Task<StreamRetireOutcome> OutcomeAsync(long code, string group, StateRecord state, string stream, Retired retired)
    {
        switch (code)
        {
            case 1:
            case MoveScripts.StreamAbsent:
                _waiting.TryRemove((group, stream, state.Id), out _);
                if (code == 1 && retired.Discarded)
                {
                    KeyMoveTelemetry.CountExceptionOperation(group, ApprovalKinds.StreamDrainDiscard);
                    report?.Invoke(DrainDiscardedAlert, stream);
                }

                return await MarkAsync(group, state, stream, retired).ConfigureAwait(false);
            case MoveScripts.StreamNotDrained:
                if (NoteWaiting(group, stream, state.Id) is { } waiting)
                {
                    var (detail, holding) = await WaitingDetailAsync(group, state, stream).ConfigureAwait(false);
                    if (waiting.Tells(holding))
                    {
                        report?.Invoke(DrainPendingAlert, detail);
                    }
                }

                return StreamRetireOutcome.NotDrained;
            case MoveScripts.DrainCountChanged:
                return StreamRetireOutcome.DiscardVoid;
            case MoveScripts.DrainSideMismatch:
                report?.Invoke(SideMismatchAlert, stream);
                return StreamRetireOutcome.SideMismatch;
            case MoveScripts.DrainNotDurable:
                return StreamRetireOutcome.NotDurable;
            default:
                return StreamRetireOutcome.StateMoved;
        }
    }

    private async Task<StreamRetireOutcome> MarkAsync(string group, StateRecord state, string stream, Retired retired)
    {
        var scripts = placement.WitnessScripts(RecordSide.Dst);
        var moveId = retired.MoveId.ToString(CultureInfo.InvariantCulture);
        var code = await scripts.DrainMarkAsync(placement.State(group).Key, state.Id, moveId, state.Direction, stream, retired.Side, retired.Skipped, cleanup: false, DiscardField(stream)).ConfigureAwait(false);
        if (code == MoveScripts.DrainBadArgument)
        {
            throw new InvalidOperationException(BadMark);
        }

        if (code != 1 && code != 2)
        {
            return StreamRetireOutcome.StateMoved;
        }

        return StreamRetireOutcome.Retired;
    }

    private async Task<ApproveResult> StoreAsync(string group, StateRecord state, string field, string kind, string evidence, string confirm, string operatorId, CancellationToken cancellationToken)
    {
        var approval = new Approval(kind, state.Identity, evidence, operatorId, confirm);
        var code = await placement.WitnessScripts(RecordSide.Dst).FieldsAsync(placement.State(group).Key, state.Id, [(field, approval.Encode())], []).WaitAsync(cancellationToken).ConfigureAwait(false);
        return code switch
        {
            MoveScripts.Written => ApproveResult.Stored,
            MoveScripts.IdentityMismatch => ApproveResult.StateMoved,
            _ => ApproveResult.NoState,
        };
    }

    private void PruneWaiting(string group, string stream, string stateId)
    {
        foreach (var key in _waiting.Keys.Where(k => k.Group == group && k.Stream == stream && k.StateId != stateId))
        {
            _waiting.TryRemove(key, out _);
        }

        foreach (var key in _upTo.Keys.Where(k => k.Group == group && k.Stream == stream && k.StateId != stateId))
        {
            _upTo.TryRemove(key, out _);
        }
    }

    private void ForgetWaiting(string group)
    {
        foreach (var key in _waiting.Keys.Where(k => k.Group == group))
        {
            _waiting.TryRemove(key, out _);
        }

        foreach (var key in _upTo.Keys.Where(k => k.Group == group))
        {
            _upTo.TryRemove(key, out _);
        }
    }

    // The wait, once it has lasted long enough to alert and the groups were not read for an alert within the interval of the driver's alerts.
    private Waiting? NoteWaiting(string group, string stream, string stateId)
    {
        var waiting = _waiting.GetOrAdd((group, stream, stateId), _ => new Waiting(time.GetTimestamp()));
        if (time.GetElapsedTime(waiting.Since) < _pendingAlert || (waiting.Read is { } read && time.GetElapsedTime(read) < StageDriver.DirectAlertEvery))
        {
            return null;
        }

        waiting.Read = time.GetTimestamp();
        return waiting;
    }

    private readonly record struct SnapshotGroup(string Name, long Pending, string Delivered);

    private readonly record struct StreamSnapshot(long Length, string Last, string Newest, List<SnapshotGroup> Groups);

    private sealed record Retired(string Side, int Skipped, bool Discarded, long MoveId);

    private sealed class Waiting(long since)
    {
        private bool _told;
        private string? _holding;

        public long Since { get; } = since;

        public long? Read { get; set; }

        /// <summary>Whether to alert: the first time, and then when other groups hold the stream.</summary>
        public bool Tells(string? holding)
        {
            if (_told && (holding is null || holding == _holding))
            {
                return false;
            }

            (_told, _holding) = (true, holding);
            return true;
        }
    }
}
