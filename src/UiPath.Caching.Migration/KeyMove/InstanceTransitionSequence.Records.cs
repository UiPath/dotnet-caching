using System.Globalization;
using System.Net;

namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class InstanceTransitionSequence
{
    private const int ReadBatch = 512;

    /// <summary>Checks every Dst master the topology lists: each must be connected and, when replicas are expected, show them or hide them behind a confirmed WAIT.</summary>
    internal static async Task CheckMastersAsync(
        IReadOnlyList<IServer> masters, List<PreflightFailure> failures, int? expected, bool fromSettings, Func<ValueTask<bool>> confirms, CancellationToken cancellationToken)
    {
        if (masters.Count == 0)
        {
            failures.Add(new PreflightFailure(KeyMoveGateIds.DstUnreachable, "the Dst topology lists no master"));
        }

        foreach (var server in masters)
        {
            if (server.IsConnected)
            {
                await CheckMasterAsync(server, failures, expected, fromSettings, confirms, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                failures.Add(new PreflightFailure(KeyMoveGateIds.DstUnreachable, $"Dst master {server.EndPoint} is not connected. Transitions wait until it reconnects or leaves the Dst topology"));
            }
        }
    }

    internal async Task<PreflightResult> DstPreflightAsync(string group, CancellationToken cancellationToken)
    {
        var failures = new List<PreflightFailure>();
        var system = ReferenceEquals(time, TimeProvider.System);
        using var timeout = system ? null : new CancellationTokenSource(options.DstPreflightTimeout, time);
        using var bound = timeout is null ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken) : CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeout.Token);
#pragma warning disable RS0030 // The system clock's timer is the linked source's own: no second source per preflight.
        if (system)
        {
            bound.CancelAfter(options.DstPreflightTimeout);
        }
#pragma warning restore RS0030
        var database = conns.Barrier(RecordSide.Dst);
        try
        {
            var state = await database.HashGetAllAsync(placement.State(group).Key, Master).WaitAsync(bound.Token).ConfigureAwait(false);
            if (state.Length == 0)
            {
                failures.Add(new PreflightFailure(KeyMoveGateIds.DstStateMissing, "the Dst state hash is absent"));
            }

            var masters = ClusterServers.Nodes(database.Multiplexer.GetServers()).Where(static s => !s.IsReplica).ToArray();
            var destination = options.For(RecordSide.Dst);
            await CheckMastersAsync(masters, failures, destination.ExpectedReplicasPerMaster, destination.ExpectedReplicasFromSettings, ConfirmsAsync, bound.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            failures.Add(new PreflightFailure(KeyMoveGateIds.DstPreflightTimeout, $"the Dst health read took longer than {options.DstPreflightTimeout}"));
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            failures.Add(new PreflightFailure(KeyMoveGateIds.DstUnreachable, ex.Message));
        }

        return new PreflightResult(failures);

        async ValueTask<bool> ConfirmsAsync() => replicas is null || await replicas.WaitsAsync(RecordSide.Dst, bound.Token).ConfigureAwait(false);
    }

    private static async Task CheckMasterAsync(
        IServer server, List<PreflightFailure> failures, int? expected, bool fromSettings, Func<ValueTask<bool>> confirms, CancellationToken cancellationToken)
    {
        try
        {
            var role = await server.RoleAsync().WaitAsync(cancellationToken).ConfigureAwait(false);
            if (role is not Role.Master master)
            {
                failures.Add(new PreflightFailure(KeyMoveGateIds.DstNotMaster, $"{server.EndPoint} is not a master"));
            }
            else if (await PreflightChecker.JudgeReplicasAsync(server.EndPoint, master.Replicas.Count, expected, fromSettings, confirms).ConfigureAwait(false) is { } failure)
            {
                failures.Add(failure.Code == PreflightChecker.ReplicasMismatch
                    ? failure
                    : new PreflightFailure(KeyMoveGateIds.DstReplicaUnhealthy, $"{server.EndPoint} has {master.Replicas.Count} of {expected} replicas"));
            }
        }
        catch (RedisServerException ex)
        {
            // ROLE serves the replica count: without an expected count, a server that cannot answer it does not block the preflight.
            var refused = RedisUtils.IsServerRefusal(ex);
            var unverified = refused
                ? await PreflightChecker.JudgeReplicasAsync(server.EndPoint, listed: null, expected, fromSettings, confirms).ConfigureAwait(false) is not null
                : expected is not null;
            if (unverified)
            {
                var what = refused ? "was refused" : "failed";
                failures.Add(new PreflightFailure(KeyMoveGateIds.DstReplicaUnhealthy, $"ROLE {what} at {server.EndPoint}, so {expected} expected replicas could not be verified"));
            }
        }
    }

    private static TransitionResult RecordConflict() =>
        new(TransitionOutcome.IdentityConflict, Detail: "a control record holds another identity at this ep, or a higher ep");

    private static TransitionResult? VerifyOpenClaimGenerations(Episode episode, GenerationPair? before)
    {
        if (episode.ClaimGenerations is { } opened && opened != before)
        {
            episode.Blocked = "a claim generation changed after OPEN";
            return new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: episode.Blocked);
        }

        return null;
    }

    private static TransitionResult SyncConflict(Episode episode) => episode.Admission is null ? RecordConflict() : AdmissionChanged();

    private static Phase SyncedPhase(StateRecord state)
    {
        // Repair gives a missing record fresh gates. A surviving record retains its own gate state.
        var record = state.ToControlRecord([.. state.CacheIds.Select(cid => (cid, MoveScripts.NewNonce()))]);
        return new Phase(state.Ep, state.Id, NeedDurable: false, (_, key) => MoveScripts.ControlSyncOp(key, record), code => code is MoveScripts.Written or MoveScripts.AlreadyWrittenOrOlder);
    }

    private static Phase CommittedPhase(StateRecord state) =>
        new(state.Ep, state.Id, NeedDurable: true, (_, key) => MoveScripts.ControlCommitOp(key, state.Ep, state.Id), code => code == MoveScripts.Written);

    private Phase AdmittedPhase(string group, StateRecord state, RecoveryAdmission admission)
    {
        var source = ControlSlots(RecordSide.Src);
        var destination = ControlSlots(RecordSide.Dst);
        var record = state.ToControlRecord([.. state.CacheIds.Select(cid => (cid, MoveScripts.NewNonce()))]);
        return SyncedPhase(state) with { Op = Install };

        RecordOp Install(RecordSide side, RedisKey key)
        {
            var slot = (side == RecordSide.Src ? source : destination)[key];
            var held = (side == RecordSide.Src ? admission.Src : admission.Dst).GetValueOrDefault(slot) ?? RecoveryControlIdentity.Absent;
            var generation = admission.ControlGeneration(side, slot);
            return MoveScripts.ControlSyncOp(key, record with
            {
                RecoveryExpectation = held,
                RecoveryGeneration = generation,
                RecoveryReceipt = RecoveryAdmission.ControlDigest(held),
            }).Under(Guard(side, group, generation));
        }

        Dictionary<RedisKey, int> ControlSlots(RecordSide side) =>
            placement.Control(side, group).ToDictionary(control => control.Key, control => control.Slot);
    }

    // dst_preflight before a Src write: a failure stops the transition with nothing written to the Src.
    private async Task<TransitionResult?> PreflightGateAsync(string group, CancellationToken cancellationToken)
    {
        var preflight = await DstPreflightAsync(group, cancellationToken).ConfigureAwait(false);
        if (preflight.Ok)
        {
            return null;
        }

        var detail = string.Join("; ", preflight.Failures.Select(static f => $"{f.Code}: {f.Detail}"));
        report?.Invoke(KeyMoveGateIds.DstPreflight, detail);
        return new TransitionResult(TransitionOutcome.BarrierStuck, Detail: $"{KeyMoveGateIds.DstPreflight} failed, nothing was written to the Src: {detail}");
    }

    // CTLSYNC to the Dst records, the Dst health read, the Src record last; then barrier 1 on both servers.
    private Task<TransitionResult?> SyncStepAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken) =>
        SyncStepAsync(group, episode.Admission is { } admission ? AdmittedPhase(group, state, admission) : SyncedPhase(state), episode, cancellationToken);

    private async Task<TransitionResult?> SyncStepAsync(string group, Phase phase, Episode episode, CancellationToken cancellationToken)
    {
        return await SyncRecordsAsync(group, phase, episode, cancellationToken).ConfigureAwait(false)
            ?? await VerifySyncedRecordsAsync(group, phase, episode, cancellationToken).ConfigureAwait(false);
    }

    private async Task<TransitionResult?> SyncRecordsAsync(string group, Phase phase, Episode episode, CancellationToken cancellationToken)
    {
        var dst = await WriteSideAsync(RecordSide.Dst, Keys(RecordSide.Dst, group), phase, episode, cancellationToken).ConfigureAwait(false);
        if (dst.Stop is { } stopped)
        {
            return stopped;
        }

        if (dst.Conflict)
        {
            return SyncConflict(episode);
        }

        if ((dst.Unconfirmed || dst.Refused) && Ladder(episode, new RecordWrite(BarrierOutcome.NotConfirmed, RecordWrite.NoCode, null), RecordSide.Dst, "the Dst control records") is { } dstStuck)
        {
            // The Src record is not written while the Dst did not confirm: the narrowed window never opens on an unhealthy Dst.
            return dstStuck;
        }

        // From the marker on (a resume after it included) the completion never aborts: dst_preflight no longer gates the Src write.
        if (!episode.PastMarker && await PreflightGateAsync(group, cancellationToken).ConfigureAwait(false) is { } unhealthy)
        {
            return unhealthy;
        }

        var srcWrite = await WriteSideAsync(RecordSide.Src, Keys(RecordSide.Src, group), phase, episode, cancellationToken).ConfigureAwait(false);
        if (srcWrite.Stop is { } srcStopped)
        {
            return srcStopped;
        }

        if (srcWrite.Conflict)
        {
            return SyncConflict(episode);
        }

        if ((srcWrite.Unconfirmed || srcWrite.Refused) && Ladder(episode, new RecordWrite(BarrierOutcome.NotConfirmed, RecordWrite.NoCode, null), RecordSide.Src, "the Src control record") is { } srcStuck)
        {
            return srcStuck;
        }

        return null;
    }

    private async Task<TransitionResult?> VerifySyncedRecordsAsync(string group, Phase phase, Episode episode, CancellationToken cancellationToken)
    {
        for (var pass = 0; pass < 2; pass++)
        {
            var barrier = await BarrierAsync(group, phase, episode, cancellationToken).ConfigureAwait(false);
            if (barrier.Conflict)
            {
                return RecordConflict();
            }

            if (barrier.Stop is not null)
            {
                return barrier.Stop;
            }

            if (barrier.Unverified > 0)
            {
                report?.Invoke(BarrierStuckAlert, $"{barrier.Unverified} control records do not hold the target identity");
                return new TransitionResult(TransitionOutcome.BarrierStuck, Detail: "a control record does not hold the target identity");
            }

            // A reconnect or failover of either connection since the sequence began means a record write may have been lost: both servers are verified in full once more before the claim opens.
            if (!ChangedSince(episode))
            {
                break;
            }

            episode.SourceMark = views.Changes.SourceCurrent;
            episode.DestinationMark = views.Changes.DestinationCurrent;
        }

        return null;
    }

    // CTLCOMMIT to the Dst records, then the Src; barrier 2 reads dur=1 on both servers. Null on success; CommitIncomplete asks for the steps again.
    private async Task<TransitionResult?> CommitStepAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        var phase = CommittedPhase(state);
        var dst = await WriteSideAsync(RecordSide.Dst, Keys(RecordSide.Dst, group), phase, episode, cancellationToken).ConfigureAwait(false);
        if (dst.Stop is { } stopped)
        {
            return stopped;
        }

        if (dst.Conflict)
        {
            return RecordConflict();
        }

        if (dst.Refused)
        {
            return new TransitionResult(TransitionOutcome.CommitIncomplete);
        }

        var srcWrite = await WriteSideAsync(RecordSide.Src, Keys(RecordSide.Src, group), phase, episode, cancellationToken).ConfigureAwait(false);
        if (srcWrite.Stop is { } srcStopped)
        {
            return srcStopped;
        }

        if (srcWrite.Conflict)
        {
            return RecordConflict();
        }

        if (srcWrite.Refused)
        {
            return new TransitionResult(TransitionOutcome.CommitIncomplete);
        }

        if (dst.Unconfirmed || srcWrite.Unconfirmed)
        {
            NoteSkipped(episode, "barrier 2");
        }

        return await VerifyCommittedRecordsAsync(group, phase, episode, cancellationToken).ConfigureAwait(false);
    }

    // Bracket verification with generation reads to detect a failover during the read.
    private async Task<TransitionResult?> VerifyCommittedRecordsAsync(string group, Phase phase, Episode episode, CancellationToken cancellationToken, bool repair = true)
    {
        var approval = episode.AlreadyDurable ? null : episode.Approval;
        var owner = approval is not null ? await ReadDestinationOwnerAsync(group, cancellationToken).ConfigureAwait(false) : null;
        var before = await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false);
        if (approval is not null && before != approval.Generations)
        {
            return GateBlocked(episode);
        }

        if (VerifyOpenClaimGenerations(episode, before) is { } changed)
        {
            return changed;
        }

        BarrierCheck barrier;
        if (repair)
        {
            barrier = await BarrierAsync(group, phase, episode, cancellationToken).ConfigureAwait(false);
        }
        else
        {
            var read = await VerifyAsync(group, phase, cancellationToken).ConfigureAwait(false);
            barrier = new BarrierCheck(read.Conflict, read.Pending.Count, Verified: read.Verified);
        }

        if (barrier.Conflict)
        {
            return RecordConflict();
        }

        if (barrier.Stop is not null)
        {
            return barrier.Stop;
        }

        if (barrier.Unverified > 0)
        {
            return new TransitionResult(TransitionOutcome.CommitIncomplete);
        }

        var after = await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false);
        if (approval is not null && after != approval.Generations)
        {
            return GateBlocked(episode);
        }

        if (before is not { } held || after != held || !await HasSameDestinationOwnerAsync(approval, group, owner, cancellationToken).ConfigureAwait(false))
        {
            episode.Blocked = "a generation cannot be read or changed during the final verification";
            return new TransitionResult(TransitionOutcome.CommitIncomplete);
        }

        var final = new FinalVerification(barrier.Verified ?? [], held) { DestinationOwner = owner };
        if (!final.Covers(Keys(RecordSide.Src, group), Keys(RecordSide.Dst, group)))
        {
            episode.Blocked = "the final verification does not cover the records of both servers";
            return new TransitionResult(TransitionOutcome.CommitIncomplete);
        }

        episode.Final = final;
        Volatile.Write(ref _lastFinal, final);
        return null;
    }

    private async Task<bool> HasSameDestinationOwnerAsync(InstanceGateApproval? approval, string group, (EndPoint Endpoint, ServerGeneration Generation)? owner, CancellationToken cancellationToken) =>
        approval is null || (owner is not null && await ReadDestinationOwnerAsync(group, cancellationToken).ConfigureAwait(false) == owner);

    private bool ChangedSince(Episode episode) =>
        views.Changes.ChangedSince(RecordSide.Src, episode.SourceMark) || views.Changes.ChangedSince(RecordSide.Dst, episode.DestinationMark);

    private RedisKey[] Keys(RecordSide side, string group) => [.. placement.Control(side, group).Select(static r => r.Key)];

    // The records of one server, each master's records in transactions of its own with one WAIT.
    private async Task<SideWrite> WriteSideAsync(RecordSide side, RedisKey[] keys, Phase phase, Episode episode, CancellationToken cancellationToken, bool? wayBack = null)
    {
        if (keys.Length == 0)
        {
            return new SideWrite(false, false, false);
        }

        var (owners, unresolved) = await ResolveRecordOwnersAsync(side, keys).ConfigureAwait(false);
        if (await CheckLeaseAsync(episode, cancellationToken).ConfigureAwait(false) is { } stopped)
        {
            return new SideWrite(false, false, false, stopped);
        }

        if (!await AdmissionStillCurrentAsync(episode, cancellationToken).ConfigureAwait(false))
        {
            episode.RefreshAdmission = episode.PastMarker;
            return new SideWrite(false, false, false, episode.PastMarker ? new TransitionResult(TransitionOutcome.CommitIncomplete) : AdmissionChanged());
        }

        var results = await Task.WhenAll(owners.Select(WriteGroupAsync)).ConfigureAwait(false);
        if (results.Any(static result => result.Code == MoveScripts.ControlGenerationChanged))
        {
            episode.RefreshAdmission = episode.PastMarker;
            return new SideWrite(false, false, false, episode.PastMarker ? new TransitionResult(TransitionOutcome.CommitIncomplete) : AdmissionChanged());
        }

        var conflict = results.Any(static r => r.Code == MoveScripts.IdentityConflict);
        var refused = results.Any(r => r.Code != RecordWrite.NoCode && r.Code != MoveScripts.IdentityConflict && !phase.Accepts(r.Code));
        var unconfirmed = unresolved || results.Any(static r => !r.Confirmed);
        return new SideWrite(conflict, refused, unconfirmed);

        Task<RecordWrite> WriteGroupAsync((ServerRecordWriter Writer, List<RedisKey> Keys) group) =>
            group.Writer.RunControlSyncAsync(
                [.. group.Keys.Select(key => phase.Op(side, key))],
                wayBack ?? episode.WayBack,
                views.Prefix(side),
                (endpoint, ct) => conns.WatchControlAsync(side, endpoint, ct),
                cancellationToken);

    }

    private async Task<(List<(ServerRecordWriter Writer, List<RedisKey> Keys)> Groups, bool Unresolved)> ResolveRecordOwnersAsync(RecordSide side, IReadOnlyList<RedisKey> keys)
    {
        if (side == RecordSide.Src)
        {
            return ([(src, [.. keys])], false);
        }

        var byMaster = new Dictionary<EndPoint, List<RedisKey>>();
        var database = conns.Barrier(RecordSide.Dst);
        var unresolved = false;
        foreach (var key in keys)
        {
            if (await database.IdentifyEndpointAsync(key, Master).ConfigureAwait(false) is not { } endpoint)
            {
                unresolved = true;
                continue;
            }

            if (!byMaster.TryGetValue(endpoint, out var owned))
            {
                byMaster[endpoint] = owned = [];
            }

            owned.Add(key);
        }

        return ([.. byMaster.Select(m => (dstMasters(m.Key), m.Value))], unresolved);
    }

    // Barrier 1 and 2: every record of both servers is read; one that does not hold the target is sent again on its own server (Dst first, Src last), up to BarrierRetries times.
    // A repair goes through the failure policy of the phase: before the marker an unconfirmed Dst repair stops the transition and dst_preflight must pass again before a Src repair;
    // from the marker on it is wait_skipped. A master read that shows the repair never stands in for its confirmation.
    private async Task<BarrierCheck> BarrierAsync(string group, Phase phase, Episode episode, CancellationToken cancellationToken)
    {
        // Barrier 2 runs after the commit marker, so the commit phase is past it whatever the marker write reported.
        var past = phase.NeedDurable || episode.PastMarker;
        for (var round = 0; round < options.BarrierRetries; round++)
        {
            var verified = await VerifyAsync(group, phase, cancellationToken).ConfigureAwait(false);
            if (verified.Conflict)
            {
                return new BarrierCheck(true, 0);
            }

            if (verified.Pending.Count == 0)
            {
                return new BarrierCheck(false, 0, Verified: verified.Verified);
            }

            if (await RepairPendingAsync(group, phase, episode, verified.Pending, past, cancellationToken).ConfigureAwait(false) is { } stopped)
            {
                return stopped;
            }
        }

        var last = await VerifyAsync(group, phase, cancellationToken).ConfigureAwait(false);
        return new BarrierCheck(last.Conflict, last.Pending.Count, Verified: last.Verified);
    }

    private async Task<BarrierCheck?> RepairPendingAsync(
        string group, Phase phase, Episode episode, List<(RecordSide Side, RedisKey Key)> pending, bool past, CancellationToken cancellationToken)
    {
        foreach (var side in new[] { RecordSide.Dst, RecordSide.Src })
        {
            var again = pending.Where(p => p.Side == side).Select(static p => p.Key).ToArray();
            if (again.Length == 0)
            {
                continue;
            }

            if (side == RecordSide.Src && !past && await PreflightGateAsync(group, cancellationToken).ConfigureAwait(false) is { } unhealthy)
            {
                return new BarrierCheck(false, 0, unhealthy);
            }

            var repair = await WriteSideAsync(side, again, phase, episode, cancellationToken).ConfigureAwait(false);
            if (repair.Stop is { } stopped)
            {
                return new BarrierCheck(false, 0, stopped);
            }

            if (repair.Conflict)
            {
                return new BarrierCheck(true, 0);
            }

            if ((repair.Unconfirmed || repair.Refused) && RepairFailure(side, episode, past) is { } stuck)
            {
                return new BarrierCheck(false, 0, stuck);
            }
        }

        return null;
    }

    private TransitionResult? RepairFailure(RecordSide side, Episode episode, bool past)
    {
        var detail = $"the repair of a {side} control record";
        if (past)
        {
            NoteSkipped(episode, detail);
            return null;
        }

        return Ladder(episode, new RecordWrite(BarrierOutcome.NotConfirmed, RecordWrite.NoCode, null), side, detail);
    }

    private async Task<Verification> VerifyAsync(string group, Phase phase, CancellationToken cancellationToken)
    {
        var pending = new List<(RecordSide Side, RedisKey Key)>();
        var verified = new List<(RecordSide Side, RedisKey Key)>();
        foreach (var side in new[] { RecordSide.Dst, RecordSide.Src })
        {
            var keys = Keys(side, group);
            var read = await ReadFieldsAsync(side, keys, [StateFields.Ep, StateFields.Id, StateFields.Durable], cancellationToken).ConfigureAwait(false);
            for (var i = 0; i < keys.Length; i++)
            {
                if (read is null)
                {
                    pending.Add((side, keys[i]));
                    continue;
                }

                var held = read[i];
                if (held[0].IsNull || !long.TryParse(held[0].ToString(), NumberStyles.None, CultureInfo.InvariantCulture, out var ep) || ep < phase.TargetEp)
                {
                    pending.Add((side, keys[i]));
                }
                else if (ep > phase.TargetEp || held[1] != phase.TargetId)
                {
                    return new Verification(pending, [], true);
                }
                else if (phase.NeedDurable && held[2] != "1")
                {
                    pending.Add((side, keys[i]));
                }
                else
                {
                    verified.Add((side, keys[i]));
                }
            }
        }

        return new Verification(pending, verified, false);
    }

    private async Task<bool?> AnyCommittedAsync(string group, long ep, CancellationToken cancellationToken, string? id = null, bool abandoning = false)
    {
        var unavailable = false;
        foreach (var side in new[] { RecordSide.Dst, RecordSide.Src })
        {
            if (await ReadFieldsAsync(side, Keys(side, group), [StateFields.Ep, StateFields.Durable, StateFields.Id], cancellationToken).ConfigureAwait(false) is not { } read)
            {
                unavailable = true;
                continue;
            }

            if (read.Any(h => (h[1] == "1" && h[0] == ep && (id is null || h[2] == id)) ||
                (abandoning && !h[0].IsNull && (!h[0].TryParse(out long held) || held > ep))))
            {
                return true;
            }
        }

        return unavailable ? null : false;
    }

    // HMGET of the fields on the master of each record, pipelined in batches; null when the server cannot be read.
    private async Task<RedisValue[][]?> ReadFieldsAsync(RecordSide side, RedisKey[] keys, RedisValue[] fields, CancellationToken cancellationToken)
    {
        var database = conns.Barrier(side);
        var all = new List<RedisValue[]>(keys.Length);
        try
        {
            foreach (var chunk in keys.Chunk(ReadBatch))
            {
                var reads = chunk.Select(key => database.HashGetAsync(key, fields, Master)).ToArray();
                all.AddRange(await Task.WhenAll(reads).WaitAsync(cancellationToken).ConfigureAwait(false));
            }

            return [.. all];
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return null;
        }
    }

    private sealed record Phase(long TargetEp, string TargetId, bool NeedDurable, Func<RecordSide, RedisKey, RecordOp> Op, Func<long, bool> Accepts);

    private sealed record SideWrite(bool Conflict, bool Refused, bool Unconfirmed, TransitionResult? Stop = null);

    private sealed record BarrierCheck(bool Conflict, int Unverified, TransitionResult? Stop = null, IReadOnlyList<(RecordSide Side, RedisKey Key)>? Verified = null);

    private sealed record Verification(List<(RecordSide Side, RedisKey Key)> Pending, List<(RecordSide Side, RedisKey Key)> Verified, bool Conflict);
}
