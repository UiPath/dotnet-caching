using System.Net;

namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class ServerBarrier
{
    internal async Task<RecordWrite> WriteAdmittedControlsAsync(
        IReadOnlyList<RecordOp> ops, string prefix, Func<EndPoint, CancellationToken, Task<RecoveryWatchConnection>> openWatch, CancellationToken cancellationToken)
    {
        // A server that refuses scripts has no mark, so nothing can show that it lost no write.
        if (_marked is not null)
        {
            return Refused(MoveScripts.ControlGenerationChanged);
        }

        if (await BeginRunAsync().ConfigureAwait(false) is not { } read)
        {
            return Refused(RecordWrite.NoCode);
        }

        if (ops.Count == 1)
        {
            return await WriteAdmittedMasterAsync(read, ops, prefix, openWatch, cancellationToken).ConfigureAwait(false);
        }

        // A Src barrier can carry more than one master's slots. The admitted run id identifies
        // the primary for each slot, even when the group-level generation describes the entire cluster.
        var confirmed = Refused(RecordWrite.NoCode);
        foreach (var primary in ops.GroupBy(static op => op.AdmittedControl?.RecoveryGeneration))
        {
            confirmed = await WriteAdmittedMasterAsync(read, primary.ToArray(), prefix, openWatch, cancellationToken).ConfigureAwait(false);
            if (!confirmed.Confirmed)
            {
                return confirmed;
            }
        }

        return confirmed;
    }

    internal async Task<RecordWrite> WriteBoundPublicationAsync(
        BoundPublication publication, Func<EndPoint, CancellationToken, Task<RecoveryWatchConnection>> openWatch, CancellationToken cancellationToken)
    {
        if (_marked is not null)
        {
            return Refused(MoveScripts.DurableOwnerChanged);
        }

        if (await BeginRunAsync().ConfigureAwait(false) is not { } read)
        {
            return Refused(RecordWrite.NoCode);
        }

        try
        {
            if (await ResolveAsync(publication.State).ConfigureAwait(false) is not { } target)
            {
                return Refused(MoveScripts.DurableOwnerChanged);
            }

            await using var connection = await openWatch(target.Server.EndPoint, cancellationToken).ConfigureAwait(false);
            var server = connection.Server;
            var (code, proof) = await PublishWatchedBoundAsync(server, publication, cancellationToken).ConfigureAwait(false);
            if (proof is not { } written)
            {
                return Refused(code);
            }

            var outcome = await ConfirmAsync(read, target with { Server = server }, written, nodeList: null).ConfigureAwait(false);
            return new RecordWrite(outcome ?? BarrierOutcome.NotConfirmed, code, null, Proof: written.Proof);
        }
        catch (Exception ex) when (Transient(ex) || ex is TimeoutException)
        {
            return new RecordWrite(BarrierOutcome.NotConfirmed, RecordWrite.NoCode, ex);
        }
    }

    private static RecordWrite Refused(long code) => new(BarrierOutcome.NotConfirmed, code, null);

    private static HashEntry[] ControlEntries(RedisResult reply)
    {
        var fields = (RedisValue[]?)reply ?? [];
        var entries = new HashEntry[fields.Length / 2];
        for (var i = 0; i < entries.Length; i++)
        {
            entries[i] = new HashEntry(fields[2 * i], fields[(2 * i) + 1]);
        }

        return entries;
    }

    private static object[] HashSetArguments(string key, HashEntry[] entries)
    {
        var args = new object[1 + (2 * entries.Length)];
        args[0] = key;
        for (var i = 0; i < entries.Length; i++)
        {
            args[(2 * i) + 1] = entries[i].Name;
            args[(2 * i) + 2] = entries[i].Value;
        }

        return args;
    }

    private async Task<RecordWrite> WriteAdmittedMasterAsync(
        ReplicaRule read, IReadOnlyList<RecordOp> ops, string prefix, Func<EndPoint, CancellationToken, Task<RecoveryWatchConnection>> openWatch, CancellationToken cancellationToken)
    {
        try
        {
            if (await ResolveAsync(ops[0].Key).ConfigureAwait(false) is not { } target)
            {
                return Refused(MoveScripts.ControlGenerationChanged);
            }

            // Every op in this batch was routed to one master. WATCH, the generation read, and EXEC are
            // sent to that exact socket. A new primary cannot inherit the WATCH or receive its EXEC.
            await using var connection = await openWatch(target.Server.EndPoint, cancellationToken).ConfigureAwait(false);
            return await WriteAndConfirmAdmissionAsync(read, target with { Server = connection.Server }, ops, prefix, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (Transient(ex) || ex is TimeoutException)
        {
            return new RecordWrite(BarrierOutcome.NotConfirmed, RecordWrite.NoCode, ex);
        }
    }

    private async Task<RecordWrite> WriteAndConfirmAdmissionAsync(ReplicaRule read, Target target, IReadOnlyList<RecordOp> ops, string prefix, CancellationToken cancellationToken)
    {
        var server = target.Server;
        Proven? proof = null;
        var written = 0;
        foreach (var op in ops)
        {
            var key = op.Key.Prepend(prefix).ToString();
            var (resultCode, observed) = await InstallWatchedControlAsync(server, key, op.AdmittedControl ?? throw new InvalidOperationException("An admitted control is required."), cancellationToken).ConfigureAwait(false);
            if (observed is not { } thisProof)
            {
                return Refused(resultCode);
            }

            proof = thisProof;
            written += resultCode == MoveScripts.Written ? 1 : 0;
        }

        var code = written > 0 ? MoveScripts.Written : MoveScripts.AlreadyWrittenOrOlder;
        if (proof is { } held && Equals(await database.IdentifyEndpointAsync(ops[0].Key, Master).ConfigureAwait(false), server.EndPoint) &&
            await ConfirmAsync(read, target, held, nodeList: null).ConfigureAwait(false) is { } outcome)
        {
            return new RecordWrite(outcome, code, null, Proof: held.Proof);
        }

        return Refused(RecordWrite.NoCode);
    }

    private async Task<(long Code, Proven? Proof)> PublishWatchedBoundAsync(IServer server, BoundPublication publication, CancellationToken cancellationToken)
    {
        var state = publication.State.ToString();
        var control = publication.Control.ToString();
        object[] watched = publication.Fence is { } fence ? [state, control, fence.Key.ToString()] : [state, control];
        await SendAsync("WATCH", watched).ConfigureAwait(false);
        if (publication.Fence is { } lease && (string?)await SendAsync("GET", lease.Key.ToString()).ConfigureAwait(false) != lease.Token)
        {
            return (MoveScripts.LeaseNotHeld, null);
        }

        var held = ControlEntries(await SendAsync("HGETALL", state).ConfigureAwait(false));
        var heldControl = ControlEntries(await SendAsync("HGETALL", control).ConfigureAwait(false));
        if (!MoveScripts.MatchesBoundState(publication, held) || !MoveScripts.MatchesBoundControl(publication, heldControl))
        {
            return (MoveScripts.ExpectationFailed, null);
        }

        // The socket never reconnects or follows a redirect. A promotion cannot inherit this WATCH.
        var proof = await ProofOfAsync(SendAsync(ClientCommand, "ID"), SendAsync(InfoCommand)).ConfigureAwait(false);
        if (proof is not { IsMaster: true } pinnedPrimary || !publication.Generation.Includes(pinnedPrimary.Proof.RunId, pinnedPrimary.Proof.ReplicationId))
        {
            return (MoveScripts.DurableOwnerChanged, null);
        }

        var (set, clear) = MoveScripts.BoundDurableChanges(publication, held);
        await SendAsync("MULTI").ConfigureAwait(false);
        await SendAsync("HSET", HashSetArguments(state, set)).ConfigureAwait(false);
        await SendAsync("HDEL", [state, .. clear.Cast<object>()]).ConfigureAwait(false);
        var result = await SendAsync("EXEC").ConfigureAwait(false);
        if (result.IsNull || result.Resp2Type != ResultType.Array || (RedisResult[]?)result is not { Length: 2 } committed)
        {
            return (MoveScripts.ExpectationFailed, null);
        }

        foreach (var reply in committed)
        {
            _ = (long)reply;
        }

        return (MoveScripts.Written, pinnedPrimary);

        Task<RedisResult> SendAsync(string command, params object[] args)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return server.ExecuteAsync(database.Database, command, args, Pinned).WaitAsync(cancellationToken);
        }
    }

    private async Task<(long Code, Proven? Proof)> InstallWatchedControlAsync(IServer server, string key, ControlRecord record, CancellationToken cancellationToken)
    {
        await SendAsync("WATCH", key).ConfigureAwait(false);
        var control = ControlEntries(await SendAsync("HGETALL", key).ConfigureAwait(false));
        var (code, set, clear) = MoveScripts.AdmittedControlChanges(key, record, control);
        if (set.Length == 0)
        {
            return (code, null);
        }

        // The socket never reconnects. A process restart closes it and a demoted primary rejects writes.
        var proof = await ProofOfAsync(SendAsync(ClientCommand, "ID"), SendAsync(InfoCommand)).ConfigureAwait(false);
        if (proof is not { IsMaster: true } held || record.RecoveryGeneration?.Includes(held.Proof.RunId, held.Proof.ReplicationId) != true)
        {
            return (MoveScripts.ControlGenerationChanged, null);
        }

        await SendAsync("MULTI").ConfigureAwait(false);
        await SendAsync("HSET", HashSetArguments(key, set)).ConfigureAwait(false);
        if (clear.Length != 0)
        {
            await SendAsync("HDEL", [key, .. clear.Cast<object>()]).ConfigureAwait(false);
        }

        var result = await SendAsync("EXEC").ConfigureAwait(false);
        if (result.IsNull || (RedisResult[]?)result is not { } committed)
        {
            return (RecordWrite.NoCode, null);
        }

        // EXEC can return individual errors after applying other writes.
        foreach (var reply in committed)
        {
            _ = (long)reply;
        }

        return (code, held);

        Task<RedisResult> SendAsync(string command, params object[] args)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return server.ExecuteAsync(database.Database, command, args, Pinned).WaitAsync(cancellationToken);
        }
    }
}
