using System.Net;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The barrier on the master that holds one owner key: it sends the writes and proves on the server that its WAIT ran on the connection that carried them.
/// With a mark, its id stands for the replication id, and nothing is asked in a transaction.</summary>
internal sealed partial class ServerBarrier(IDatabase database, RedisKey owner, TimeProvider clock, Func<Task<ReplicaRule>> rule, RedisKey? mark = null)
{
    private const string ClientCommand = "CLIENT";
    private const string InfoCommand = "INFO";
    private const double TimeoutShare = 0.8;
    private const CommandFlags Master = CommandFlags.DemandMaster;

    // A bound write goes only to the master the client resolved: following a redirect could land it on a node its WAIT never asks.
    private const CommandFlags Pinned = CommandFlags.DemandMaster | CommandFlags.NoRedirect;
    private static readonly TimeSpan FallbackAsyncTimeout = TimeSpan.FromSeconds(5);

    private readonly Lock _proofLock = new();
    private readonly MarkProof? _marked = mark is { } key ? new MarkProof(database, key) : null;
    private long _failedAt = long.MinValue;
    private int _sawReplicas;
    private TimeSpan? _timeout;
    private Exception? _lastError;

    public ServerBarrier(IDatabase database, RedisKey owner, TimeProvider clock, bool replicaFree, RedisKey? mark = null)
        : this(database, owner, clock, Fixed(replicaFree ? ReplicaRule.ListedOrNone : ReplicaRule.Listed), mark)
    {
    }

    /// <summary>The WAIT timeout; by default 80% of the connection's async timeout, so WAIT returns before the client gives up on it.</summary>
    public TimeSpan Timeout
    {
        get => _timeout ?? DerivedTimeout(database.Multiplexer);
        init => _timeout = value;
    }

    /// <summary>The error of the last write the barrier did not repeat: a queued command that failed at run time after EXEC succeeded, an EXEC whose reply never arrived, or an unbound write that failed; null when none.</summary>
    public Exception? LastError => Volatile.Read(ref _lastError);

    /// <summary>The proof of the connection the last confirmed write ran on; null when the last write was not confirmed or was written unproven.</summary>
    public ConnectionProof? LastProof
    {
        get
        {
            lock (_proofLock)
            {
                return field;
            }
        }

        private set;
    }

    /// <summary>Whether, on a primary of the last run, every attempt ended with WAIT answering 0 or refused on a connection still bound to it.</summary>
    public bool LastWaitFailed { get; private set; }

    /// <summary>The connection proof of the write whose WAIT <see cref="LastWaitFailed"/> reports, which names the server that gave that answer.</summary>
    public ConnectionProof? FailedWaitProof { get; private set; }

    public bool CanProveWrites { get; } = AllowsAdmin(database.Multiplexer);

    public int Retries { get; init; } = 3;

    public TimeSpan Episode { get; init; } = TimeSpan.FromMinutes(10);

    /// <summary>Told of each WAIT that no replica answered; a run goes on without one when it says so. Null keeps the rule of the run to its end.</summary>
    public ReplicaAbsence? Absence { get; init; }

    /// <summary>The rule a run started now would follow.</summary>
    public Task<ReplicaRule> RuleAsync() => rule();

    /// <summary>Runs the writes in a transaction on the owner's master and returns once WAIT proves them on a replica, or the retries are spent.</summary>
    public Task<BarrierOutcome> WriteAndWaitAsync(Action<ITransaction> queueWrites, bool wayBack, PromotionNodeList? nodeList = null) =>
        WriteAndWaitAsync(new KeyedWrite(owner, queueWrites), wayBack, nodeList);

    public Task<BarrierOutcome> WriteAndWaitAsync(KeyedWrite write, bool wayBack, PromotionNodeList? nodeList = null) =>
        RunAsync([write], owner, wayBack, new Tally(), nodeList: nodeList);

    public async Task<DateTimeOffset?> ReadOwnerTimeAsync(CancellationToken cancellationToken)
    {
        if (await database.IdentifyEndpointAsync(owner, Master).WaitAsync(cancellationToken).ConfigureAwait(false) is not { } endpoint)
        {
            return null;
        }

        var time = await database.Multiplexer.GetServer(endpoint).TimeAsync(Pinned).WaitAsync(cancellationToken).ConfigureAwait(false);
        return new DateTimeOffset(DateTime.SpecifyKind(time, DateTimeKind.Utc));
    }

    // The state key always has a group hash tag. WATCH checks expiration of this same-slot key at EXEC.
    public Task<bool> SetWriteDeadlineAsync(RedisKey key, long deadline) =>
        database.StringSetAsync(key, "1", new Expiration(DateTimeOffset.FromUnixTimeMilliseconds(deadline).UtcDateTime), ValueCondition.NotExists, Pinned);

    public Task<bool> ClearWriteDeadlineAsync(RedisKey key) => database.KeyDeleteAsync(key, Pinned);

    public Task<BarrierOutcome> WriteFencedAsync(Action<ITransaction> queueWrites, Func<IServer, Task<bool>> verifyOwner) =>
        WriteFencedAsync(new KeyedWrite(owner, queueWrites), verifyOwner);

    public Task<BarrierOutcome> WriteFencedAsync(KeyedWrite write, Func<IServer, Task<bool>> verifyOwner) =>
        RunAsync([write], owner, wayBack: false, new Tally(), verifyOwner);

    /// <summary>Runs several transactions on the owner's master, each carrying keys of one slot, and returns once one WAIT proves all of them on a replica, or the retries are spent.</summary>
    public Task<BarrierOutcome> WriteManyAndWaitAsync(IReadOnlyList<Action<ITransaction>> writes, bool wayBack)
    {
        ArgumentNullException.ThrowIfNull(writes);
        if (writes.Count == 0)
        {
            throw new ArgumentException("At least one transaction is needed.", nameof(writes));
        }

        return RunAsync([.. writes.Select(queueWrites => new KeyedWrite(owner, queueWrites))], owner, wayBack, new Tally());
    }

    /// <summary>Runs several transactions, each carrying keys of one slot, and returns once every master that holds them proved its part on a replica, or the retries are spent.</summary>
    public async Task<BarrierOutcome> WriteManyByKeyAndWaitAsync(IReadOnlyList<KeyedWrite> writes, bool wayBack)
    {
        ArgumentNullException.ThrowIfNull(writes);
        if (writes.Count == 0)
        {
            throw new ArgumentException("At least one transaction is needed.", nameof(writes));
        }

        if (await BeginRunAsync().ConfigureAwait(false) is not { } read)
        {
            SetProof(null);
            return BarrierOutcome.NotConfirmed;
        }

        var parts = await GroupWritesAsync(writes).ConfigureAwait(false);
        var outcomes = new List<BarrierOutcome>(parts.Count);
        var tallies = new List<Tally>(parts.Count);
        var waitFailed = false;
        foreach (var (_, key, part) in parts)
        {
            var tally = new Tally();
            tallies.Add(tally);
            try
            {
                outcomes.Add(await RunUnderAsync(read, part, key, wayBack, tally).ConfigureAwait(false));
                waitFailed |= LastWaitFailed;
            }
            catch (Exception ex) when (tallies.Exists(static t => t.Committed))
            {
                // A part threw after a part committed: the batch is partly applied, and a repeat would replay the committed part. Cancellation still surfaces.
                Remember(new InvalidOperationException($"The keyed batch was partly applied: {tallies.Count(static t => t.Committed)} of {parts.Count} masters committed their part and the others did not, or may not have."));
                if (ex is OperationCanceledException)
                {
                    throw;
                }

                LastWaitFailed |= waitFailed;
                return BarrierOutcome.NotConfirmed;
            }
        }

        LastWaitFailed = waitFailed;
        return FinishKeyedBatch(tallies, outcomes, parts.Any(static p => p.Endpoint is null));
    }

    /// <summary>Whether a failed EXEC certainly sent nothing that applied: a queue-time abort, a redirect, or a connection error before the command was sent.</summary>
    internal static bool NotSent(Exception ex) => ex switch
    {
        RedisConnectionException connection => connection.CommandStatus == CommandStatus.WaitingToBeSent
            || connection.Message.Contains("No connection is active/available", StringComparison.OrdinalIgnoreCase),
        RedisServerException server => server.Message.StartsWith("EXECABORT", StringComparison.Ordinal)
            || server.Message.StartsWith("MOVED", StringComparison.Ordinal)
            || server.Message.StartsWith("ASK", StringComparison.Ordinal),
        _ => false,
    };

    internal static bool Denies(Exception ex) =>
        ex is RedisServerException
        && (ex.Message.Contains("NOPERM", StringComparison.OrdinalIgnoreCase)
            || ex.Message.Contains("unknown command", StringComparison.OrdinalIgnoreCase)
            || ex.Message.Contains("ACL failure", StringComparison.OrdinalIgnoreCase));

    internal Task<bool> CanGuardActivationAsync(CancellationToken cancellationToken, MarkGuard? guard = null) => CanProveWrites
        ? MoveScripts.CanGuardActivationAsync(database, owner, cancellationToken, guard)
        : Task.FromResult(false);

    private static async Task<(bool[] Committed, Exception? Failure, Exception? Error)> ObserveWritesAsync(List<Sent> sent, Tally tally, Exception? failure)
    {
        var committed = new bool[sent.Count];
        Exception? uncertain = null;
        for (var i = 0; i < sent.Count; i++)
        {
            try
            {
                committed[i] = await sent[i].Exec.ConfigureAwait(false);
                tally.Committed |= committed[i];
            }
            catch (Exception ex) when (Transient(ex) && !NotSent(ex))
            {
                // The reply of EXEC never arrived: the writes may have applied, so they are never replayed.
                uncertain ??= ex;
            }
            catch (Exception ex)
            {
                failure ??= ex;
            }
        }

        Exception? error = uncertain;
        for (var i = 0; i < sent.Count; i++)
        {
            if (await SettleAsync(sent[i].Recorder.Queued(), committed[i]).ConfigureAwait(false) is { } queued)
            {
                error ??= queued;
            }
        }

        return (committed, failure, error);
    }

    private static bool CoversTargets(Role.Master master, IReadOnlyList<System.Net.DnsEndPoint> targets, long offset = 0)
    {
        var acknowledged = master.Replicas.Where(replica => replica.ReplicationOffset >= offset)
            .Select(replica => new System.Net.DnsEndPoint(replica.Ip, replica.Port)).ToHashSet();
        return targets.Distinct().Count() == targets.Count && targets.All(acknowledged.Contains);
    }

    // A registered replica that was promoted is the primary itself, so it is not among its own replicas.
    private static PromotionNodeList Eligible(PromotionNodeList nodeList, EndPoint primary)
    {
        if (nodeList.Targets is not { Count: > 0 } targets || !targets.Any(target => SameAddress(target, primary)))
        {
            return nodeList;
        }

        // No list left is not the same as a list registered empty.
        System.Net.DnsEndPoint[] left = [.. targets.Where(target => !SameAddress(target, primary))];
        return new PromotionNodeList(left.Length > 0 ? left : null);
    }

    private static bool SameAddress(System.Net.DnsEndPoint target, EndPoint endpoint) => endpoint switch
    {
        System.Net.DnsEndPoint dns => dns.Port == target.Port && string.Equals(dns.Host, target.Host, StringComparison.OrdinalIgnoreCase),
        System.Net.IPEndPoint ip => ip.Port == target.Port && System.Net.IPAddress.TryParse(target.Host, out var address) && address.Equals(ip.Address),
        _ => false,
    };

    private static async Task<Proven?> ReadWriteProofAsync(List<Sent> sent)
    {
        Proven? first = null;
        var master = true;
        foreach (var one in sent)
        {
            if (await one.ProofAsync().ConfigureAwait(false) is not { } proven || (first is { } head && proven.Proof != head.Proof))
            {
                return null;
            }

            first ??= proven;
            master &= proven.IsMaster;
        }

        return first is { } sole ? sole with { IsMaster = master } : null;
    }

    private static InvalidOperationException PartlyApplied(int applied, int count) =>
        new($"The batch was partly applied: {applied} of {count} transactions committed and the others did not, or may not have.");

    /// <summary>The proof from the replies of <c>CLIENT ID</c> and <c>INFO</c>, and whether INFO says <c>role:master</c>; null when INFO lacks the run id or the replication id. A failed reply throws.</summary>
    private static async Task<Proven?> ProofOfAsync(Task<RedisResult> clientId, Task<RedisResult> info)
    {
        var text = (string?)await info.ConfigureAwait(false);
        return ConnectionProof.InfoField(text, "run_id:") is { } runId && ConnectionProof.InfoField(text, "master_replid:") is { } replicationId
            ? new Proven(new ConnectionProof((long)await clientId.ConfigureAwait(false), runId, replicationId), ConnectionProof.InfoField(text, "role:") == "master")
            : null;
    }

    private static Func<Task<Proven?>> QueueProof(ITransaction transaction)
    {
        var clientId = transaction.ExecuteAsync(ClientCommand, "ID");
        var info = transaction.ExecuteAsync(InfoCommand);
        return () => ProofOfAsync(clientId, info);
    }

    private static bool Transient(Exception ex) => ex is RedisException or RedisTimeoutException;

    private static Func<Task<ReplicaRule>> Fixed(ReplicaRule rule)
    {
        var read = Task.FromResult(rule);
        return () => read;
    }

    /// <summary>Whether the connection allows the admin commands INFO needs; false when its configuration cannot be read.</summary>
    private static bool AllowsAdmin(IConnectionMultiplexer multiplexer)
    {
        try
        {
            return ConfigurationOptions.Parse(multiplexer.Configuration).AllowAdmin;
        }
        catch (ArgumentException)
        {
            return false;
        }
    }

    /// <summary>The 80% of a connection's async timeout, from its configuration; 80% of 5 s when it cannot be read.</summary>
    private static TimeSpan DerivedTimeout(IConnectionMultiplexer multiplexer)
    {
        var asyncTimeout = FallbackAsyncTimeout;
        try
        {
            asyncTimeout = TimeSpan.FromMilliseconds(ConfigurationOptions.Parse(multiplexer.Configuration).AsyncTimeout);
        }
        catch (ArgumentException)
        {
            // An unreadable configuration keeps the default timeout of the client.
        }

        return TimeSpan.FromMilliseconds(Math.Max(1, Math.Floor(asyncTimeout.TotalMilliseconds * TimeoutShare)));
    }

    /// <summary>Awaits every queued command; the first error of one that ran, else null. A transaction whose conditions failed ran nothing, so its commands are only observed.</summary>
    private static async Task<Exception?> SettleAsync(IReadOnlyList<Task> queued, bool committed)
    {
        try
        {
            await Task.WhenAll(queued).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Inspected below: after a commit each failure counts, otherwise the commands were cancelled with the transaction.
        }

        return committed && queued.FirstOrDefault(static t => t.Status != TaskStatus.RanToCompletion) is { } failed
            ? failed.Exception?.GetBaseException() ?? new OperationCanceledException("A queued command was cancelled after the transaction committed.")
            : null;
    }

    /// <summary>Starts a run and reads its rule; null when it cannot be read, so nothing is written.</summary>
    private async Task<ReplicaRule?> BeginRunAsync()
    {
        LastWaitFailed = false;
        FailedWaitProof = null;
        try
        {
            return await rule().ConfigureAwait(false);
        }
        catch (Exception ex) when (Transient(ex))
        {
            return null;
        }
    }

    private async Task<BarrierOutcome> RunAsync(IReadOnlyList<KeyedWrite> writes, RedisKey at, bool wayBack, Tally tally, Func<IServer, Task<bool>>? verifyOwner = null, PromotionNodeList? nodeList = null)
    {
        if (await BeginRunAsync().ConfigureAwait(false) is { } read)
        {
            return await RunUnderAsync(read, writes, at, wayBack, tally, verifyOwner, nodeList).ConfigureAwait(false);
        }

        SetProof(null);
        return BarrierOutcome.NotConfirmed;
    }

    private async Task<BarrierOutcome> RunUnderAsync(ReplicaRule read, IReadOnlyList<KeyedWrite> writes, RedisKey at, bool wayBack, Tally tally, Func<IServer, Task<bool>>? verifyOwner = null, PromotionNodeList? nodeList = null)
    {
        SetProof(null);
        LastWaitFailed = false;
        FailedWaitProof = null;
        var failedAt = Interlocked.Read(ref _failedAt);
        if (wayBack && failedAt != long.MinValue && clock.GetElapsedTime(failedAt) < Episode)
        {
            await WriteOnceAsync(writes, tally).ConfigureAwait(false);
            return BarrierOutcome.SkippedAfterRecentFailure;
        }

        if (!CanProveWrites && verifyOwner is not null)
        {
            return BarrierOutcome.OwnerChanged;
        }

        if (!CanProveWrites)
        {
            await WriteOnceAsync(writes, tally).ConfigureAwait(false);
            Interlocked.Exchange(ref _failedAt, clock.GetTimestamp());
            return BarrierOutcome.NotConfirmed;
        }

        var attempt = 0;
        var waitFailed = true;
        while (true)
        {
            var began = Absence?.Begin();
            var result = await AttemptAsync(read, writes, at, tally, verifyOwner, nodeList).ConfigureAwait(false);
            waitFailed &= LastWaitFailed;
            if (result is { } outcome)
            {
                Settle(outcome, tally);
                return outcome;
            }

            if (await GoesOnWithoutReplicaAsync(read, began, tally).ConfigureAwait(false))
            {
                // Not one of the attempts: the write is sent once more, with no WAIT.
                read = ReplicaRule.Unconfirmed;
                continue;
            }

            if (attempt >= Retries)
            {
                LastWaitFailed = waitFailed;
                Interlocked.Exchange(ref _failedAt, clock.GetTimestamp());
                return BarrierOutcome.NotConfirmed;
            }

            attempt++;
        }
    }

    // The tally stands for the run.
    private void Settle(BarrierOutcome outcome, Tally tally)
    {
        if (outcome == BarrierOutcome.NotConfirmed)
        {
            Interlocked.Exchange(ref _failedAt, clock.GetTimestamp());
        }
        else if (outcome == BarrierOutcome.Confirmed)
        {
            Absence?.Answered(tally);
        }
    }

    // An attempt that ended with an error says nothing about the replicas, so each one tells its own start.
    private async Task<bool> GoesOnWithoutReplicaAsync(ReplicaRule read, ReplicaProofStart? began, Tally tally) =>
        LastWaitFailed && read != ReplicaRule.Unconfirmed && Absence is { } absence && began is { } start &&
        await absence.UnansweredAsync(start, tally, CancellationToken.None).ConfigureAwait(false);

    /// <summary>The writes in their transactions with no proof and no WAIT, for a connection that cannot prove one or a master that failed within the episode.</summary>
    private async Task WriteOnceAsync(IReadOnlyList<KeyedWrite> writes, Tally tally)
    {
        var applied = 0;
        try
        {
            foreach (var write in writes)
            {
                try
                {
                    await write.PrepareAsync().ConfigureAwait(false);
                    var real = database.CreateTransaction();
                    write.Queue(TransactionRecorder.Wrap(real, out var recorder));
                    var committed = await real.ExecuteAsync(Master).ConfigureAwait(false);
                    tally.Committed |= committed;
                    applied += committed ? 1 : 0;
                    Remember(await SettleAsync(recorder.Queued(), committed).ConfigureAwait(false));
                }
                catch (Exception ex) when (Transient(ex))
                {
                    Remember(ex);
                }
            }
        }
        catch (Exception ex) when (applied > 0 && ex is not OperationCanceledException)
        {
            // A transaction threw after another committed: the rest are not sent, and the set is partly applied (below), never thrown. Cancellation still surfaces.
        }
        finally
        {
            if (applied > 0 && applied < writes.Count)
            {
                // One transaction committed while another had a condition fail, failed or was never sent: the set is partly applied and must never be sent again.
                Remember(PartlyApplied(applied, writes.Count));
            }
        }
    }

    private void SetProof(ConnectionProof? proof)
    {
        lock (_proofLock)
        {
            LastProof = proof;
        }
    }

    private void Remember(Exception? error)
    {
        if (error is not null)
        {
            Volatile.Write(ref _lastError, error);
        }
    }

    private async Task<BarrierOutcome?> AttemptAsync(ReplicaRule read, IReadOnlyList<KeyedWrite> writes, RedisKey at, Tally tally, Func<IServer, Task<bool>>? verifyOwner, PromotionNodeList? nodeList)
    {
        LastWaitFailed = false;
        FailedWaitProof = null;
        try
        {
            if (await ResolveAsync(at).ConfigureAwait(false) is not { } target)
            {
                return null;
            }

            if (verifyOwner is not null && !await verifyOwner(target.Server).ConfigureAwait(false))
            {
                return BarrierOutcome.OwnerChanged;
            }

            if (nodeList is { } registered && !MatchesNodeList(read, target.MasterRole, Eligible(registered, target.Server.EndPoint)))
            {
                return BarrierOutcome.ReplicaNodeListMismatch;
            }

            var (sent, error) = await WriteAsync(target, writes, tally).ConfigureAwait(false);
            if (error is not null)
            {
                // A queued command failed after EXEC succeeded, or the reply of EXEC was lost: the writes may have applied, never replayed.
                Remember(error);
                return BarrierOutcome.NotConfirmed;
            }

            if (sent is not { } proven)
            {
                return null;
            }

            var endpoint = await database.IdentifyEndpointAsync(at, Master).ConfigureAwait(false);
            var confirmed = Equals(endpoint, target.Server.EndPoint) ? await ConfirmAsync(read, target, proven, nodeList).ConfigureAwait(false) : null;
            if (confirmed is BarrierOutcome.Confirmed or BarrierOutcome.NoReplica)
            {
                SetProof(proven.Proof);
            }

            return confirmed;
        }
        catch (Exception ex) when (Transient(ex))
        {
            return null;
        }
    }

    /// <summary>The owner's master and its replica count; null when it cannot be resolved or is not a master. The count is null when ROLE is denied.</summary>
    private async Task<Target?> ResolveAsync(RedisKey at)
    {
        var endpoint = await database.IdentifyEndpointAsync(at, Master).ConfigureAwait(false);
        if (endpoint is null)
        {
            return null;
        }

        var server = database.Multiplexer.GetServer(endpoint);
        try
        {
            return await server.RoleAsync().ConfigureAwait(false) is Role.Master master ? new Target(server, master) : null;
        }
        catch (Exception ex) when (Denies(ex))
        {
            // ROLE denied: the replicas are unknown, and WAIT alone decides.
            return new Target(server, null);
        }
    }

    private BarrierOutcome FinishKeyedBatch(List<Tally> tallies, List<BarrierOutcome> outcomes, bool ownerUnknown)
    {
        var applied = tallies.Count(static t => t.Committed);
        if (applied > 0 && applied < tallies.Count)
        {
            // One master committed its part while another committed nothing, or may not have: the batch is partly applied, and a repeat would replay the committed part.
            Remember(new InvalidOperationException($"The keyed batch was partly applied: {applied} of {tallies.Count} masters committed their part and the others did not."));
            return BarrierOutcome.NotConfirmed;
        }

        if (outcomes.Contains(BarrierOutcome.NotConfirmed) || ownerUnknown)
        {
            return BarrierOutcome.NotConfirmed;
        }

        if (outcomes.Contains(BarrierOutcome.SkippedAfterRecentFailure))
        {
            return BarrierOutcome.SkippedAfterRecentFailure;
        }

        return outcomes.All(static o => o == BarrierOutcome.NoReplica) ? BarrierOutcome.NoReplica : BarrierOutcome.Confirmed;
    }

    private async Task<List<(EndPoint? Endpoint, RedisKey Key, List<KeyedWrite> Writes)>> GroupWritesAsync(IReadOnlyList<KeyedWrite> writes)
    {
        var parts = new List<(EndPoint? Endpoint, RedisKey Key, List<KeyedWrite> Writes)>();
        foreach (var write in writes)
        {
            EndPoint? endpoint = null;
            try
            {
                endpoint = await database.IdentifyEndpointAsync(write.Key, Master).ConfigureAwait(false);
            }
            catch (Exception ex) when (Transient(ex))
            {
                // Unresolved: its part never confirms.
            }

            var index = parts.FindIndex(p => Equals(p.Endpoint, endpoint));
            if (index < 0)
            {
                parts.Add((endpoint, write.Key, [write]));
            }
            else
            {
                parts[index].Writes.Add(write);
            }
        }

        return parts;
    }

    /// <summary>The proof of the connection the writes ran on, null when a transaction did not commit or ran elsewhere; or the first error of a queued write that ran, of an EXEC that may have applied, or of a partly applied set.</summary>
    private async Task<(Proven? Proof, Exception? Error)> WriteAsync(Target target, IReadOnlyList<KeyedWrite> writes, Tally tally)
    {
        foreach (var write in writes)
        {
            await write.PrepareAsync().ConfigureAwait(false);
        }

        var (sent, failure) = DispatchWrites(writes, _marked?.Open(target.Server, target.MasterRole is null));
        var (committed, finalFailure, error) = await ObserveWritesAsync(sent, tally, failure).ConfigureAwait(false);

        if (error is not null)
        {
            return (null, error);
        }

        var applied = committed.Count(static c => c);
        if (applied > 0 && applied < writes.Count)
        {
            // One transaction committed while another failed, was refused, had a condition fail or was never started: the set is partly applied, and a repeat would be a replay.
            return (null, PartlyApplied(applied, writes.Count));
        }

        if (finalFailure is not null)
        {
            // A redirect, an abort or a send that never happened for every transaction: nothing applied, and the whole set is sent again; anything else is not ours to hide.
            return Transient(finalFailure) ? (null, null) : throw finalFailure;
        }

        if (applied == 0)
        {
            return (null, null);
        }

        return (await ReadWriteProofAsync(sent).ConfigureAwait(false), null);
    }

    private (List<Sent> Sent, Exception? Failure) DispatchWrites(IReadOnlyList<KeyedWrite> writes, MarkProof.Opened? opened)
    {
        var sent = new List<Sent>(writes.Count);
        Exception? failure = null;
        foreach (var write in writes)
        {
            try
            {
                var real = database.CreateTransaction();
                var proof = opened is null ? QueueProof(real) : opened.Queue(real, write.Key);
                write.Queue(TransactionRecorder.Wrap(real, out var recorder));
                sent.Add(new Sent(proof, recorder, real.ExecuteAsync(Pinned)));
            }
            catch (Exception ex)
            {
                // A synchronous throw while building or sending: this transaction never executed, and the rest are not started. The started ones are settled below
                // before anything is decided, since one of them may have committed or lost its reply.
                failure = ex;
                break;
            }
        }

        return (sent, failure);
    }

    // INFO proves the master role when ROLE is denied.
    private async Task<bool> StillBoundAsync(Target target, Proven sent, Func<Role.Master, bool>? checkRole = null)
    {
        var server = target.Server;
        if (_marked is not null && !await _marked.CanCloseAsync().ConfigureAwait(false))
        {
            return false;
        }

        // ROLE goes out behind the proof on the same connection, so it is still the last answer.
        var closing = _marked is null
            ? ProofOfAsync(server.ExecuteAsync(ClientCommand, "ID"), server.ExecuteAsync(InfoCommand))
            : _marked.CloseAsync(server, sent.Proof, target.MasterRole is null);
        var role = target.MasterRole is null ? null : server.RoleAsync();
        role?.Forget();
        if (await closing.ConfigureAwait(false) is not { } bound || bound.Proof != sent.Proof)
        {
            return false;
        }

        return role is null ? bound.IsMaster : await role.ConfigureAwait(false) is Role.Master master && (checkRole is null || checkRole(master));
    }

    private async Task<BarrierOutcome?> ConfirmAsync(ReplicaRule read, Target target, Proven sent, PromotionNodeList? nodeList)
    {
        if (nodeList is { } fixedNodeList)
        {
            return await ConfirmNodeListAsync(read, target, sent, Eligible(fixedNodeList, target.Server.EndPoint)).ConfigureAwait(false);
        }

        var replicas = target.MasterRole?.Replicas.Count;
        // A denied ROLE leaves INFO to say master, before the WAIT as after it.
        if (replicas is null && !sent.IsMaster)
        {
            return null;
        }

        if (replicas > 0)
        {
            Volatile.Write(ref _sawReplicas, 1);
        }

        // No WAIT here: on a server without a replica it blocks for its whole timeout on every write.
        if (read == ReplicaRule.Unconfirmed)
        {
            return await StillBoundAsync(target, sent).ConfigureAwait(false) ? BarrierOutcome.NoReplica : null;
        }

        if (replicas == 0 && read != ReplicaRule.Acknowledged)
        {
            return read == ReplicaRule.ListedOrNone && Volatile.Read(ref _sawReplicas) == 0 && await StillBoundAsync(target, sent).ConfigureAwait(false) ? BarrierOutcome.NoReplica : null;
        }

        if (await WaitForReplicasAsync(target, sent, 1).ConfigureAwait(false) < 1)
        {
            return null;
        }

        Volatile.Write(ref _sawReplicas, 1);
        return await StillBoundAsync(target, sent).ConfigureAwait(false) ? BarrierOutcome.Confirmed : null;
    }

    // A WAIT on a connection that replaced the one of the write says nothing about the write, so a 0 or a refusal counts only while still bound.
    private async Task<long> WaitForReplicasAsync(Target target, Proven sent, int replicas)
    {
        try
        {
            var acknowledged = (long)await target.Server.ExecuteAsync("WAIT", replicas, (long)Timeout.TotalMilliseconds).ConfigureAwait(false);
            LastWaitFailed = acknowledged == 0 && await StillBoundAsync(target, sent).ConfigureAwait(false);
            FailedWaitProof = LastWaitFailed ? sent.Proof : null;
            return acknowledged;
        }
        catch (Exception ex) when (Denies(ex))
        {
            LastWaitFailed = await StillBoundAsync(target, sent).ConfigureAwait(false);
            FailedWaitProof = LastWaitFailed ? sent.Proof : null;
            throw;
        }
    }

    // An empty list says the server has no replica: a side whose replicas must confirm cannot be one.
    private bool MatchesNodeList(ReplicaRule read, Role.Master? master, PromotionNodeList nodeList) => master is not null &&
        (nodeList.Targets is { Count: > 0 } targets
            ? CoversTargets(master, targets)
            : master.Replicas.Count == 0 && ((read == ReplicaRule.Unconfirmed && nodeList.Targets is not null) || (read == ReplicaRule.ListedOrNone && Volatile.Read(ref _sawReplicas) == 0)));

    private async Task<BarrierOutcome?> ConfirmNodeListAsync(ReplicaRule read, Target target, Proven sent, PromotionNodeList nodeList)
    {
        // Take the primary offset after EXEC. WAIT can count ineligible replicas, so ROLE must confirm the offset for each eligible address.
        if (await target.Server.RoleAsync().ConfigureAwait(false) is not Role.Master written || !MatchesNodeList(read, written, nodeList))
        {
            return BarrierOutcome.ReplicaNodeListMismatch;
        }

        if (nodeList.Targets is not { Count: > 0 } targets)
        {
            return await StillBoundAsync(target, sent, master => MatchesNodeList(read, master, nodeList)).ConfigureAwait(false) ? BarrierOutcome.NoReplica : null;
        }

        Volatile.Write(ref _sawReplicas, 1);
        if (await WaitForReplicasAsync(target, sent, targets.Count).ConfigureAwait(false) < targets.Count)
        {
            return null;
        }

        if (await target.Server.RoleAsync().ConfigureAwait(false) is not Role.Master acknowledged || !MatchesNodeList(read, acknowledged, nodeList))
        {
            return BarrierOutcome.ReplicaNodeListMismatch;
        }

        return CoversTargets(acknowledged, targets, written.ReplicationOffset) &&
            await StillBoundAsync(target, sent, master => CoversTargets(master, targets, written.ReplicationOffset)).ConfigureAwait(false)
            ? BarrierOutcome.Confirmed : null;
    }

    private readonly record struct Target(IServer Server, Role.Master? MasterRole);

    private sealed record Sent(Func<Task<Proven?>> ProofAsync, TransactionRecorder Recorder, Task<bool> Exec);

    /// <summary>Whether any transaction of one run certainly committed, in any attempt.</summary>
    private sealed class Tally
    {
        public bool Committed { get; set; }
    }
}
