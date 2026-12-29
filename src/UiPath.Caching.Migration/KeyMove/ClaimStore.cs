namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The app's claim record on one server: the five scripts, their fallback, the WAIT after OPEN, REOPEN and REL, and the admission read; give it a connection of its own. With a mark, its id stands for the replication id.</summary>
internal sealed class ClaimStore(IDatabase db, RedisKey key, bool useScripts, Version? serverVersion, RedisKey? mark = null)
{
    /// <summary>How many times a fallback transaction is tried before the outcome is unknown (-7).</summary>
    internal const int FallbackAttempts = 5;

    private const string ClientCommand = "CLIENT";
    private const string InfoCommand = "INFO";
    private const CommandFlags Master = CommandFlags.DemandMaster;

    private const string ProbeScript = "return 1";

    // A bound write goes only to the master the client resolved: following a redirect could land it on a node its WAIT never asks.
    private const CommandFlags Pinned = CommandFlags.DemandMaster | CommandFlags.NoRedirect;

    private readonly IDatabase _db = db ?? throw new ArgumentNullException(nameof(db));
    private readonly Version? _serverVersion = serverVersion;
    private readonly MarkProof? _marked = mark is { } markKey ? new MarkProof(db, markKey) : null;
    private readonly bool _provable = ConfigurationOptions.Parse(db.Multiplexer.Configuration).AllowAdmin;
    private int _useScripts = useScripts ? 1 : 0;
    private int _sawReplicas;
    private int _proofDenied;

    public RedisKey Key { get; } = key;

    /// <summary>How many times an unconfirmed WAIT is retried by running the step again; 3 by default.</summary>
    public int BarrierRetries { get; init; } = 3;

    /// <summary>The WAIT timeout, 5 s by default; keep the connection's asyncTimeout above it, or a full-length WAIT fails as a client timeout.</summary>
    public TimeSpan BarrierTimeout { get; init; } = TimeSpan.FromSeconds(5);

    public bool UsesScripts => Volatile.Read(ref _useScripts) == 1;

    internal bool AllowScriptFallback { get; init; } = true;

    /// <summary>Admission's read: HGETALL on the master, never a replica, so a confirmed step is always visible.</summary>
    public async Task<ClaimRecord> ReadAsync()
    {
        var entries = await _db.HashGetAllAsync(Key, Master).ConfigureAwait(false);
        return ClaimRecord.From(ToPairs(entries));
    }

    public async Task<string?> ReadFieldAsync(string field, CancellationToken cancellationToken) =>
        (string?)await _db.HashGetAsync(Key, field, Master).WaitAsync(cancellationToken).ConfigureAwait(false);

    /// <summary>The master endpoint that currently owns the claim key.</summary>
    public async Task<System.Net.EndPoint?> MasterEndpointAsync(CancellationToken cancellationToken) =>
        await _db.IdentifyEndpointAsync(Key, Master).WaitAsync(cancellationToken).ConfigureAwait(false);

    public async Task<string> ReadPendRevisionAsync(CancellationToken cancellationToken) =>
        await ReadFieldAsync(ClaimGrammar.PendRevision, cancellationToken).ConfigureAwait(false) ?? ClaimGrammar.NoPointer;

    public Task<long> PendAsync(string field, string token, string descriptor, string expectedPointer, string pendRevision = "", string touchRevision = "") =>
        RunAsync(
            ClaimScripts.Pend,
            [field, token, descriptor, expectedPointer, pendRevision, touchRevision],
            record => ClaimLogic.Pend(record, field, token, descriptor, expectedPointer, pendRevision, touchRevision));

    public Task<ClaimResult> PendMirrorAsync(string field, string token, string descriptor, string pendRevision)
    {
        RedisValue[] args = [field, token, descriptor, string.Empty, pendRevision];
        return WriteAsync(on => RunAsync(ClaimScripts.Pend, args, record => ClaimLogic.Pend(record, field, token, descriptor, string.Empty, pendRevision), bound: true, on), confirm: false);
    }

    public async Task<ClaimResult> OpenAsync(string field, string token, string descriptor, bool restore, bool confirm = true)
    {
        return restore
            ? await RestoreOpenAsync(field, token, descriptor, await ReadAsync().ConfigureAwait(false), confirm).ConfigureAwait(false)
            : await WriteOpenAsync(field, token, descriptor, string.Empty, string.Empty, confirm).ConfigureAwait(false);
    }

    public Task<ClaimResult> RestoreOpenAsync(string field, string token, string descriptor, ClaimRecord observed, bool confirm = true) =>
        WriteOpenAsync(field, token, descriptor, observed.ValueOf(field) ?? ClaimGrammar.NoPointer, observed.ValueOf(ClaimGrammar.PendRevision) ?? ClaimGrammar.NoPointer, confirm);

    /// <summary>A certificate: <paramref name="swept"/> writes <c>done</c> (a committed done with <c>lswept</c> stored), otherwise <c>off</c>.</summary>
    public Task<ClaimResult> CertifyAsync(string field, string token, long epoch, bool swept, bool confirm = true) =>
        ReleaseAsync(field, token, "cert", epoch.ToString(System.Globalization.CultureInfo.InvariantCulture), swept ? KeyMoveStates.Done : KeyMoveStates.Off, confirm);

    public Task<ClaimResult> IdleAsync(string field, string token, bool confirm = true, string expectedRevision = "") =>
        ReleaseAsync(field, token, ClaimGrammar.Idle, string.Empty, string.Empty, confirm, pendRevision: RetirementRevision(field), expectedRevision: expectedRevision);

    public Task<ClaimResult> IdleIfAsync(string field, ClaimValue expected, bool confirm = false, string expectedRevision = "") =>
        ReleaseAsync(field, expected.Token, ClaimGrammar.Idle, string.Empty, string.Empty, confirm, expected.Text, pendRevision: RetirementRevision(field), expectedRevision: expectedRevision);

    public Task<ClaimResult> RememberIdleAsync(string field, ClaimValue idle, ClaimValue? previous = null, bool fencePend = false) =>
        ReleaseAsync(field, idle.Token, ClaimGrammar.Idle, string.Empty, string.Empty, confirm: false, expected: previous?.Text ?? "-", missing: idle.Text, pendRevision: fencePend ? MoveScripts.NewNonce() : string.Empty);

    public Task<ClaimResult> RememberClosedAsync(string field, ClaimValue closed, ClaimValue previous) =>
        ReleaseAsync(field, closed.Token, ClaimGrammar.Closed, string.Empty, string.Empty, confirm: false, expected: previous.Text, missing: closed.Text, pendRevision: MoveScripts.NewNonce());

    public Task<ClaimResult> CloseAsync(string field, string token, bool confirm = true) =>
        ReleaseAsync(field, token, ClaimGrammar.Closed, string.Empty, string.Empty, confirm);

    public Task<ClaimResult> ReopenAsync(string field, string token) =>
        DurableAsync(on => RunAsync(ClaimScripts.Reopen, [field, token], record => ClaimLogic.Reopen(record, field, token), bound: true, on));

    /// <summary>The operator's fenced delete: only while the field still holds <paramref name="expected"/>; never <c>cur:fm</c>.</summary>
    public Task<long> DropAsync(string field, string expected, string confirm) =>
        RunAsync(ClaimScripts.Drop, [field, expected, confirm], record => ClaimLogic.Drop(record, field, expected, confirm));

    internal Task<ClaimResult> ReleaseAsync(
        string field, string token, string target, string epoch, string terminal, bool confirm = true, string expected = "", string missing = "", string pendRevision = "", string expectedRevision = "") =>
        WriteAsync(
            on => RunAsync(
                ClaimScripts.Release,
                [field, token, target, epoch, terminal, expected, missing, pendRevision, expectedRevision],
                record => ClaimLogic.Release(record, field, token, target, epoch, terminal, expected, missing, pendRevision, expectedRevision),
                bound: true,
                on),
            confirm);

    private static string RetirementRevision(string field) =>
        ClaimGrammar.ValidField(field)?.Kind is "im" or "imd" or "rt" ? MoveScripts.NewNonce() : string.Empty;

    private static List<KeyValuePair<string, string>> ToPairs(HashEntry[] entries) =>
        [.. entries.Select(e => new KeyValuePair<string, string>(e.Name.ToString(), e.Value.ToString()))];

    private static bool Transient(Exception ex) => ex is RedisException or RedisTimeoutException or ClaimNotAppliedException;

    // A key mid-migration answers ASK, and a slot that moved answers MOVED: the write did not run there, so the attempt starts over on the owner the client resolves next.
    private static bool Redirected(Exception ex) =>
        ex is RedisServerException && (ex.Message.StartsWith("MOVED ", StringComparison.Ordinal) || ex.Message.StartsWith("ASK ", StringComparison.Ordinal));

    // Discarded before it ran: a redirect, or an EXECABORT whose cause was not one this store can work around.
    private static bool NotApplied(Exception ex) => Redirected(ex) || ex is ClaimNotAppliedException;

    private static bool Aborted(Exception ex) => ex is RedisServerException && ex.Message.StartsWith("EXECABORT", StringComparison.Ordinal);

    private static async Task<ClaimStep?> RepeatAsync(Func<IServer?, Task<ClaimStep>> step, IServer? on)
    {
        try
        {
            return await step(on).ConfigureAwait(false);
        }
        catch (Exception ex) when (Transient(ex))
        {
            return null;
        }
    }

    private static async Task<ConnectionProof?> ProofOf(Task<RedisResult> clientId, Task<RedisResult> info)
    {
        var text = (string?)await info.ConfigureAwait(false);
        return ConnectionProof.InfoField(text, "run_id:") is { } runId && ConnectionProof.InfoField(text, "master_replid:") is { } replicationId
            ? new ConnectionProof((long)await clientId.ConfigureAwait(false), runId, replicationId)
            : null;
    }

    private Task<ClaimResult> WriteOpenAsync(string field, string token, string descriptor, string expected, string revision, bool confirm) =>
        WriteAsync(on => RunAsync(ClaimScripts.Open, [field, token, descriptor, expected, revision], record => ClaimLogic.Open(record, field, token, descriptor, expected, revision), bound: true, on), confirm);

    private async Task<ClaimResult> WriteAsync(Func<IServer?, Task<ClaimStep>> step, bool confirm)
    {
        if (confirm)
        {
            return await DurableAsync(step).ConfigureAwait(false);
        }

        var code = (await step(null).ConfigureAwait(false)).Code;
        var durability = code is ClaimCodes.Done or ClaimCodes.AlreadyDone ? ClaimDurability.NotRequested : ClaimDurability.NotApplicable;
        return new ClaimResult(code, durability);
    }

    /// <summary>A step, then WAIT on the connection its write went through; anything short of a confirmation repeats the whole write and WAIT, up to <see cref="BarrierRetries"/> times.</summary>
    private async Task<ClaimResult> DurableAsync(Func<IServer?, Task<ClaimStep>> step)
    {
        long? first = null;
        var attempt = 0;
        while (true)
        {
            var target = await MasterAsync().ConfigureAwait(false);
            var isFirst = first is null;
            var ran = isFirst
                ? await TryFirstStepAsync(step, target?.Server, attempt).ConfigureAwait(false)
                : await RepeatAsync(step, target?.Server).ConfigureAwait(false);
            if (isFirst && ran is null)
            {
                attempt++;
                continue;
            }

            var code = first ?? ran.GetValueOrDefault().Code;
            first = code;
            if (ran is { Code: not (ClaimCodes.Done or ClaimCodes.AlreadyDone) })
            {
                return new ClaimResult(code, isFirst ? ClaimDurability.NotApplicable : ClaimDurability.NotConfirmed);
            }

            if (await FinalClaimResultAsync(target, ran?.Proof, code, attempt).ConfigureAwait(false) is { } finished)
            {
                return finished;
            }

            attempt++;
        }
    }

    private async Task<ClaimResult?> FinalClaimResultAsync((IServer Server, int Replicas)? target, ConnectionProof? proof, long code, int attempt)
    {
        if (await BarrierAsync(target, proof).ConfigureAwait(false) is { } durability)
        {
            return new ClaimResult(code, durability);
        }

        if (attempt >= BarrierRetries)
        {
            return new ClaimResult(code, ClaimDurability.NotConfirmed);
        }

        return null;
    }

    private async Task<ClaimStep?> TryFirstStepAsync(Func<IServer?, Task<ClaimStep>> step, IServer? on, int attempt)
    {
        try
        {
            return await step(on).ConfigureAwait(false);
        }
        catch (Exception ex) when (NotApplied(ex) && attempt < BarrierRetries)
        {
            // Resolve the owner again before the retry.
            return null;
        }
    }

    /// <summary>Confirmed or NoReplica only when the server proves the WAIT ran on the connection that sent the write; null, which is not confirmed, otherwise.</summary>
    private async Task<ClaimDurability?> BarrierAsync((IServer Server, int Replicas)? target, ConnectionProof? proof)
    {
        if (target is not { } master || proof is not { } sent)
        {
            return null;
        }

        try
        {
            if (!Equals(await _db.IdentifyEndpointAsync(Key, Master).ConfigureAwait(false), master.Server.EndPoint))
            {
                return null;
            }

            if (master.Replicas == 0)
            {
                return Volatile.Read(ref _sawReplicas) == 0 && await StillBoundAsync(master.Server, sent).ConfigureAwait(false) ? ClaimDurability.NoReplica : null;
            }

            Volatile.Write(ref _sawReplicas, 1);
            if ((long)await master.Server.ExecuteAsync("WAIT", 1, (long)BarrierTimeout.TotalMilliseconds).ConfigureAwait(false) < 1)
            {
                return null;
            }

            return await StillBoundAsync(master.Server, sent).ConfigureAwait(false) ? ClaimDurability.Confirmed : null;
        }
        catch (Exception ex) when (Transient(ex))
        {
            return null;
        }
    }

    // Recheck the physical connection and the master role after the wait.
    private async Task<bool> StillBoundAsync(IServer server, ConnectionProof sent)
    {
        var now = _marked is null
            ? await ProofOf(server.ExecuteAsync(ClientCommand, "ID"), server.ExecuteAsync(InfoCommand)).ConfigureAwait(false)
            : (await _marked.CloseAsync(server, sent.RunId, roleDenied: false).ConfigureAwait(false))?.Proof;
        return now == sent && await server.RoleAsync().ConfigureAwait(false) is Role.Master;
    }

    /// <summary>The claim's master and its replica count; null when it cannot be resolved, its role cannot be read, or it is not a master.</summary>
    private async Task<(IServer Server, int Replicas)?> MasterAsync()
    {
        try
        {
            var endpoint = await _db.IdentifyEndpointAsync(Key, Master).ConfigureAwait(false);
            if (endpoint is null)
            {
                return null;
            }

            var server = _db.Multiplexer.GetServer(endpoint);
            return await server.RoleAsync().ConfigureAwait(false) is Role.Master master ? (server, master.Replicas.Count) : null;
        }
        catch (Exception ex) when (Transient(ex))
        {
            return null;
        }
    }

    private async Task<long> RunAsync(string script, RedisValue[] args, Func<IReadOnlyList<KeyValuePair<string, string>>, ClaimDecision> decide) =>
        (await RunAsync(script, args, decide, bound: false).ConfigureAwait(false)).Code;

    /// <summary>The script, or once scripts are refused the same predicates over a snapshot and a watched transaction of the same writes.</summary>
    private async Task<ClaimStep> RunAsync(string script, RedisValue[] args, Func<IReadOnlyList<KeyValuePair<string, string>>, ClaimDecision> decide, bool bound, IServer? on = null)
    {
        bound &= _provable && Volatile.Read(ref _proofDenied) == 0;
        if (UsesScripts && await RunClaimScriptAsync(script, args, decide, bound, on).ConfigureAwait(false) is { } scripted)
        {
            return scripted;
        }

        if (_serverVersion is null || _serverVersion < MoveScripts.FallbackMinimum)
        {
            throw new NotSupportedException($"The server refuses scripts and runs Redis {_serverVersion?.ToString() ?? "of an unknown version"}; the claim needs {MoveScripts.FallbackMinimum} or later without scripts.");
        }

        return await RunClaimFallbackAsync(script, args, decide, bound, on).ConfigureAwait(false);
    }

    /// <summary>Starts the proof of a bound step: strong in its own transaction, with a mark around it on the server the WAIT will ask.</summary>
    private Func<Task<ConnectionProof?>> BeginProof(ITransaction transaction, IServer? on)
    {
        if (_marked is not null)
        {
            var read = on is null ? null : _marked.Open(on, roleDenied: false).Queue(transaction, Key);
            return async () => read is null ? null : (await read().ConfigureAwait(false))?.Proof;
        }

        var clientId = transaction.ExecuteAsync(ClientCommand, "ID");
        var info = transaction.ExecuteAsync(InfoCommand);
        return () => ProofOf(clientId, info);
    }

    private async Task<ClaimStep?> RunClaimScriptAsync(string script, RedisValue[] args, Func<IReadOnlyList<KeyValuePair<string, string>>, ClaimDecision> decide, bool bound, IServer? on)
    {
        var flags = bound ? Pinned : Master;
        try
        {
            if (!bound)
            {
                return new((long)await _db.ScriptEvaluateAsync(script, [Key], args, flags).ConfigureAwait(false), null);
            }

            var transaction = _db.CreateTransaction();
            var proof = BeginProof(transaction, on);
            var result = transaction.ScriptEvaluateAsync(script, [Key], args, flags);
            try
            {
                await transaction.ExecuteAsync(flags).ConfigureAwait(false);
            }
            catch (Exception ex) when (Aborted(ex))
            {
                // Nothing ran; the cause decides between the fallback, an unbound step and a new attempt.
                switch (await AbortCauseAsync(scripts: true, ex).ConfigureAwait(false))
                {
                    case AbortCause.ProofDenied:
                        return await RunAsync(script, args, decide, bound: false).ConfigureAwait(false);
                    case AbortCause.ScriptsRefused:
                        throw new ScriptsRefusedException();
                }
            }

            var code = (long)await result.ConfigureAwait(false);
            return new(code, await proof().ConfigureAwait(false));
        }
        catch (Exception ex) when (AllowScriptFallback && (ex is ScriptsRefusedException || RedisUtils.ScriptNeverRan(ex)))
        {
            Volatile.Write(ref _useScripts, 0);
            return null;
        }
    }

    private async Task<ClaimStep> RunClaimFallbackAsync(string script, RedisValue[] args, Func<IReadOnlyList<KeyValuePair<string, string>>, ClaimDecision> decide, bool bound, IServer? on)
    {
        var flags = bound ? Pinned : Master;
        for (var attempt = 0; attempt < FallbackAttempts; attempt++)
        {
            var entries = await _db.HashGetAllAsync(Key, Master).ConfigureAwait(false);
            var decision = decide(ToPairs(entries));
            if (decision.Writes.Count == 0)
            {
                return new(decision.Code, null);
            }

            var transaction = CreateClaimTransaction(entries);
            var proof = bound ? BeginProof(transaction, on) : null;
            var queued = QueueClaimWrites(transaction, decision, flags);

            var executed = await TryExecuteFallbackAsync(transaction, flags, bound).ConfigureAwait(false);
            if (executed is null)
            {
                return await RunAsync(script, args, decide, bound: false).ConfigureAwait(false);
            }

            if (executed.Value)
            {
                await Task.WhenAll(queued).ConfigureAwait(false);
                return new(decision.Code, proof is null ? null : await proof().ConfigureAwait(false));
            }
        }

        return new(ClaimCodes.FallbackExhausted, null);
    }

    private async Task<bool?> TryExecuteFallbackAsync(ITransaction transaction, CommandFlags flags, bool bound)
    {
        try
        {
            return await transaction.ExecuteAsync(flags).ConfigureAwait(false);
        }
        catch (Exception ex) when (bound && Aborted(ex))
        {
            if (await AbortCauseAsync(scripts: false, ex).ConfigureAwait(false) == AbortCause.ProofDenied)
            {
                return null;
            }

            throw;
        }
    }

    private ITransaction CreateClaimTransaction(HashEntry[] entries)
    {
        // The whole record as read, in raw bytes so a value that is not UTF-8 still compares equal: a change anywhere in it aborts the writes.
        var transaction = _db.CreateTransaction();
        transaction.AddCondition(Condition.HashLengthEqual(Key, entries.Length));
        foreach (var entry in entries)
        {
            transaction.AddCondition(Condition.HashEqual(Key, entry.Name, entry.Value));
        }

        return transaction;
    }

    private List<Task> QueueClaimWrites(ITransaction transaction, ClaimDecision decision, CommandFlags flags)
    {
        var queued = new List<Task>(decision.Writes.Count);
        foreach (var write in decision.Writes)
        {
            queued.Add(write.Value is { } value
                ? transaction.HashSetAsync(Key, write.Field, value, flags: flags)
                : transaction.HashDeleteAsync(Key, write.Field, flags));
        }

        return queued;
    }

    /// <summary>Why a bound transaction was discarded: each part it queued is sent alone, once, to find the one the server refuses.</summary>
    private async Task<AbortCause> AbortCauseAsync(bool scripts, Exception abort)
    {
        try
        {
            // With a mark the transaction carries neither.
            if (_marked is null)
            {
                await _db.ExecuteAsync(ClientCommand, "ID").ConfigureAwait(false);
                await _db.ExecuteAsync(InfoCommand).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is RedisCommandException || RedisUtils.IsDenied(ex) || RedisUtils.IsUnsupportedCommand(ex))
        {
            // Only a refusal for good latches: a client without allowAdmin, an ACL denial or a command the server does not know.
            Volatile.Write(ref _proofDenied, 1);
            return AbortCause.ProofDenied;
        }
        catch (Exception ex) when (Transient(ex))
        {
            // BUSY, LOADING or a dropped connection says nothing about the proof: the attempt starts over.
            throw new ClaimNotAppliedException("The proof could not be read while the claim write was diagnosed; the write did not run.", ex);
        }

        try
        {
            if (scripts)
            {
                await _db.ScriptEvaluateAsync(ProbeScript, [Key], null, Pinned).ConfigureAwait(false);
            }
            else
            {
                await _db.KeyExistsAsync(Key, Pinned).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (Redirected(ex))
        {
            throw new ClaimNotAppliedException("The claim key was redirected; the write did not run.", ex);
        }
        catch (Exception ex) when (scripts && RedisUtils.RefusesScript(ex))
        {
            return AbortCause.ScriptsRefused;
        }

        throw new ClaimNotAppliedException("The server discarded the claim write for a reason its parts do not show when sent alone; the write did not run.", abort);
    }
}
