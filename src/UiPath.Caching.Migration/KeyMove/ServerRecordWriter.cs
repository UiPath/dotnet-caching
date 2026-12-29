using System.Net;

namespace UiPath.Caching.Migration.KeyMove;

// Read back after an unconfirmed conditioned write to distinguish an applied transaction from a failed condition.
internal sealed class ServerRecordWriter(ServerBarrier barrier, SideCapabilities caps, string side, Func<RedisKey, Task<HashEntry[]>> readMaster, Func<LeaseFence, Task<bool>>? holdsFence = null)
{
    private readonly bool _useScripts = caps.UseScripts(side);

    public bool CanProveWrites => barrier.CanProveWrites;

    public Task<ReplicaRule> RuleAsync() => barrier.RuleAsync();

    public Task<RecordWrite> RunControlSyncAsync(
        IReadOnlyList<RecordOp> ops, bool wayBack, string prefix, Func<EndPoint, CancellationToken, Task<RecoveryWatchConnection>> openWatch, CancellationToken cancellationToken)
    {
        if (!_useScripts && ops[0].AdmittedControl is not null)
        {
            return barrier.WriteAdmittedControlsAsync(ops, prefix, openWatch, cancellationToken);
        }

        return ops.Count == 1 ? RunAsync(ops[0], wayBack) : RunManyAsync(ops, wayBack);
    }

    public async Task<DateTimeOffset?> ReadOwnerTimeAsync(CancellationToken cancellationToken)
    {
        try
        {
            return await barrier.ReadOwnerTimeAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or RedisCommandException or TimeoutException)
        {
            return null;
        }
    }

    public Task<RecordWrite> RunAsync(RecordOp op, bool wayBack, PromotionNodeList? nodeList = null)
    {
        ArgumentNullException.ThrowIfNull(op);
        return _useScripts ? ScriptAsync([op], wayBack, many: false, nodeList: nodeList) : RunConditionAsync(op, wayBack, nodeList: nodeList);
    }

    public Task<RecordWrite> RunFencedAsync(RecordOp op, Func<IServer, Task<bool>> verifyOwner)
    {
        ArgumentNullException.ThrowIfNull(op);
        return _useScripts
            ? ScriptAsync([op], wayBack: false, many: false, verifyOwner)
            : RunConditionAsync(op, wayBack: false, verifyOwner);
    }

    public Task<RecordWrite> RunManyAsync(IReadOnlyList<RecordOp> ops, bool wayBack)
    {
        ArgumentNullException.ThrowIfNull(ops);
        if (ops.Count == 0)
        {
            throw new ArgumentException("At least one write is needed.", nameof(ops));
        }

        return _useScripts ? ScriptAsync(ops, wayBack, many: true) : ConditionAsync(ops, wayBack, many: true);
    }

    internal Task<RecordWrite> RunBoundPublicationAsync(
        BoundPublication publication, Func<IServer, Task<bool>> verifyOwner, Func<EndPoint, CancellationToken, Task<RecoveryWatchConnection>> openWatch, CancellationToken cancellationToken) =>
        _useScripts ? RunFencedAsync(MoveScripts.BoundDurableOp(publication).Under(publication.Guard), verifyOwner) :
            barrier.WriteBoundPublicationAsync(publication, openWatch, cancellationToken);

    internal Task<bool> CanGuardActivationAsync(CancellationToken cancellationToken, MarkGuard? guard = null) => _useScripts
        ? barrier.CanGuardActivationAsync(cancellationToken, guard)
        : Task.FromResult(false);

    private static async Task<long> CodeOfAsync(Task<RedisResult>? reply)
    {
        if (reply is null)
        {
            return RecordWrite.NoCode;
        }

        try
        {
            return (long)await reply.ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or OperationCanceledException or InvalidCastException)
        {
            return RecordWrite.NoCode;
        }
    }

    private static RecordWrite Combine(BarrierOutcome outcome, IReadOnlyList<long> codes, Exception? uncertain, int attempts) =>
        new(outcome, codes.Contains(RecordWrite.NoCode) ? RecordWrite.NoCode : codes.Min(), uncertain, attempts);

    private static bool SameRecord(HashEntry[] a, HashEntry[] b)
    {
        if (a.Length != b.Length)
        {
            return false;
        }

        var left = a.ToDictionary(static e => e.Name.ToString(), static e => (string?)e.Value);
        return b.All(e => left.TryGetValue(e.Name.ToString(), out var value) && value == (string?)e.Value);
    }

    private static List<KeyedWrite> ConditionQueues(IReadOnlyList<RecordOp> ops, ConditionPlan[] plans, RedisKey? deadlineKey)
    {
        var queues = new List<KeyedWrite>(plans.Length);
        for (var i = 0; i < plans.Length; i++)
        {
            var plan = plans[i];
            if (plan.Writes is not { } writes)
            {
                continue;
            }

            queues.Add(new KeyedWrite(ops[i].Key, t =>
            {
                foreach (var condition in plan.Conditions)
                {
                    t.AddCondition(condition);
                }

                if (deadlineKey is { } key)
                {
                    t.AddCondition(Condition.StringEqual(key, "1"));
                }

                writes(t);
            }));
        }

        return queues;
    }

    // A gated rewrite of a record that already showed it, such as a marker resend, counts only by its own reply, as only that checked the gate.
    private static bool Landed(RecordOp op, HashEntry[] held, HashEntry[] after) => op.Applied(after) && (op.Deadline == 0 || !op.Applied(held));

    private static RecordWrite? ReadBack(
        IReadOnlyList<RecordOp> ops,
        ConditionPlan[] plans,
        HashEntry[][] held,
        HashEntry[][] after,
        long[] codes,
        BarrierOutcome outcome,
        Exception? uncertain)
    {
        var applied = true;
        var unchanged = true;
        for (var i = 0; i < ops.Count; i++)
        {
            applied &= plans[i].Writes is null || Landed(ops[i], held[i], after[i]);
            unchanged &= SameRecord(held[i], after[i]);
        }

        // A possibly committed EXEC must never be replayed after an error.
        if (!applied && !unchanged && uncertain is null)
        {
            return null;
        }

        for (var i = 0; i < codes.Length; i++)
        {
            if (plans[i].Writes is not null && !Landed(ops[i], held[i], after[i]))
            {
                codes[i] = RecordWrite.NoCode;
            }
        }

        return Combine(outcome, codes, uncertain, 1);
    }

    private async Task<RecordWrite> ScriptAsync(IReadOnlyList<RecordOp> ops, bool wayBack, bool many, Func<IServer, Task<bool>>? verifyOwner = null, PromotionNodeList? nodeList = null)
    {
        var replies = new Task<RedisResult>?[ops.Count];
        var attempts = 0;
        var queues = new KeyedWrite[ops.Count];
        for (var i = 0; i < ops.Count; i++)
        {
            var index = i;
            var op = ops[i];
            queues[i] = new KeyedWrite(op.Key, Queue, op.Guard is { } guard ? () => guard.TakeAsync(CancellationToken.None) : null);

            void Queue(ITransaction transaction)
            {
                if (index == 0)
                {
                    Interlocked.Increment(ref attempts);
                }

                replies[index] = op.Call.Under(op.Guard).SendAsync(transaction);
            }
        }

        var before = barrier.LastError;
        var outcome = await WriteAsync(queues, wayBack, many, verifyOwner, nodeList).ConfigureAwait(false);
        var codes = new long[ops.Count];
        for (var i = 0; i < codes.Length; i++)
        {
            codes[i] = await CodeOfAsync(replies[i]).ConfigureAwait(false);
        }

        return Combine(outcome, codes, UncertainSince(before), Volatile.Read(ref attempts)) with { Proof = barrier.LastProof };
    }

    private async Task<BarrierOutcome> WriteAsync(IReadOnlyList<KeyedWrite> queues, bool wayBack, bool many, Func<IServer, Task<bool>>? verifyOwner, PromotionNodeList? nodeList)
    {
        if (verifyOwner is not null)
        {
            return await barrier.WriteFencedAsync(queues[0], verifyOwner).ConfigureAwait(false);
        }

        return many
            ? await barrier.WriteManyByKeyAndWaitAsync(queues, wayBack).ConfigureAwait(false)
            : await barrier.WriteAndWaitAsync(queues[0], wayBack, nodeList).ConfigureAwait(false);
    }

    private async Task<RecordWrite> RunConditionAsync(RecordOp op, bool wayBack, Func<IServer, Task<bool>>? verifyOwner = null, PromotionNodeList? nodeList = null)
    {
        if (op.Deadline == 0)
        {
            return await ConditionAsync([op], wayBack, many: false, verifyOwner, nodeList: nodeList).ConfigureAwait(false);
        }

        var key = MoveKeyNames.WriteDeadline(op.Key);
        try
        {
            return await ConditionAsync([op], wayBack, many: false, verifyOwner, key, nodeList).ConfigureAwait(false);
        }
        finally
        {
            try
            {
                await barrier.ClearWriteDeadlineAsync(key).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is RedisException or RedisCommandException or TimeoutException)
            {
                // The key expires at the original deadline even if this cleanup cannot reach Redis.
            }
        }
    }

    private async Task<bool> TrySetDeadlineAsync(RedisKey key, long deadline)
    {
        try
        {
            return await barrier.SetWriteDeadlineAsync(key, deadline).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or RedisCommandException or TimeoutException)
        {
            return false;
        }
    }

    private async Task<RecordWrite> ConditionAsync(
        IReadOnlyList<RecordOp> ops, bool wayBack, bool many, Func<IServer, Task<bool>>? verifyOwner = null, RedisKey? deadlineKey = null, PromotionNodeList? nodeList = null)
    {
        var before = barrier.LastError;
        var outcome = BarrierOutcome.NotConfirmed;
        for (var round = 0; round < MoveScripts.MaxWatchAborts; round++)
        {
            var held = await ReadAllAsync(ops).ConfigureAwait(false);
            var plans = await PlanWritesAsync(ops, held).ConfigureAwait(false);
            if (plans is null)
            {
                return new RecordWrite(BarrierOutcome.Confirmed, MoveScripts.LeaseNotHeld, null);
            }

            if (plans.All(static p => p.Writes is null))
            {
                // Nothing to write: the codes are refusals, and there is nothing to confirm.
                return Combine(BarrierOutcome.Confirmed, [.. plans.Select(static p => p.Code)], null, 0);
            }

            if (round == 0 && deadlineKey is { } deadline && !await TrySetDeadlineAsync(deadline, ops[0].Deadline).ConfigureAwait(false))
            {
                return new RecordWrite(BarrierOutcome.NotConfirmed, MoveScripts.GateExpired, null, 0);
            }

            var queues = ConditionQueues(ops, plans, deadlineKey);
            outcome = await WriteAsync(queues, wayBack, many, verifyOwner, nodeList).ConfigureAwait(false);
            var codes = plans.Select(static p => p.Code).ToArray();
            if (outcome is BarrierOutcome.Confirmed or BarrierOutcome.NoReplica)
            {
                return Combine(outcome, codes, UncertainSince(before), 1) with { Proof = barrier.LastProof };
            }

            var after = await ReadAllAsync(ops).ConfigureAwait(false);
            var uncertain = UncertainSince(before);
            if (ReadBack(ops, plans, held, after, codes, outcome, uncertain) is { } result)
            {
                return result;
            }
        }

        return new RecordWrite(outcome, RecordWrite.NoCode, UncertainSince(before), MoveScripts.MaxWatchAborts);
    }

    private async Task<ConditionPlan[]?> PlanWritesAsync(IReadOnlyList<RecordOp> ops, HashEntry[][] held)
    {
        var plans = new ConditionPlan[ops.Count];
        for (var i = 0; i < plans.Length; i++)
        {
            if (ops[i].Fence is { } fence && holdsFence is not null && !await holdsFence(fence).ConfigureAwait(false))
            {
                return null;
            }

            plans[i] = ops[i].Plan(held[i]);
        }

        return plans;
    }

    private Task<HashEntry[][]> ReadAllAsync(IReadOnlyList<RecordOp> ops) =>
        Task.WhenAll(ops.Select(op => readMaster(op.Key)));

    private Exception? UncertainSince(Exception? before) => barrier.LastError is { } now && !ReferenceEquals(now, before) ? now : null;
}
