using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class MoveScripts
{
    internal static Task<RedisResult> QueueTransit(ITransaction transaction, RedisKey state, StateExpectation expected, StateTarget target, LeaseFence? fence, bool bindPredecessor = false, InstanceGateWrite? gate = null)
    {
        var (args, _, _) = TransitArguments(expected, target, fence);
        var script = (gate is not null, bindPredecessor) switch
        {
            (true, _) => GatedTransitScript,
            (_, true) => BoundTransitScript,
            _ => TransitScript,
        };
        var keys = KeysOf(state, fence);
        return transaction.ScriptEvaluateAsync(script, GateKeys(keys, gate), GateArguments(args, gate, keys.Length), Master);
    }

    internal static Task<RedisResult> QueueCommitBegin(ITransaction transaction, RedisKey state, string id, LeaseFence? fence, bool guarded = false, InstanceGateWrite? gate = null, bool refreshMarkerProof = false)
    {
        var keys = KeysOf(state, fence);
        return transaction.ScriptEvaluateAsync(
            gate is null ? CommitBeginScript : GatedCommitBeginScript,
            GateKeys(keys, gate),
            GateArguments([id, fence?.Token ?? string.Empty, guarded ? "1" : "0", refreshMarkerProof ? "1" : "0"], gate, keys.Length),
            Master);
    }

    internal static Task<RedisResult> QueueDurable(ITransaction transaction, RedisKey state, string id, string release, LeaseFence? fence = null, ServerGeneration? owner = null, long deadline = 0, bool stage = false, ConnectionProof? generation = null, InstanceGateWrite? gate = null, BoundControl? control = null)
    {
        var arguments = DurableArguments(id, release, fence, stage, owner?.RunId ?? generation?.RunId, owner?.ReplicationId ?? generation?.ReplicationId, deadline);
        if (control is null)
        {
            var keys = KeysOf(state, fence);
            return transaction.ScriptEvaluateAsync(gate is null ? DurableScript : GatedDurableScript, GateKeys(keys, gate), GateArguments(arguments, gate, keys.Length), Master);
        }

        RedisKey[] bound = [.. KeysOf(state, fence), control.Key];
        return transaction.ScriptEvaluateAsync(
            gate is null ? BoundDurableControlScript : BoundGatedDurableControlScript,
            GateKeys(bound, gate),
            GateArguments([.. arguments, .. BoundControlArguments(control)], gate, bound.Length),
            Master);
    }

    internal static Task<RedisResult> QueueControlSync(ITransaction transaction, RedisKey control, ControlRecord record) =>
        transaction.ScriptEvaluateAsync(CtlSyncScript, [control], ControlSyncArguments(record), Master);

    internal static Task<RedisResult> QueueControlCommit(ITransaction transaction, RedisKey control, long ep, string id) =>
        transaction.ScriptEvaluateAsync(CtlCommitScript, [control], [ep, id], Master);

    internal static RecordOp TransitOp(RedisKey state, StateExpectation expected, StateTarget target, LeaseFence? fence, bool bindPredecessor = false, InstanceGateWrite? gate = null)
    {
        if (bindPredecessor && (target.Clear?.Contains(StateFields.Prev) == true || target.Set?.Any(field => field.Field == StateFields.Prev) == true))
        {
            throw new ArgumentException("TRANSIT sets the bound predecessor.", nameof(target));
        }

        _ = TransitArguments(expected, target, fence);
        return new RecordOp(
            state,
            t => QueueTransit(t, state, expected, target, fence, bindPredecessor, gate),
            held => GuardStateWrite(PlanTransit(state, held, expected, target, fence, bindPredecessor), state, held, gate),
            held => Field(held, StateFields.Ep) == target.Ep.ToString(CultureInfo.InvariantCulture) && Field(held, StateFields.Id) == target.Id &&
                (!bindPredecessor || Field(held, StateFields.Durable) == "1" || Field(held, StateFields.Prev) == target.Prev),
            fence,
            Deadline: gate?.Deadline ?? 0);
    }

    internal static RecordOp CommitBeginOp(RedisKey state, string id, LeaseFence? fence, bool guarded = false, InstanceGateWrite? gate = null, bool refreshMarkerProof = false) =>
        new(
            state,
            t => QueueCommitBegin(t, state, id, fence, guarded, gate, refreshMarkerProof),
            held => GuardStateWrite(RefuseWhileSettling(PlanCommitBegin(state, held, id, fence, guarded, allowRepeat: gate is not null && !refreshMarkerProof), state, held, id), state, held, gate),
            held => Field(held, StateFields.CommitBegun) == id,
            fence,
            Deadline: gate?.Deadline ?? 0);

    internal static RecordOp DurableOp(RedisKey state, string id, string release, LeaseFence? fence, ServerGeneration? owner = null, long deadline = 0, bool stage = false, ConnectionProof? generation = null, InstanceGateWrite? gate = null, BoundControl? control = null) =>
        new(
            state,
            t => QueueDurable(t, state, id, release, fence, owner, deadline, stage, generation, gate, stage ? null : control),
            held => GuardStateWrite(RefuseWhileSettling(stage ? PlanCommitBegin(state, held, id, fence, guarded: false) : PlanDurable(state, held, id, release, fence, generation, control), state, held, id), state, held, gate),
            held => Field(held, StateFields.Id) == id && (stage ? Field(held, StateFields.CommitBegun) == id :
                Field(held, StateFields.Durable) == "1" && (release.Length == 0 || Field(held, StateFields.Release) == release)),
            fence,
            Deadline: gate?.Deadline ?? 0);

    internal static RecordOp ControlSyncOp(RedisKey control, ControlRecord record) =>
        new(
            control,
            t => QueueControlSync(t, control, record),
            held => PlanControlSync(control, held, record),
            held => Field(held, "ep") == record.Ep.ToString(CultureInfo.InvariantCulture) && Field(held, "id") == record.Id,
            AdmittedControl: record.RecoveryGeneration is not null ? record : null);

    internal static RecordOp ControlCommitOp(RedisKey control, long ep, string id) =>
        new(
            control,
            t => QueueControlCommit(t, control, ep, id),
            held => PlanControlCommit(control, held, ep, id),
            held => Field(held, "ep") == ep.ToString(CultureInfo.InvariantCulture) && Field(held, "id") == id && Field(held, "dur") == "1");

    // ARGV: id, release, fence token, stage flag, primary run id, replication id, deadline in Unix milliseconds.
    private static RedisValue[] DurableArguments(string id, string release, LeaseFence? fence, bool stage, string? runId, string? replicationId, long deadline) =>
        [id, release, fence?.Token ?? string.Empty, stage ? "1" : "0", runId ?? string.Empty, replicationId ?? string.Empty, deadline];

    private static string Field(HashEntry[] held, string name)
    {
        foreach (var entry in held)
        {
            if (entry.Name == name)
            {
                return (string?)entry.Value ?? string.Empty;
            }
        }

        return string.Empty;
    }

    private static bool Has(HashEntry[] held, string name) => held.Any(e => e.Name == name);

    private static bool IsHold(RedisValue value) => !value.IsNullOrEmpty;

    private static Condition HoldCondition(RedisKey state, string field, RedisValue held) =>
        held.IsNull ? Condition.HashNotExists(state, field) : Condition.HashEqual(state, field, held);

    private static Condition Unchanged(RedisKey state, HashEntry[] held, string name) =>
        Has(held, name) ? Condition.HashEqual(state, name, Field(held, name)) : Condition.HashNotExists(state, name);

    private static Condition[] WithFence(LeaseFence? fence, params Condition[] conditions) =>
        fence is null ? conditions : [Condition.StringEqual(fence.Key, fence.Token), .. conditions];

    private static Condition[] IdentityConditions(RedisKey key, HashEntry[] held, string epField, string idField) =>
    [
        Has(held, epField) ? Condition.HashEqual(key, epField, Field(held, epField)) : Condition.HashNotExists(key, epField),
        Has(held, idField) ? Condition.HashEqual(key, idField, Field(held, idField)) : Condition.HashNotExists(key, idField),
    ];

    private static ConditionPlan PlanCommitBegin(RedisKey state, HashEntry[] held, string id, LeaseFence? fence, bool guarded, bool allowRepeat = false)
    {
        if (allowRepeat && Field(held, StateFields.Id) == id && Field(held, StateFields.CommitBegun) == id)
        {
            return new ConditionPlan(Repeated, [], null);
        }

        if (guarded)
        {
            return new ConditionPlan(DurableGenerationUnverified, [], null);
        }

        return Field(held, StateFields.Id) != id
            ? new ConditionPlan(ExpectationFailed, [], null)
            : new ConditionPlan(Written, WithFence(fence, Condition.HashEqual(state, StateFields.Id, id)), t => _ = t.HashSetAsync(state, StateFields.CommitBegun, id, When.Always, Master));
    }

    private static ConditionPlan PlanTransit(RedisKey state, HashEntry[] held, StateExpectation expected, StateTarget target, LeaseFence? fence, bool bindPredecessor)
    {
        var (_, optional, clear) = TransitArguments(expected, target, fence);
        var ep = Field(held, StateFields.Ep);
        var id = Field(held, StateFields.Id);
        if (Has(held, StateFields.Ep) && ep == target.Ep.ToString(CultureInfo.InvariantCulture) && id == target.Id)
        {
            return PlanRepeatedTransit(state, held, target, fence, bindPredecessor);
        }

        var predecessor = bindPredecessor ? PredecessorConditions(state, held, target.Prev) : [];
        if (predecessor is null)
        {
            return new ConditionPlan(ExpectationFailed, [], null);
        }

        if (expected.IsAbsent ? held.Length > 0 : FailsHeldExpectation(held, expected))
        {
            return new ConditionPlan(ExpectationFailed, [], null);
        }

        var conditions = expected.IsAbsent ? WithFence(fence, Condition.KeyNotExists(state)) : HeldTransitConditions(state, held, expected, predecessor, fence);
        return new ConditionPlan(Written, conditions, TransitConditionWrite(state, target, optional, clear));
    }

    private static bool FailsHeldExpectation(HashEntry[] held, StateExpectation expected) =>
        Field(held, StateFields.Ep) != expected.Ep?.ToString(CultureInfo.InvariantCulture) || Field(held, StateFields.Id) != expected.Id
        || Field(held, StateFields.Durable) != expected.Durable.ToString(CultureInfo.InvariantCulture)
        || (expected.Abandon && Field(held, StateFields.CommitBegun) == expected.Id)
        || (expected.Unheld && (Field(held, StateFields.HoldOp).Length > 0 || Field(held, StateFields.HoldAuto).Length > 0));

    // A begin or a hold that lands after the read must fail the transaction, as the script would refuse it.
    private static Condition[] HeldTransitConditions(RedisKey state, HashEntry[] held, StateExpectation expected, Condition[] predecessor, LeaseFence? fence) =>
    [
        .. WithFence(fence, IdentityConditions(state, held, StateFields.Ep, StateFields.Id)),
        .. predecessor,
        Condition.HashEqual(state, StateFields.Durable, Field(held, StateFields.Durable)),
        Unchanged(state, held, StateFields.CommitBegun),
        .. expected.Unheld ? [Unchanged(state, held, StateFields.HoldOp), Unchanged(state, held, StateFields.HoldAuto)] : Array.Empty<Condition>(),
    ];

    private static ConditionPlan PlanRepeatedTransit(RedisKey state, HashEntry[] held, StateTarget target, LeaseFence? fence, bool bindPredecessor)
    {
        var conditions = WithFence(fence, IdentityConditions(state, held, StateFields.Ep, StateFields.Id));
        if (bindPredecessor && Field(held, StateFields.Durable) == "0")
        {
            return Field(held, StateFields.Prev) == target.Prev
                ? new ConditionPlan(Repeated, [.. conditions, Condition.HashEqual(state, StateFields.Prev, target.Prev)], Repeat)
                : new ConditionPlan(ExpectationFailed, [], null);
        }

        return new ConditionPlan(Repeated, conditions, Repeat);

        void Repeat(ITransaction transaction) => _ = transaction.HashSetAsync(state, StateFields.Id, target.Id, When.Always, Master);
    }

    private static Condition[]? PredecessorConditions(RedisKey state, HashEntry[] held, string expected)
    {
        string[] fields = [StateFields.State, StateFields.Direction, StateFields.NPop, StateFields.Ep, StateFields.Id];
        var values = fields.Select(field => Field(held, field)).ToArray();
        return string.Join(':', values) == expected
            ? [.. fields.Zip(values, (field, value) => Condition.HashEqual(state, field, value))]
            : null;
    }

    private static Action<ITransaction> TransitConditionWrite(RedisKey state, StateTarget target, List<(string Field, RedisValue Value)> optional, IReadOnlyList<string> clear)
    {
        var entries = new List<HashEntry>
        {
            new(StateFields.State, target.State), new(StateFields.Direction, target.Direction), new(StateFields.NPop, target.NPop),
            new(StateFields.Ep, target.Ep), new(StateFields.Id, target.Id), new(StateFields.Durable, "0"), new(StateFields.Prev, target.Prev),
            new(StateFields.Updated, target.UpdatedAt),
        };
        entries.AddRange(optional.Select(o => new HashEntry(o.Field, o.Value)));
        var deletes = clear.Where(f => optional.All(o => o.Field != f)).Select(f => (RedisValue)f).ToArray();
        return transaction =>
        {
            if (deletes.Length > 0)
            {
                _ = transaction.HashDeleteAsync(state, deletes, Master);
            }

            _ = transaction.HashSetAsync(state, [.. entries], Master);
        };
    }

    private static ConditionPlan PlanDurable(RedisKey state, HashEntry[] held, string id, string release, LeaseFence? fence, ConnectionProof? settledGeneration, BoundControl? control = null)
    {
        // A watched key does not pin the generation that the claim guard settled.
        if (settledGeneration is not null)
        {
            return new ConditionPlan(DurableGenerationUnverified, [], null);
        }

        string[] fields = [StateFields.Id, StateFields.State, StateFields.Direction, StateFields.NPop, StateFields.Ep];
        if (Field(held, StateFields.Id) != id || Field(held, InstanceWitness.QuarantineIdentity) == id || fields.Skip(1).Any(f => !Has(held, f)))
        {
            return new ConditionPlan(ExpectationFailed, [], null);
        }

        var entries = new List<HashEntry>
        {
            new(StateFields.Durable, "1"),
            new(StateFields.Prev, $"{Field(held, StateFields.State)}:{Field(held, StateFields.Direction)}:{Field(held, StateFields.NPop)}:{Field(held, StateFields.Ep)}:{id}"),
        };
        if (release.Length > 0)
        {
            entries.Add(new HashEntry(StateFields.Release, release));
        }

        var conditions = fields.Select(f => Condition.HashEqual(state, f, Field(held, f))).ToList();
        conditions.Add(Condition.HashNotEqual(state, InstanceWitness.QuarantineIdentity, id));
        if (control is not null)
        {
            if (BoundControlConditions(state, held, id, control) is not { } bound)
            {
                return new ConditionPlan(ExpectationFailed, [], null);
            }

            conditions.AddRange(bound);
        }
        var clear = new List<RedisValue>(6) { StateFields.RecoveryAdmission, StateFields.RecoveryAdmissionId, StateFields.RecoverySourceAdmission, StateFields.RecoveryDestinationAdmission };
        foreach (var (field, previous) in new[] { (StateFields.Fg, StateFields.PrevFg), (StateFields.Rg, StateFields.PrevRg) })
        {
            if (Has(held, field))
            {
                var generation = Field(held, field);
                conditions.Add(Condition.HashEqual(state, field, generation));
                entries.Add(new HashEntry(previous, generation));
            }
            else
            {
                conditions.Add(Condition.HashNotExists(state, field));
                clear.Add(previous);
            }
        }

        return new ConditionPlan(Written, WithFence(fence, [.. conditions]), t =>
        {
            if (clear.Count > 0)
            {
                _ = t.HashDeleteAsync(state, [.. clear], Master);
            }

            _ = t.HashSetAsync(state, [.. entries], Master);
        });
    }

    private static ConditionPlan PlanControlSync(RedisKey control, HashEntry[] held, ControlRecord record)
    {
        _ = ControlSyncArguments(record);
        var conditions = IdentityConditions(control, held, "ep", "id");
        if (Has(held, "ep"))
        {
            var current = long.Parse(Field(held, "ep"), CultureInfo.InvariantCulture);
            if (record.Ep < current)
            {
                return new ConditionPlan(AlreadyWrittenOrOlder, [], null);
            }

            if (record.Ep == current)
            {
                return Field(held, "id") != record.Id
                    ? new ConditionPlan(IdentityConflict, [], null)
                    : new ConditionPlan(AlreadyWrittenOrOlder, conditions, t => _ = t.HashSetAsync(control, "id", record.Id, When.Always, Master));
            }
        }

        var fields = held.ToDictionary(static e => e.Name.ToString(), static e => e.Value);
        if (!MatchesQueuedControlAdmission(record, fields))
        {
            return new ConditionPlan(IdentityConflict, [], null);
        }

        var previous = new HeldControl(fields.GetValueOrDefault("ep"), fields.GetValueOrDefault("id"), fields.GetValueOrDefault("cl"), held.Length, fields);
        return new ConditionPlan(Written, [], t => QueueControlSync(t, control, record, previous, []));
    }

    // As the script: a fresh slot must be empty, and a held expectation must still match after it.
    private static bool MatchesQueuedControlAdmission(ControlRecord record, Dictionary<string, RedisValue> fields)
    {
        if ((record.RequireFreshSlot || record.RecoveryExpectation is { Present: false }) && fields.Count != 0)
        {
            return false;
        }

        return record.RecoveryExpectation is not { Present: true } admission ||
            RecoveryControlFields.Select(field => (string?)fields.GetValueOrDefault(field.ToString())).SequenceEqual(admission.Fields());
    }

    private static ConditionPlan PlanControlCommit(RedisKey control, HashEntry[] held, long ep, string id)
    {
        if (!Has(held, "ep") || long.Parse(Field(held, "ep"), CultureInfo.InvariantCulture) != ep)
        {
            return new ConditionPlan(AlreadyWrittenOrOlder, [], null);
        }

        return Field(held, "id") != id
            ? new ConditionPlan(IdentityConflict, [], null)
            : new ConditionPlan(Written, IdentityConditions(control, held, "ep", "id"), t =>
            {
                _ = t.HashSetAsync(control, "dur", "1", When.Always, Master);
                _ = t.HashDeleteAsync(control, StateFields.RecoveryControlReceipt, Master);
            });
    }
}
