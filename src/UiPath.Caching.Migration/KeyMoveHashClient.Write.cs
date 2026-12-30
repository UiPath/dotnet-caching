using System.Text;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

internal sealed partial class KeyMoveHashClient<T>
{
    // A merge repeats the promotion this often while L still holds the hash. Its last try deletes an L that is beside its whole copy, or fails closed as changing.
    private const int MaxEnsureAttempts = 3;

    private enum TurnKind
    {
        Proceed,
        Again,
        Done,
    }

    public ValueTask<WriteResult> SetAsync(string key, IDictionary<string, T?> fields, HashWriteOptions options, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fields);
        var plan = PlanFor(write: true);
        if (plan.Mode == KeyMoveMode.Plain)
        {
            return _p.Plain.SetAsync(key, fields, options, cancellationToken);
        }

        ThrowIfNoOriginReturning(plan.Mode);
        if (MetadataRefused(options.Metadata, plan))
        {
            return ValueTask.FromResult<WriteResult>(WriteOutcome.NotSent);
        }

        return WriteManagedAsync(key, options.Mode == HashCacheSetOption.KeyReplace ? HashWriteKind.Replace : HashWriteKind.Merge, fields, options, null, plan, null, cancellationToken);
    }

    public ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken) => RemoveSharedAsync(key, null, cancellationToken);

    public ValueTask<WriteResult> RemoveFieldsAsync(string key, string[] fields, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fields);
        var plan = PlanFor(write: true);
        return plan.Mode == KeyMoveMode.Plain ? _p.Plain.RemoveFieldsAsync(key, fields, cancellationToken) : WriteManagedAsync(key, HashWriteKind.DeleteFields, null, default, fields, plan, null, cancellationToken);
    }

    // The conditional writes run against one copy: the in-place one where the cache is not moving, and the standard one once the move is done and swept.
    // On the standard copy the write is admitted like a managed write and runs under the identity of the move, in the format of that copy, so a move that started again since the plan was taken refuses it.
    // While the group moves, the forms write two copies in steps and a condition cannot be held through both, so the call is not sent and answers that it is unavailable; the caller's retry finds the move finished or the state changed.
    public async ValueTask<WriteResult> SetFieldsIfAsync(string key, string guardField, T? guardValue, IDictionary<string, T?> fields, HashWriteOptions options, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fields);
        var plan = PlanFor(write: true);
        if (plan.Mode == KeyMoveMode.Plain)
        {
            return await _p.Plain.SetFieldsIfAsync(key, guardField, guardValue, fields, options, cancellationToken).ConfigureAwait(false);
        }

        if (!KeyMovePlanning.RunsOnStandardCopy(plan))
        {
            return ConditionUnavailable();
        }

        // No fields is a guarded change of the lifetime alone: nothing is encoded.
        if (fields.Count == 0)
        {
            return await StandardIfAsync(key, guardField, guardValue, new InstanceHashEffect(InstanceHashOp.Merge, []), options, plan, cancellationToken).ConfigureAwait(false);
        }

        var entries = _p.Standard.EncodeFields(fields, null);
        var pairs = new List<RedisValue>(entries.Count * 2);
        foreach (var entry in entries)
        {
            pairs.Add(entry.Key);
            pairs.Add(entry.Value);
        }

        return await StandardIfAsync(key, guardField, guardValue, new InstanceHashEffect(InstanceHashOp.Merge, [.. pairs]), options, plan, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<WriteResult> RemoveIfAsync(string key, string guardField, T? guardValue, CancellationToken cancellationToken)
    {
        var plan = PlanFor(write: true);
        if (plan.Mode == KeyMoveMode.Plain)
        {
            return await _p.Plain.RemoveIfAsync(key, guardField, guardValue, cancellationToken).ConfigureAwait(false);
        }

        return KeyMovePlanning.RunsOnStandardCopy(plan)
            ? await StandardIfAsync(key, guardField, guardValue, null, default, plan, cancellationToken).ConfigureAwait(false)
            : ConditionUnavailable();
    }

    internal ValueTask<WriteResult> RemoveSharedAsync(string key, StandardDeleteSet? standards, CancellationToken cancellationToken)
    {
        var plan = PlanFor(write: true);
        return plan.Mode == KeyMoveMode.Plain ? _p.Plain.RemoveAsync(key, cancellationToken) : WriteManagedAsync(key, HashWriteKind.Delete, null, default, null, plan, standards, cancellationToken);
    }

    // Where L is written, a format that has no field for metadata could not keep it: the write is refused before anything is stored, and counted.
    internal bool MetadataRefused(IDictionary<string, string?>? metadata, KeyMovePlan plan)
    {
        if (metadata is null || plan.Mode is not (KeyMoveMode.Preparing or KeyMoveMode.Switching or KeyMoveMode.ReverseS3 or KeyMoveMode.ReverseS4) || _p.InPlace.CarriesMetadata)
        {
            return false;
        }

        CountRefusedMetadata();
        return true;
    }

    /// <summary>The steps of a write form for a state, in the order they run; null where the cache is closed.</summary>
    internal HashWriteStep[]? StepsFor(KeyMovePlan plan, HashWriteKind kind, bool residue = false)
    {
        var src = kind switch
        {
            HashWriteKind.Delete => HashWriteStep.SrcDel,
            HashWriteKind.DeleteFields => HashWriteStep.SrcFieldsDel,
            _ => HashWriteStep.SrcWrite,
        };
        switch (plan.Mode)
        {
            case KeyMoveMode.Preparing:
                return [src];
            case KeyMoveMode.Switching:
                return _p.NoOrigin ? null : [src];
            case KeyMoveMode.Copying:
            case KeyMoveMode.Copied:
                return CopyingSteps(plan, kind, residue);
            case KeyMoveMode.Done:
                return MovedSteps(plan, kind);
            case KeyMoveMode.ReverseS1 when !_p.NoOrigin:
                return ReverseSourceSteps(kind);
            case KeyMoveMode.ReverseS3 or KeyMoveMode.ReverseS4:
                return CopyingBackSteps(kind);
            default:
                return null;
        }
    }

    private static SchedulePointStep Point(HashWriteStep step) => step switch
    {
        HashWriteStep.SrcWrite => SchedulePointStep.SourceSet,
        HashWriteStep.SrcDel or HashWriteStep.SrcFieldsDel => SchedulePointStep.SourceDelete,
        HashWriteStep.DstWrite or HashWriteStep.DstWriteMarked => SchedulePointStep.HashWrite,
        HashWriteStep.BumpDel => SchedulePointStep.Bump,
        HashWriteStep.DstFieldsDel => SchedulePointStep.HashDelete,
        _ => SchedulePointStep.StandardWrite,
    };

    private static bool IsSourceStep(HashWriteStep step) =>
        step is HashWriteStep.SrcDel or HashWriteStep.SrcWrite or HashWriteStep.SrcFieldsDel;

    // A first step that failed changed nothing, unless an earlier attempt of this write applied its marked set.
    private static WriteOutcome FirstStepFailure(Form form, WriteOutcome failed) => form.Prior ? WriteOutcome.Unknown : failed;

    private static WriteResult ConditionUnavailable() => new(WriteOutcome.NotSent) { ConditionUnavailable = true };

    private static HashEntry[] EntriesOf(IReadOnlyList<KeyValuePair<string, byte[]>> stored) =>
        [.. stored.Select(e => new HashEntry(e.Key, e.Value))];

    private static HashWriteStep[] MovedSteps(KeyMovePlan plan, HashWriteKind kind)
    {
        var last = kind switch
        {
            HashWriteKind.Delete => HashWriteStep.StandardDel,
            HashWriteKind.DeleteFields => HashWriteStep.StandardFieldsDel,
            _ => HashWriteStep.StandardWrite,
        };

        // A merge that left its L copy would be served by a union reader after N expires, so it deletes the whole key of L like a replace.
        var first = kind == HashWriteKind.DeleteFields ? HashWriteStep.SrcFieldsDel : HashWriteStep.SrcDel;
        return plan.Act is { Swept: true } ? [last] : [first, last];
    }

    // In returning, Src is N and L is deleted under GL first, so a write that stops between its steps never leaves an older L behind a newer N. Refuse a field write there before building it.
    private static HashWriteStep[]? ReverseSourceSteps(HashWriteKind kind) => kind switch
    {
        HashWriteKind.Delete => [HashWriteStep.BumpDel, HashWriteStep.SrcDel],
        HashWriteKind.Replace => [HashWriteStep.BumpDel, HashWriteStep.SrcWrite],
        _ => null,
    };

    // A write of the standard copy with an earlier step: it is fenced, and so are its retries.
    private static bool IsFencedStandard(Form form) =>
        !form.Reverse && form.Steps.Length > 1 && form.Steps.Any(static s => s is HashWriteStep.StandardWrite or HashWriteStep.StandardFieldsDel or HashWriteStep.StandardDel);

    // On the way back every try copies N over L again and deletes N, so none has a move of another to finish.
    private static HashPromotionFlavour FlavourOf(HashWriteKind kind, bool reverse, int attempt) => (reverse, kind) switch
    {
        (true, HashWriteKind.Replace) => HashPromotionFlavour.Replace,
        (false, _) when attempt + 1 == MaxEnsureAttempts => HashPromotionFlavour.Finish,
        _ => HashPromotionFlavour.Ensure,
    };

    private static Turn EmptyWrite(WriteRun run)
    {
        if (run.Kind == HashWriteKind.Merge)
        {
            return Turn.Done(WriteOutcome.Committed);
        }

        run.Kind = HashWriteKind.Delete;
        return Turn.Again;
    }

    // returning is the barrier of a cache with no origin.
    private bool IsNoOriginReturning(KeyMoveMode mode) => _p.NoOrigin && mode == KeyMoveMode.ReverseS1;

    private void ThrowIfNoOriginReturning(KeyMoveMode mode)
    {
        if (IsNoOriginReturning(mode))
        {
            throw Unavailable();
        }
    }

    // In copying-back and copied-back N outranks L. A write of some fields runs only where N holds no hash: deleting the fields of N could empty it, and an older L would be read.
    // A replace of a cache with no origin runs there too, so it is one step and never deletes the only copy.
    private HashWriteStep[] CopyingBackSteps(HashWriteKind kind) => kind switch
    {
        HashWriteKind.Delete => [HashWriteStep.SrcDel, HashWriteStep.BumpDel],
        HashWriteKind.DeleteFields => [HashWriteStep.DstFieldsDel],
        HashWriteKind.Replace when !_p.NoOrigin => [HashWriteStep.SrcDel, HashWriteStep.DstWrite],
        _ => [HashWriteStep.DstWrite],
    };

    private bool NeedsSourceProbe(WriteRun run) => run.Plan.Mode switch
    {
        KeyMoveMode.Copying => run.Kind == HashWriteKind.Merge,
        KeyMoveMode.Copied => run.Kind is HashWriteKind.Merge or HashWriteKind.DeleteFields,
        KeyMoveMode.ReverseS3 or KeyMoveMode.ReverseS4 => run.Kind is HashWriteKind.Merge or HashWriteKind.DeleteFields || (run.Kind == HashWriteKind.Replace && _p.NoOrigin),
        _ => false,
    };

    private HashWriteStep[] CopyingSteps(KeyMovePlan plan, HashWriteKind kind, bool residue) => kind switch
    {
        HashWriteKind.Delete => [HashWriteStep.SrcDel, HashWriteStep.BumpDel],

        // Forward NoOrigin sets Dst first, so a stored hash never reads as a miss between the steps. The marker marks the older copy as superseded.
        HashWriteKind.Replace when _p.NoOrigin => [HashWriteStep.DstWriteMarked, HashWriteStep.SrcDel],
        HashWriteKind.Replace => [HashWriteStep.SrcDel, HashWriteStep.DstWrite],

        // A merge runs after the hash has been promoted, or when L holds none.
        HashWriteKind.Merge => [HashWriteStep.DstWrite],
        _ => plan.Mode == KeyMoveMode.Copied && !residue ? [HashWriteStep.DstFieldsDel] : [HashWriteStep.SrcFieldsDel, HashWriteStep.DstFieldsDel],
    };

    // The guarded write on the standard copy of a move that is done and swept: one script checks the identity of the move, the guard and then applies the effect, so no other step can run between them.
    // Whatever keeps the identity from being proven before the command goes out (a newer plan, no admission, no connection, no scripts, a cancelled token) means nothing was sent.
    // A change that applies also replaces the forward fence of the key, and a retry of a step of an earlier write, on any node, is refused once the fence has moved or the move is swept.
    private async ValueTask<WriteResult> StandardIfAsync(string key, string guardField, T? guardValue, InstanceHashEffect? effect, HashWriteOptions options, KeyMovePlan plan, CancellationToken cancellationToken)
    {
        // The guard is the stored bytes of one field: the field is checked as a read checks it, so a name that only a read accepts is a guard too.
        var stored = _p.Standard.EncodeGuard(guardField, guardValue, out var guardLease);
        using (guardLease)
        {
            RedisValue guard = stored.Value;
            if (guard.IsNull)
            {
                return new WriteResult(WriteOutcome.NotSent) { ConditionNotMet = true };
            }

            // A step of an earlier write of the key that failed on this node is retried in the background under the identity this move keeps after the sweep: the call waits for the retry to end.
            if (_retries.SettledAsync(key) is not null)
            {
                return ConditionUnavailable();
            }

            var (admitted, replan) = Admit(promotion: false, plan.Act?.Id);
            using var unit = admitted;
            if (replan || unit is null || _p.Destination is not { } data || cancellationToken.IsCancellationRequested || !data.IsConnected())
            {
                return ConditionUnavailable();
            }

            // The life is taken as late as possible: a relative one counts from here, and an absolute one goes to the server as it is, so the server judges it on its own clock.
            // A deadline that has passed makes the call a delete under the same guard.
            var (life, absolute) = ConditionalLifetime.Of(ref effect, options, _p.Clock);
            var n = Standard(key);
            try
            {
                var fence = new FenceBump(data.Names.ForwardFence(n), MoveScripts.NewNonce(), FenceTtlMs);
                var code = await RunAsync(unit.Id).ConfigureAwait(false);
                if (code == MoveScripts.IdentityMismatch && await _waits.SuccessorIdAsync(n, cancellationToken).ConfigureAwait(false) is { } successor)
                {
                    code = await RunAsync(successor).ConfigureAwait(false);
                }

                return code switch
                {
                    1 => WriteOutcome.Committed,
                    0 => new WriteResult(WriteOutcome.NotSent) { ConditionNotMet = true },
                    _ => ConditionUnavailable(),
                };

                Task<long?> RunAsync(string id) => data.Scripts.ControlledHashIfAsync(Key(n), ControlOf(data, n), fence, id, guardField, guard, effect, life, absolute);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // A command proven not to have been sent is unavailable, a script the server refused to run included; any other may have run, and keeps the bound the library settles within.
                return MoveScripts.ConditionalWriteWasNotSent(ex) ? ConditionUnavailable() : Typed(WriteOutcome.Unknown);
            }
        }
    }

    private async ValueTask<WriteResult> WriteManagedAsync(string key, HashWriteKind kind, IDictionary<string, T?>? fields, HashWriteOptions options, string[]? names, KeyMovePlan plan, StandardDeleteSet? standards, CancellationToken cancellationToken)
    {
        var lease = new WritePermitLease(_node.Permits, _options.SkewBound, _options.FallbackPermitHold);
        try
        {
            return await WriteRunsAsync(key, kind, fields, options, names, plan, lease, standards, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            lease.Settle();
        }
    }

    private async ValueTask<WriteResult> WriteRunsAsync(string key, HashWriteKind kind, IDictionary<string, T?>? fields, HashWriteOptions options, string[]? names, KeyMovePlan plan, WritePermitLease lease, StandardDeleteSet? standards, CancellationToken cancellationToken)
    {
        _retries.Supersede(key);
        var run = StartRun(new WriteRun(key, fields, options, names, lease) { Kind = kind, Plan = plan, Standards = standards });
        while (true)
        {
            run.Number++;
            var turn = await WriteTurnAsync(run, cancellationToken).ConfigureAwait(false);
            if (turn.Kind == TurnKind.Done)
            {
                return turn.Result.Outcome == WriteOutcome.NotSent && run.Applied ? Typed(WriteOutcome.Unknown) : turn.Result;
            }

            if (run.RefusedUnder is not { } refused)
            {
                continue;
            }

            run.RefusedUnder = null;
            if (await CaughtUpPlanAsync(refused, run.KeyName, cancellationToken).ConfigureAwait(false) is not { } caughtUp)
            {
                return run.Applied ? Typed(WriteOutcome.Unknown) : WriteOutcome.NotSent;
            }

            run.Plan = caughtUp;
        }
    }

    private WriteRun StartRun(WriteRun run)
    {
        if (run.Kind == HashWriteKind.Replace && IsExpired(run.Options.Deadline))
        {
            run.Kind = HashWriteKind.Delete;
        }
        else if (run.Options.Deadline is { } at)
        {
            run.ExpireAt = at.ToUnixTimeMilliseconds();
            run.Absolute = at;
        }

        return run;
    }

    private bool IsExpired(DateTimeOffset? deadline) => deadline is { } at && at <= _p.Clock.GetUtcNow();

    // One pass of a logical write: the state is settled, the source probed, the steps built, admitted and sent.
    private async ValueTask<Turn> WriteTurnAsync(WriteRun run, CancellationToken cancellationToken)
    {
        var turn = await SettleAndProbeAsync(run, cancellationToken).ConfigureAwait(false);
        if (turn.Kind != TurnKind.Proceed)
        {
            return turn;
        }

        try
        {
            turn = await PrepareStepsAsync(run, cancellationToken).ConfigureAwait(false);
            return turn.Kind == TurnKind.Proceed ? await SendFormAsync(run, cancellationToken).ConfigureAwait(false) : turn;
        }
        finally
        {
            run.FormatLease.Dispose();
            run.FormatLease = default;
        }
    }

    private async ValueTask<Turn> SettleAndProbeAsync(WriteRun run, CancellationToken cancellationToken)
    {
        run.Plan = await SettleWaitAsync(run.Plan, cancellationToken).ConfigureAwait(false);
        if (run.Kind == HashWriteKind.Merge && IsExpired(run.Absolute))
        {
            return Turn.Done(run.Applied ? Typed(WriteOutcome.Unknown) : WriteOutcome.NotSent);
        }

        if (run.Plan.Mode == KeyMoveMode.Plain)
        {
            return Turn.Done(await PlainAsync(run, cancellationToken).ConfigureAwait(false));
        }

        if (IsNoOriginReturning(run.Plan.Mode))
        {
            return ClosedWrite(run);
        }

        // The state can have changed under a wait or a new plan: the capability of L is judged again before anything is encoded or sent.
        if (MetadataRefused(run.Options.Metadata, run.Plan))
        {
            return Turn.Done(run.Applied ? Typed(WriteOutcome.Unknown) : WriteOutcome.NotSent);
        }

        return await ProbeBeforeWriteAsync(run, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask<Turn> ProbeBeforeWriteAsync(WriteRun run, CancellationToken cancellationToken)
    {
        run.Residue = false;

        // A field write in returning would need to pick the side holding the key, which races a whole replace.
        if (run.Plan.Mode == KeyMoveMode.ReverseS1 && !_p.NoOrigin && run.Kind is HashWriteKind.Merge or HashWriteKind.DeleteFields)
        {
            return Turn.Done(Blocked("reverse_barrier"));
        }

        if (!NeedsSourceProbe(run))
        {
            return Turn.Proceed;
        }

        var (probeRefusal, replanned, probedResidue) = await ProbeSourceAsync(run, cancellationToken).ConfigureAwait(false);
        if (probeRefusal is { } refused)
        {
            return Turn.Done(refused);
        }

        if (replanned)
        {
            Count(RouterTelemetry.KeyMoveIdentityRerun);
            if (run.Number >= _options.MaxReruns)
            {
                return ClosedWrite(run);
            }

            run.Plan = PlanFor(write: true);
            return Turn.Again;
        }

        run.Residue = probedResidue;
        return Turn.Proceed;
    }

    // The steps of the form, the fields they carry and the marker key they need.
    private async ValueTask<Turn> PrepareStepsAsync(WriteRun run, CancellationToken cancellationToken)
    {
        if (StepsFor(run.Plan, run.Kind, run.Residue) is not { } steps)
        {
            return ClosedWrite(run);
        }

        run.Steps = steps;
        if (!TryEncodeWrite(run))
        {
            return Turn.Done(run.Applied ? Typed(WriteOutcome.Unknown) : WriteOutcome.NotSent);
        }

        // A write that stores no key is a delete of the key, and a merge of nothing changes nothing.
        if ((run.InPlaceEntries?.Length == 0 || run.StandardEntries?.Length == 0) && run.Kind != HashWriteKind.Delete)
        {
            return EmptyWrite(run);
        }

        return await ReserveMarkerAsync(run, cancellationToken).ConfigureAwait(false);
    }

    // After an applied attempt a closed state leaves the call's outcome uncertain.
    private Turn ClosedWrite(WriteRun run) => Turn.Done(run.Applied ? Typed(WriteOutcome.Unknown) : throw Unavailable());

    private bool TryEncodeWrite(WriteRun run)
    {
        run.InPlaceEntries = null;
        run.StandardEntries = null;
        try
        {
            if (run.Kind is HashWriteKind.Replace or HashWriteKind.Merge)
            {
                var inPlaceMetadata = _p.InPlace.CarriesMetadata ? run.Options.Metadata : null;
                var writesSource = run.Steps.Contains(HashWriteStep.SrcWrite);
                var writesTarget = run.Steps.Contains(HashWriteStep.DstWrite) || run.Steps.Contains(HashWriteStep.DstWriteMarked) || run.Steps.Contains(HashWriteStep.StandardWrite);

                // Forward, Src is L and the target N; reverse, Src is N and the target L.
                var reverse = KeyMovePlanning.IsReverseWrite(run.Plan.Mode);
                var writesL = reverse ? writesTarget : writesSource;
                var writesN = reverse ? writesSource : writesTarget;
                run.InPlaceEntries = writesL ? EntriesOf(_p.InPlace.EncodeFields(run.Fields!, inPlaceMetadata, out run.FormatLease)) : null;
                run.StandardEntries = writesN ? EntriesOf(_p.Standard.EncodeFields(run.Fields!, run.Options.Metadata)) : null;
            }

            return true;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && ex is not OperationCanceledException)
        {
            return false;
        }
    }

    private async ValueTask<Turn> ReserveMarkerAsync(WriteRun run, CancellationToken cancellationToken)
    {
        if (run.Steps[0] != HashWriteStep.DstWriteMarked)
        {
            return Turn.Proceed;
        }

        // A key whose field would be too long fails closed before any step; the permit is taken before the unit is admitted, so a wait for one never holds up a transition.
        if (Encoding.UTF8.GetByteCount(InPlace(run.KeyName)) > _options.MarkerKeyMax)
        {
            RouterTelemetry.CountMarker(RouterTelemetry.KeyMoveMarkerKeyTooLong, _p.CacheId, _p.Group);
            return Turn.Done(run.Applied ? Typed(WriteOutcome.Unknown) : WriteOutcome.NotSent);
        }

        await run.Lease.EnsureAsync(cancellationToken).ConfigureAwait(false);
        return Turn.Proceed;
    }

    private async ValueTask<Turn> SendFormAsync(WriteRun run, CancellationToken cancellationToken)
    {
        var (admitted, replan) = Admit(promotion: false, run.Plan.Act?.Id);
        if (replan)
        {
            return await ReplanWriteAsync(run, cancellationToken).ConfigureAwait(false);
        }

        if (admitted is null && run.Applied)
        {
            return Turn.Done(Typed(WriteOutcome.Unknown));
        }

        using var unit = admitted ?? throw Unavailable();
        var reverse = KeyMovePlanning.IsReverseWrite(run.Plan.Mode);
        var steps = run.Standards is { } standards ? DistinctDeleteSteps(run, unit.Id, standards) : run.Steps;
        if (steps.Length == 0)
        {
            return Turn.Done(WriteOutcome.Committed);
        }

        var form = new Form(run.KeyName, steps, run.InPlaceEntries, run.StandardEntries, run.Kind, run.ExpireAt, run.Names, run.Plan.RecordId ?? unit.Id, MoveScripts.NewNonce(), run.Absolute, HashVersion.NewEpochSeed()) { Reverse = reverse, First = !run.Attempted, Prior = run.Applied, Lease = run.Lease, FormatLease = run.FormatLease };
        var (ranResult, rerun) = await RunStepsAsync(form, unit, cancellationToken).ConfigureAwait(false);
        if (!rerun)
        {
            return Turn.Done(ranResult);
        }

        run.Attempted = true;
        run.Applied |= form.Landed || form.MarkerValue is not null;
        run.RefusedUnder = unit.Refused ? (unit.Ep, unit.Id) : null;
        Count(RouterTelemetry.KeyMoveIdentityRerun);
        if (run.Number >= _options.MaxReruns)
        {
            return Turn.Done(run.Applied ? Typed(WriteOutcome.Unknown) : WriteOutcome.NotSent);
        }

        run.Plan = PlanFor(write: true);
        return Turn.Again;
    }

    // Keep source deletes and their fence bumps together while a mover can still promote that source.
    private HashWriteStep[] DistinctDeleteSteps(WriteRun run, string identity, StandardDeleteSet standards) =>
        run.Steps[^1] == HashWriteStep.StandardDel && !standards.Include(Standard(run.KeyName), identity, ref run.Standard) ? run.Steps[..^1] : run.Steps;

    // The steps above were built under an older state: the whole operation is built again under the one in force.
    private async ValueTask<Turn> ReplanWriteAsync(WriteRun run, CancellationToken cancellationToken)
    {
        if (run.Number >= _options.MaxReruns)
        {
            return Turn.Done(run.Applied ? Typed(WriteOutcome.Unknown) : throw Unavailable());
        }

        await Task.Delay(_options.AdmissionPoll, _p.Clock, cancellationToken).ConfigureAwait(false);
        run.Plan = PlanFor(write: true);
        return Turn.Again;
    }

    // After an applied attempt a plain write that was not sent, or that threw, is uncertain.
    private async ValueTask<WriteResult> PlainAsync(WriteRun run, CancellationToken cancellationToken)
    {
        try
        {
            var result = await SendPlainAsync(run, cancellationToken).ConfigureAwait(false);
            return run.Applied && result.Outcome == WriteOutcome.NotSent ? Typed(WriteOutcome.Unknown) : result;
        }
        catch (Exception ex) when (run.Applied && ex is not OutOfMemoryException && !(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
        {
            return Typed(WriteOutcome.Unknown);
        }
    }

    private ValueTask<WriteResult> SendPlainAsync(WriteRun run, CancellationToken cancellationToken) => run.Kind switch
    {
        HashWriteKind.Delete => _p.Plain.RemoveAsync(run.KeyName, cancellationToken),
        HashWriteKind.DeleteFields => _p.Plain.RemoveFieldsAsync(run.KeyName, run.Names!, cancellationToken),
        _ => _p.Plain.SetAsync(run.KeyName, run.Fields!, run.Options, cancellationToken),
    };

    // For merges in copying and copied, field-delete residue checks in copied, and the writes that wait for N to be moved back. A partial copy hides the fields of the other side that are not in it.
    private async ValueTask<(WriteResult? Refused, bool Replan, bool Residue)> ProbeSourceAsync(WriteRun run, CancellationToken cancellationToken)
    {
        var (key, kind, plan) = (run.KeyName, run.Kind, run.Plan);
        var reverse = KeyMovePlanning.IsReverseWrite(plan.Mode);
        var data = reverse ? _p.Destination : _p.Source;
        var present = await _reads.ExistsAsync(data, reverse ? Standard(key) : InPlace(key), SchedulePointStep.ProbeSource, cancellationToken).ConfigureAwait(false);
        if (present is null)
        {
            return (WriteOutcome.NotSent, false, false);
        }

        if (present == false || (kind == HashWriteKind.DeleteFields && !reverse))
        {
            return (null, false, present == true);
        }

        // N holds the hash and would hide a write of L: in copied-back only a whole write and a refresh move it back.
        if (plan.Mode == KeyMoveMode.ReverseS4 && kind != HashWriteKind.Replace)
        {
            return (Blocked("reverse_residue"), false, true);
        }

        var promotion = reverse ? _reversePromotion : _promotion;

        if (plan.Mode == KeyMoveMode.Copied)
        {
            // copied has no promoter: L's hash stays whole, promotable or not, because a partial N would hide it.
            return (Blocked("src_residue"), false, true);
        }

        for (var attempt = 0; attempt < MaxEnsureAttempts; attempt++)
        {
            var promoted = await promotion.PromoteAsync(key, FlavourOf(kind, reverse, attempt), cancellationToken).ConfigureAwait(false);
            run.Applied |= promoted.Cleared;
            switch (promoted.Status)
            {
                case HashPromotionStatus.Complete:
                    return (null, false, false);
                case HashPromotionStatus.TooLarge:
                    return (Blocked("too_large"), false, true);
                case HashPromotionStatus.Unreadable:
                    return (Blocked("unreadable"), false, true);
                case HashPromotionStatus.Replan:
                    return (null, true, false);
                case HashPromotionStatus.Unavailable:
                    return (WriteOutcome.NotSent, false, false);
            }

            await WaitForMoverAsync(promoted.Status, attempt, cancellationToken).ConfigureAwait(false);
        }

        return await AfterLastAttemptAsync(key, reverse, cancellationToken).ConfigureAwait(false);
    }

    // A mover deletes the source a moment after it published the copy, later for a large hash. An attempt made at once would meet both again. A promotion that ended another way is tried again at once.
    private Task WaitForMoverAsync(HashPromotionStatus status, int attempt, CancellationToken cancellationToken) =>
        status == HashPromotionStatus.Changing && attempt + 1 < MaxEnsureAttempts ? Task.Delay(_options.SourceDeletePoll, _p.Clock, cancellationToken) : Task.CompletedTask;

    private async ValueTask<(WriteResult? Refused, bool Replan, bool Residue)> AfterLastAttemptAsync(string key, bool reverse, CancellationToken cancellationToken) =>
        reverse && await IsMovedBackAsync(key, cancellationToken).ConfigureAwait(false)
            ? (null, false, false)
            : (Blocked("changing"), false, true);

    // The last move back may have succeeded, and its answer may be what was lost.
    private async ValueTask<bool> IsMovedBackAsync(string key, CancellationToken cancellationToken) =>
        await _reads.ExistsAsync(_p.Destination, Standard(key), SchedulePointStep.ProbeSource, cancellationToken).ConfigureAwait(false) == false;

    private WriteResult Blocked(string reason)
    {
        RouterTelemetry.CountMove(RouterTelemetry.KeyMoveMergeBlocked, _p.CacheId, _p.Group, reason);
        return WriteOutcome.NotSent;
    }

    private async ValueTask<(WriteResult Result, bool Rerun)> RunStepsAsync(Form form, AdmittedUnit unit, CancellationToken cancellationToken)
    {
        for (var i = 0; i < form.Steps.Length; i++)
        {
            var sent = await SendAsync(form, form.Steps[i], cancellationToken).ConfigureAwait(false);
            if (sent.Marker is not null)
            {
                form.MarkerValue = sent.Marker;
            }

            if (JudgeStep(form, unit, i, sent) is { } stopped)
            {
                return stopped;
            }

            form.Landed = true;
        }

        await FinishMarkAsync(form).ConfigureAwait(false);
        return (WriteOutcome.Committed, false);
    }

    // The way a step ended, when it ends the write; null when the next step is to run.
    private (WriteResult Result, bool Rerun)? JudgeStep(Form form, AdmittedUnit unit, int index, StepSent sent)
    {
        if (sent.Failed is { } failed)
        {
            return (index != 0 ? LaterStepFailed(form, index) : Typed(FirstStepFailure(form, failed)), false);
        }

        if (form.Steps[index] == HashWriteStep.DstWriteMarked && sent.Code is MoveScripts.RecordFull or MoveScripts.Late or MoveScripts.NoBinding)
        {
            return (MarkedWriteRefused(form, sent.Code), false);
        }

        return sent.Code == MoveScripts.IdentityMismatch ? IdentityChanged(form, unit, index) : null;
    }

    // The script changed nothing: a first attempt at the limit, a late command, or a record with no binding value. An earlier attempt of this write may have applied.
    private WriteResult MarkedWriteRefused(Form form, long code)
    {
        var refusal = code switch
        {
            MoveScripts.RecordFull => RouterTelemetry.KeyMoveMarkerCapacity,
            MoveScripts.Late => RouterTelemetry.KeyMoveMarkerLate,
            _ => RouterTelemetry.KeyMoveMarkerNoBinding,
        };
        RouterTelemetry.CountMarker(refusal, _p.CacheId, _p.Group);
        return form.Prior ? Typed(WriteOutcome.Unknown) : WriteOutcome.NotSent;
    }

    // The identity changed: the whole unit runs again under the new rules, never retried under the old one.
    private (WriteResult Result, bool Rerun) IdentityChanged(Form form, AdmittedUnit unit, int index)
    {
        if (unit.Readmit())
        {
            return (default, true);
        }

        if (index != 0 && !form.DeletesTargetFirst)
        {
            return (Pending(form, index), false);
        }

        // The node does not know the server's identity yet. At the first step nothing applied, and in returning only L is gone, so the write runs again once the node has read it.
        return (default, true);
    }

    // After the delete of L: the marker is removed later, in a batch, or before the caller is acknowledged while the node's queue is saturated.
    private async ValueTask FinishMarkAsync(Form form)
    {
        if (form.MarkerField is not { } field || form.MarkerValue is not { } value || _p.Destination is not { } data)
        {
            return;
        }

        var control = ControlOf(data, Standard(form.KeyName));
        if (Unmarks.Saturated)
        {
            try
            {
                _ = await data.Scripts.UnmarkAsync(control, field, value).ConfigureAwait(false);
                return;
            }
            catch (Exception ex) when (ex is not OperationCanceledException && ex is not OutOfMemoryException)
            {
                // The queue gets it; a marker that stays is an orphan.
                _ = ex;
            }
        }

        Unmarks.Enqueue(control, field, value, _p.CacheId, _p.Group);
    }

    // In returning the later step writes or deletes N, which is in another slot than the fence: a late retry could undo a newer write of another node, so it is not retried.
    private WriteResult LaterStepFailed(Form form, int step) => form.DeletesTargetFirst ? Typed(WriteOutcome.Unknown) : Pending(form, step);

    // A later step that failed: retried with backoff until it succeeds, its write's life has passed, or the node stops. The call reports Unknown while it is pending.
    // A retry runs outside the epoch gate, so the drain of a transition does not wait for it; it is safe because every script checks the identity and a Dst step also the fence.
    private WriteResult Pending(Form form, int step)
    {
        _retries.Add(
            form.KeyName,
            form.Deadline ?? _p.Clock.GetUtcNow() + _options.RetryLife,
            async token =>
            {
                for (var i = step; i < form.Steps.Length; i++)
                {
                    var sent = await SendAsync(form, form.Steps[i], token, retry: true).ConfigureAwait(false);
                    if (sent.Failed is not null)
                    {
                        return false;
                    }

                    // A newer write or a promotion moved the fence, or the identity changed: losing an unknown write is allowed, overwriting a newer value is not.
                    // A retry is never run again as an ordinary write, which would carry no fence condition.
                    if (sent.Code is MoveScripts.Superseded or MoveScripts.IdentityMismatch)
                    {
                        Count(RouterTelemetry.KeyMoveRetrySuperseded);
                        return true;
                    }
                }

                await FinishMarkAsync(form).ConfigureAwait(false);
                return true;
            },
            form.FormatLease.Retain());
        return WriteResult.UnknownWithin(_p.SettleWithin());
    }

    private async ValueTask<StepSent> SendAsync(Form form, HashWriteStep step, CancellationToken cancellationToken, bool retry = false)
    {
        if (!await TakeTokenAsync(form, step, retry).ConfigureAwait(false))
        {
            return StepSent.NotSent;
        }

        await At(Point(step)).ConfigureAwait(false);
        var sourceStep = IsSourceStep(step);
        var data = sourceStep != form.Reverse ? _p.Source : _p.Destination;
        if (cancellationToken.IsCancellationRequested || data is null || !data.IsConnected())
        {
            return StepSent.NotSent;
        }

        if (ExpiredStep(form, step, retry) is { } expired)
        {
            return expired;
        }

        return await DispatchAsync(data, form, step, retry, sourceStep, cancellationToken).ConfigureAwait(false);
    }

    // The token a retry of this step will be judged against, taken before the first attempt. False when a write of the standard copy could not take it: nothing is sent, so the source is left as it was.
    private async ValueTask<bool> TakeTokenAsync(Form form, HashWriteStep step, bool retry)
    {
        if (!retry && step == form.Steps[0] && IsFencedStandard(form))
        {
            // Before the first step, so that a write whose later step is retried has the token it will be judged against.
            return await TakeBaselineAsync(form).ConfigureAwait(false);
        }

        if (step is HashWriteStep.DstWrite or HashWriteStep.DstFieldsDel or HashWriteStep.BumpDel && !retry)
        {
            await ObserveFenceAsync(form).ConfigureAwait(false);
        }

        return true;
    }

    private async ValueTask<StepSent> DispatchAsync(KeyMoveData data, Form form, HashWriteStep step, bool retry, bool sourceStep, CancellationToken cancellationToken)
    {
        if (step == HashWriteStep.DstWriteMarked)
        {
            return await SendMarkedAsync(data, form, Standard(form.KeyName), cancellationToken).ConfigureAwait(false);
        }

        try
        {
            if (step == HashWriteStep.BumpDel && !form.Reverse)
            {
                return await SendForwardBumpDeleteAsync(data, form, retry).ConfigureAwait(false);
            }

            var code = await StepScriptAsync(data, form, step, retry, sourceStep).ConfigureAwait(false);
            return new StepSent(code);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return StepSent.Unknown;
        }
    }

    private StepSent? ExpiredStep(Form form, HashWriteStep step, bool retry)
    {
        if (!IsExpired(form.Deadline))
        {
            return null;
        }

        if (form.Kind == HashWriteKind.Merge)
        {
            return retry ? new StepSent(MoveScripts.Superseded) : StepSent.NotSent;
        }

        return retry && step is HashWriteStep.SrcWrite or HashWriteStep.DstWrite or HashWriteStep.StandardWrite or HashWriteStep.DstWriteMarked
            ? new StepSent(MoveScripts.Superseded)
            : null;
    }

    private ValueTask<long> StepScriptAsync(KeyMoveData data, Form form, HashWriteStep step, bool retry, bool sourceStep)
    {
        if (sourceStep)
        {
            return new ValueTask<long>(SourceStepAsync(data, form, step));
        }

        return form.Reverse ? ReverseTargetStepAsync(data, form, step, retry) : ForwardTargetStepAsync(data, form, step, retry);
    }

    private Task<long> SourceStepAsync(KeyMoveData data, Form form, HashWriteStep step)
    {
        var key = form.Reverse ? Standard(form.KeyName) : InPlace(form.KeyName);
        var control = ControlOf(data, key);
        return step switch
        {
            HashWriteStep.SrcDel => data.Scripts.SourceDeleteAsync(Key(key), control, form.Id),
            HashWriteStep.SrcWrite when form.Reverse => data.Scripts.HashWriteAsync(Key(key), control, form.Id, form.Counting(form.Standard!)),
            HashWriteStep.SrcWrite => data.Scripts.HashWriteAsync(Key(key), control, form.Id, new ControlledHashWrite(form.InPlace!, form.Mode, form.ExpireAt)),
            _ => data.Scripts.HashDeleteFieldsAsync(Key(key), control, form.Id, form.Fields()),
        };
    }

    private async ValueTask<long> ForwardTargetStepAsync(KeyMoveData data, Form form, HashWriteStep step, bool retry)
    {
        var n = Standard(form.KeyName);
        var fence = new FenceBump(data.Names.ForwardFence(n), form.Nonce, FenceTtlMs);
        var conditional = retry ? new FenceRetry(form.Observed) : (FenceRetry?)null;

        // A step of the standard copy that follows an earlier step is fenced like a Dst step, so a conditional write or delete that lands on the copy meanwhile, from any node, moves the fence and ends the retry.
        // The fence holds a token from before the first attempt (the baseline), so a retry applies only on an exact match: an absent fence, which may have expired or been evicted, ends it too.
        var fenced = form.Steps.Length > 1;
        var standard = fenced ? fence : (FenceBump?)null;
        var standardRetry = retry && fenced ? new FenceRetry(form.Observed) : (FenceRetry?)null;
        return step switch
        {
            HashWriteStep.DstWrite => await data.Scripts.HashWriteAsync(Key(n), ControlOf(data, n), form.Id, form.Counting(form.Standard!), fence, conditional).ConfigureAwait(false),
            HashWriteStep.DstFieldsDel => await data.Scripts.HashDeleteFieldsAsync(Key(n), ControlOf(data, n), form.Id, form.Fields(), KnownFieldNames.VersionKey, form.Seed, fence, conditional).ConfigureAwait(false),
            HashWriteStep.StandardWrite => await data.Scripts.HashWriteAsync(Key(n), ControlOf(data, n), form.Id, form.Counting(form.Standard!), standard, standardRetry).ConfigureAwait(false),
            HashWriteStep.StandardFieldsDel => await data.Scripts.HashDeleteFieldsAsync(Key(n), ControlOf(data, n), form.Id, form.Fields(), KnownFieldNames.VersionKey, form.Seed, standard, standardRetry).ConfigureAwait(false),
            _ when fenced => await data.Scripts.StandardDeleteAsync(Fenced(data, n), form.Id, form.Nonce, FenceTtlMs, standardRetry).ConfigureAwait(false),
            _ => await data.Db.KeyDeleteAsync(Key(n), Master).ConfigureAwait(false) ? 1L : 0L,
        };
    }

    // The target of a reverse move is L in its own format, under GL.
    private async ValueTask<long> ReverseTargetStepAsync(KeyMoveData data, Form form, HashWriteStep step, bool retry)
    {
        var l = InPlace(form.KeyName);
        var target = ReverseTarget(data, l);
        var fence = new FenceBump(target.Fence, form.Nonce, FenceTtlMs);
        var conditional = retry ? new FenceRetry(form.Observed) : (FenceRetry?)null;
        return step switch
        {
            HashWriteStep.DstWrite => await data.Scripts.HashWriteAsync(Key(l), target.Control, form.Id, new ControlledHashWrite(form.InPlace!, form.Mode, form.ExpireAt), fence, conditional).ConfigureAwait(false),
            HashWriteStep.DstFieldsDel => await data.Scripts.HashDeleteFieldsAsync(Key(l), target.Control, form.Id, form.Fields(), fence: fence, retry: conditional).ConfigureAwait(false),
            HashWriteStep.BumpDel when retry => await data.Scripts.BumpIfFenceAsync(target, form.Id, form.Nonce, form.Observed, FenceTtlMs, BumpOperation.Delete).ConfigureAwait(false),
            HashWriteStep.BumpDel => await data.Scripts.BumpAsync(target, form.Id, form.Nonce, FenceTtlMs, BumpOperation.Delete).ConfigureAwait(false),
            _ => throw new InvalidOperationException($"The step {step} has no reverse target form."),
        };
    }

    private FencedKeys ReverseTarget(KeyMoveData data, string l) => new(data.Names.ReverseFence(l), Key(l), ControlOf(data, l));

    private async ValueTask<StepSent> SendForwardBumpDeleteAsync(KeyMoveData data, Form form, bool retry)
    {
        var markerField = _p.NoOrigin ? MarkerFieldOfSource(data, form.KeyName) : null;
        if (_p.NoOrigin && markerField is null)
        {
            return StepSent.NotSent;
        }

        var keys = Fenced(data, Standard(form.KeyName));
        var command = retry
            ? data.Scripts.BumpIfFenceAsync(keys, form.Id, form.Nonce, form.Observed, FenceTtlMs, BumpOperation.Delete, markerField: markerField)
            : data.Scripts.BumpAsync(keys, form.Id, form.Nonce, FenceTtlMs, BumpOperation.Delete, markerField: markerField);
        return new StepSent(await command.ConfigureAwait(false));
    }

    // A marked write with no reply may still apply; its permit is kept until it cannot.
    private async ValueTask<StepSent> SendMarkedAsync(KeyMoveData data, Form form, string n, CancellationToken cancellationToken)
    {
        if (MarkerFieldOfSource(data, form.KeyName) is not { } markerField)
        {
            return StepSent.NotSent;
        }

        form.MarkerField = markerField;
        var now = _p.Clock.GetUtcNow();
        var deadline = now + _options.CommandTimeout;
        try
        {
            var reply = await data.Scripts.HashWriteMarkedAsync(Key(n), ControlOf(data, n), form.Id, form.Counting(form.Standard!), new FenceBump(data.Names.ForwardFence(n), form.Nonce, FenceTtlMs), markerField, form.First, deadline.ToUnixTimeMilliseconds()).ConfigureAwait(false);
            return new StepSent(reply.Committed ? 1 : reply.Code, null, reply.Marker);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            form.Lease?.Unanswered(deadline, now, data);
            return StepSent.Unknown;
        }
    }

    private string? MarkerFieldOfSource(KeyMoveData destination, string key) =>
        _p.SourceOrShared(destination)?.Names.MarkerField(InPlace(key));

    // The token the retries of a fenced standard write are judged against: the fence that is there, or one set now if none is, so that a retry never has to apply over an absent fence.
    // Absence proves nothing: an eviction policy may drop the key before its life ends, and a retry may reach the server after it expired. A retry that finds the fence gone is superseded, not applied.
    // False when the token could not be taken: the caller sends nothing, so the source is left as it was.
    private async Task<bool> TakeBaselineAsync(Form form)
    {
        // A whole-key delete frees memory, so it never waits for a token that needs some: a full server that refuses the token leaves it without one, and its first attempt sets the fence after the delete.
        var wholeDelete = form.Steps.Contains(HashWriteStep.StandardDel);
        if (form.Looked)
        {
            return form.Observed is not null || wholeDelete;
        }

        var data = _p.Destination;
        if (data is null || !data.IsConnected())
        {
            return false;
        }

        await At(SchedulePointStep.FenceObserve).ConfigureAwait(false);
        try
        {
            var fence = data.Names.ForwardFence(Standard(form.KeyName));
            var token = MoveScripts.NewNonce();
            RedisValue held;
            try
            {
                held = await data.Db.StringSetAsync(fence, token, TimeSpan.FromMilliseconds(FenceTtlMs), When.NotExists, Master).ConfigureAwait(false) ? token : await data.Db.StringGetAsync(fence, Master).ConfigureAwait(false);
            }
            catch (RedisServerException ex) when (wholeDelete && MoveScripts.IsMemoryRefusal(ex))
            {
                // Reads still work on a full server: a fence that is there is the token, and none leaves the delete without one.
                held = await data.Db.StringGetAsync(fence, Master).ConfigureAwait(false);
            }

            form.Looked = true;
            form.Observed = held.IsNull ? null : (string?)held;
            return form.Observed is not null || wholeDelete;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && ex is not OperationCanceledException)
        {
            return false;
        }
    }

    // The first attempt of a fence step that has an earlier step may be retried, so the token in force just before it is kept: the retry may apply over it or over the nonce this attempt sets.
    private async Task ObserveFenceAsync(Form form)
    {
        var data = form.Reverse ? _p.Source : _p.Destination;
        if (form.Steps[0] is HashWriteStep.DstWrite or HashWriteStep.DstWriteMarked or HashWriteStep.DstFieldsDel or HashWriteStep.BumpDel || form.Looked || data is null || !data.IsConnected())
        {
            return;
        }

        form.Looked = true;
        await At(SchedulePointStep.FenceObserve).ConfigureAwait(false);
        try
        {
            var fence = form.Reverse ? data.Names.ReverseFence(InPlace(form.KeyName)) : data.Names.ForwardFence(Standard(form.KeyName));
            form.Observed = await data.Db.StringGetAsync(fence, Master).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && ex is not OperationCanceledException)
        {
            // Unobserved: only the nonce of the first attempt can let the retry apply.
            form.Observed = null;
        }
    }

    private readonly record struct Turn(TurnKind Kind, WriteResult Result = default)
    {
        public static Turn Proceed => new(TurnKind.Proceed);

        public static Turn Again => new(TurnKind.Again);

        public static Turn Done(WriteResult result) => new(TurnKind.Done, result);
    }

    // The state of one logical write across its reruns: once an attempt has been sent, a rerun is never refused for the marker limit.
    private sealed class WriteRun(string key, IDictionary<string, T?>? fields, HashWriteOptions options, string[]? names, WritePermitLease lease)
    {
        public WriteLease FormatLease;

        public StandardDeleteSet.Reservation Standard;

        public StandardDeleteSet? Standards { get; init; }

        public string KeyName => key;

        public IDictionary<string, T?>? Fields => fields;

        public HashWriteOptions Options => options;

        public string[]? Names => names;

        public WritePermitLease Lease => lease;

        public required HashWriteKind Kind { get; set; }

        public required KeyMovePlan Plan { get; set; }

        public long ExpireAt { get; set; } = MoveScripts.NoExpiry;

        public DateTimeOffset? Absolute { get; set; }

        public bool Attempted { get; set; }

        public bool Applied { get; set; }

        public int Number { get; set; } = -1;

        public bool Residue { get; set; }

        /// <summary>The identity a first step was refused under while the gate knew no newer one.</summary>
        public (long Ep, string Id)? RefusedUnder { get; set; }

        public HashWriteStep[] Steps { get; set; } = [];

        public HashEntry[]? InPlaceEntries { get; set; }

        public HashEntry[]? StandardEntries { get; set; }
    }

    private sealed record Form(string KeyName, HashWriteStep[] Steps, HashEntry[]? InPlace, HashEntry[]? Standard, HashWriteKind Kind, long ExpireAt, string[]? Names, string Id, string Nonce, DateTimeOffset? Deadline, long Seed)
    {
        public HashCacheSetOption Mode => Kind == HashWriteKind.Replace ? HashCacheSetOption.KeyReplace : HashCacheSetOption.HashReplace;

        public string? Observed { get; set; }

        /// <summary>Src is N and the target is L under GL.</summary>
        public bool Reverse { get; init; }

        /// <summary>The form of returning: L is deleted under GL before N is written or deleted.</summary>
        public bool DeletesTargetFirst => Steps[0] == HashWriteStep.BumpDel;

        /// <summary>True only while no attempt of this logical write has been sent.</summary>
        public bool First { get; init; }

        /// <summary>An earlier attempt of this logical write applied its marked set or deleted L.</summary>
        public bool Prior { get; init; }

        public WritePermitLease? Lease { get; init; }

        public WriteLease FormatLease { get; init; }

        /// <summary>The marker this attempt's marked write wrote, as the script answered it.</summary>
        public string? MarkerValue { get; set; }

        /// <summary>A step of the form applied.</summary>
        public bool Landed { get; set; }

        public string? MarkerField { get; set; }

        public bool Looked { get; set; }

        /// <summary>The fields of a field delete, as the scripts take them.</summary>
        public IReadOnlyList<RedisValue> Fields() => [.. (Names ?? []).Select(f => (RedisValue)f)];

        /// <summary>The write of the standard side: it counts its writes in the field the library keeps.</summary>
        public ControlledHashWrite Counting(HashEntry[] entries) => new(entries, Mode, ExpireAt, null, KnownFieldNames.VersionKey, Seed);
    }
}
