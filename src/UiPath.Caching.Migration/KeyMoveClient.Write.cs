using System.Text;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

internal sealed partial class KeyMoveClient<T>
{
    private const int MaxMoveBacks = 3;

    public ValueTask<WriteResult> SetAsync(string key, T value, DateTimeOffset? deadline, CancellationToken cancellationToken)
    {
        var plan = PlanFor(write: true);
        return plan.Mode == KeyMoveMode.Plain ? _plain.SetAsync(key, value, deadline, cancellationToken) : WriteManagedAsync(key, value, deadline, plan, null, cancellationToken);
    }

    public ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken) => RemoveAsync(key, null, cancellationToken);

    internal ValueTask<WriteResult> RemoveAsync(string key, StandardDeleteSet? standards, CancellationToken cancellationToken)
    {
        var plan = PlanFor(write: true);
        return plan.Mode == KeyMoveMode.Plain ? _plain.RemoveAsync(key, cancellationToken) : WriteManagedAsync(key, null, null, plan, standards, cancellationToken);
    }

    /// <summary>The ordered write steps for a state, or null when the cache is closed.</summary>
    internal WriteStep[]? StepsFor(KeyMovePlan plan, bool delete)
    {
        return plan.Mode switch
        {
            KeyMoveMode.Preparing => [SourceStep(delete)],
            KeyMoveMode.Switching when !_p.NoOrigin => [SourceStep(delete)],
            KeyMoveMode.Copying or KeyMoveMode.Copied => DualWriteSteps(delete),
            KeyMoveMode.Done => StandardWriteSteps(delete, plan.Act is { Swept: true }),

            // Reverse: Src is N and the target is L under GL. returning is the barrier of a cache with no origin. With one, L goes first there, so a write that stops between its steps never leaves an older L behind a newer N.
            KeyMoveMode.ReverseS1 when !_p.NoOrigin => [WriteStep.BumpDel, SourceStep(delete)],
            KeyMoveMode.ReverseS3 or KeyMoveMode.ReverseS4 => [WriteStep.SrcDel, delete ? WriteStep.BumpDel : WriteStep.BumpSet],
            _ => null,
        };
    }

    private static WriteStep SourceStep(bool delete) => delete ? WriteStep.SrcDel : WriteStep.SrcSet;

    private static WriteStep[] StandardWriteSteps(bool delete, bool swept)
    {
        var standard = delete ? WriteStep.StandardDel : WriteStep.StandardSet;
        return swept ? [standard] : [WriteStep.SrcDel, standard];
    }

    private static SchedulePointStep Point(WriteStep step) => step switch
    {
        WriteStep.SrcSet => SchedulePointStep.SourceSet,
        WriteStep.SrcDel => SchedulePointStep.SourceDelete,
        WriteStep.BumpSet or WriteStep.BumpSetMarked or WriteStep.BumpDel => SchedulePointStep.Bump,
        _ => SchedulePointStep.StandardWrite,
    };

    private static long BooleanCode(bool result) => result ? 1 : 0;

    private static byte[] EncodeForMove(IKeyMoveCodec<T> codec, T value, DateTimeOffset? deadline, out WriteLease lease)
    {
        if (codec is SourceMoveCodec<T> source)
        {
            lease = default;
            return source.Encode(value, deadline);
        }

        return codec.Encode(value, out lease);
    }

    private static TimeSpan? Expiry(long px) => px < 0 ? null : TimeSpan.FromMilliseconds(px);

    private static InvalidOperationException MissingWriteValue() => new("A set step requires an encoded value.");

    // A set in returning is judged before it deletes L too, so one whose deadline has passed changes nothing.
    private static bool ExpiredSet(Form form, WriteStep step, long px) =>
        form.Deadline is not null && px < 1 && (form.DeletesTargetFirst || step is WriteStep.SrcSet or WriteStep.BumpSet or WriteStep.BumpSetMarked or WriteStep.StandardSet);

    private WriteStep[] DualWriteSteps(bool delete)
    {
        if (delete)
        {
            return [WriteStep.SrcDel, WriteStep.BumpDel];
        }

        // NoOrigin writes N first to avoid a miss between the steps, and the marker marks the older copy as superseded.
        return _p.NoOrigin ? [WriteStep.BumpSetMarked, WriteStep.SrcDel] : [WriteStep.SrcDel, WriteStep.BumpSet];
    }

    private async ValueTask<WriteResult> WriteManagedAsync(string key, T? value, DateTimeOffset? deadline, KeyMovePlan plan, StandardDeleteSet? standards, CancellationToken cancellationToken)
    {
        var lease = new WritePermitLease(_node.Permits, _options.SkewBound, _options.FallbackPermitHold);
        try
        {
            return await WriteRunsAsync(key, value, deadline, plan, lease, standards, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            lease.Settle();
        }
    }

    private async ValueTask<WriteResult> WriteRunsAsync(string key, T? value, DateTimeOffset? deadline, KeyMovePlan plan, WritePermitLease lease, StandardDeleteSet? standards, CancellationToken cancellationToken)
    {
        _retries.Supersede(key);
        var delete = IsDelete(value, deadline);
        var absolute = delete ? null : deadline;
        var writeValue = delete ? null : value;

        var history = new WriteHistory(standards);
        var run = 0;
        while (true)
        {
            plan = await SettleWaitAsync(plan, cancellationToken).ConfigureAwait(false);
            if (plan.Mode == KeyMoveMode.Plain)
            {
                return await WritePlainAsync(key, value, deadline, history.Applied, cancellationToken).ConfigureAwait(false);
            }

            if (await WriteAttemptAsync(key, writeValue, delete, absolute, plan, history, lease, run++, cancellationToken).ConfigureAwait(false) is { } result)
            {
                return _p.SourceLayout is not null && value is not null && delete && result.Outcome == WriteOutcome.Committed
                    ? result with { RemovedValue = true }
                    : result;
            }

            if (history.RefusedUnder is not { } refused)
            {
                plan = PlanFor(write: true);
                continue;
            }

            history.RefusedUnder = null;
            if (await CaughtUpPlanAsync(refused, key, cancellationToken).ConfigureAwait(false) is not { } caughtUp)
            {
                return Unsent(history.Applied);
            }

            plan = caughtUp;
        }
    }

    // Null when the operation is built again under the state in force.
    private async ValueTask<WriteResult?> WriteAttemptAsync(string key, T? writeValue, bool delete, DateTimeOffset? absolute, KeyMovePlan plan, WriteHistory history, WritePermitLease lease, int run, CancellationToken cancellationToken)
    {
        if (StepsFor(plan, delete) is not { } steps)
        {
            return ClosedOrUnknown(history.Applied);
        }

        var reverse = KeyMovePlanning.IsReverseWrite(plan.Mode);
        if (reverse && _p.NoOrigin && !delete)
        {
            var (moved, again) = await KeepOnlyCopyAsync(key, plan, history, cancellationToken).ConfigureAwait(false);
            if (again)
            {
                return await BuildAgainAsync(run, history.Applied, cancellationToken).ConfigureAwait(false);
            }

            if (!moved)
            {
                return Unsent(history.Applied);
            }

            steps = [WriteStep.BumpSet];
        }

        if (!TryEncodeWrite(writeValue, steps, reverse, absolute, out var sourceBytes, out var targetBytes, out var formatLease))
        {
            return Unsent(history.Applied);
        }

        using var format = formatLease;
        if (await PrepareMarkedAsync(key, steps, history.Applied, lease, cancellationToken).ConfigureAwait(false) is { } refused)
        {
            return refused;
        }

        var (admitted, replan) = await AdmitAsync(promotion: false, plan.Act?.Id, cancellationToken).ConfigureAwait(false);
        if (replan)
        {
            return await BuildAgainAsync(run, history.Applied, cancellationToken).ConfigureAwait(false);
        }

        if (admitted is null)
        {
            return ClosedOrUnknown(history.Applied);
        }

        using var unit = admitted;
        if (history.Standards is { } standards)
        {
            steps = DistinctDeleteSteps(key, unit.Id, steps, standards, ref history.Standard);
        }

        if (steps.Length == 0)
        {
            return WriteOutcome.Committed;
        }

        var form = new Form(key, steps, sourceBytes, targetBytes, unit.Id, MoveScripts.NewNonce(), absolute) { Reverse = reverse, First = !history.Attempted, Prior = history.Applied, Lease = lease, FormatLease = formatLease };
        return await RunAdmittedWriteAsync(form, unit, history, run, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask<WriteResult?> RunAdmittedWriteAsync(Form form, AdmittedUnit unit, WriteHistory history, int run, CancellationToken cancellationToken)
    {
        SourceMoveWriteAdmission? shared;
        try
        {
            shared = await AcquireMoveWriteAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (history.Applied && ex is not OutOfMemoryException)
        {
            return Typed(WriteOutcome.Unknown);
        }

        await using (shared)
        {
            var ran = await RunStepsAsync(form, unit, history, cancellationToken).ConfigureAwait(false);
            if (ran.Rerun)
            {
                shared?.Settled();
            }
            else
            {
                shared?.Settle(ran.Result);
            }

            return WriteFinished(ran, run, history.Applied);
        }
    }

    // Every moving version needs its own fence bump after deleting its source.
    private WriteStep[] DistinctDeleteSteps(string key, string identity, WriteStep[] steps, StandardDeleteSet standards, ref StandardDeleteSet.Reservation reservation) =>
        steps[^1] == WriteStep.StandardDel && !standards.Include(Standard(key), identity, ref reservation) ? steps[..^1] : steps;

    // After an applied attempt a plain write that was not sent, or that threw, is uncertain.
    private async ValueTask<WriteResult> WritePlainAsync(string key, T? value, DateTimeOffset? deadline, bool applied, CancellationToken cancellationToken)
    {
        try
        {
            var result = await SendPlainAsync(key, value, deadline, cancellationToken).ConfigureAwait(false);
            return applied && result.Outcome == WriteOutcome.NotSent ? Typed(WriteOutcome.Unknown) : result;
        }
        catch (Exception ex) when (applied && ex is not OutOfMemoryException && !(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
        {
            return Typed(WriteOutcome.Unknown);
        }
    }

    private ValueTask<WriteResult> SendPlainAsync(string key, T? value, DateTimeOffset? deadline, CancellationToken cancellationToken) =>
        value is null ? _plain.RemoveAsync(key, cancellationToken) : _plain.SetAsync(key, value, deadline, cancellationToken);

    private WriteResult? WriteFinished((WriteResult Result, bool Rerun) ran, int run, bool applied)
    {
        if (!ran.Rerun)
        {
            return ran.Result;
        }

        Count(IdentityRerun);
        return run >= _options.MaxReruns ? Unsent(applied) : null;
    }

    // After an applied attempt the write is uncertain, never refused: the call settles as Unknown.
    private WriteResult ClosedOrUnknown(bool applied) => applied ? Typed(WriteOutcome.Unknown) : throw Unavailable();

    private WriteResult FirstStepFailed(Form form, WriteOutcome failed) => Typed(form.Prior ? WriteOutcome.Unknown : failed);

    private WriteResult Unsent(bool applied) => applied ? Typed(WriteOutcome.Unknown) : WriteOutcome.NotSent;

    // A key whose field would be too long fails closed before any step; the permit is taken before the unit is admitted, so a wait for one never holds up a transition.
    private async ValueTask<WriteResult?> PrepareMarkedAsync(string key, WriteStep[] steps, bool applied, WritePermitLease lease, CancellationToken cancellationToken)
    {
        if (steps[0] != WriteStep.BumpSetMarked)
        {
            return null;
        }

        if (Encoding.UTF8.GetByteCount(_p.InPlaceKey(key)) > _options.MarkerKeyMax)
        {
            RouterTelemetry.CountMarker(RouterTelemetry.KeyMoveMarkerKeyTooLong, _p.CacheId, _p.Group);
            return Unsent(applied);
        }

        await lease.EnsureAsync(cancellationToken).ConfigureAwait(false);
        return null;
    }

    private bool IsDelete(T? value, DateTimeOffset? deadline) => value is null || (deadline is { } at && MillisecondsLeft(at) < 1);

    // Forward, Src is L and the target N; reverse, Src is N and the target L in its own format.
    private bool TryEncodeWrite(T? value, WriteStep[] steps, bool reverse, DateTimeOffset? deadline, out byte[]? sourceBytes, out byte[]? targetBytes, out WriteLease lease)
    {
        sourceBytes = null;
        targetBytes = null;
        lease = default;
        try
        {
            if (value is not null)
            {
                var sourceCodec = reverse ? _p.Standard : Source.Codec;
                var targetCodec = reverse ? Source.Codec : _p.Standard;
                if (steps.Contains(WriteStep.SrcSet))
                {
                    sourceBytes = EncodeForMove(sourceCodec, value, deadline, out lease);
                }
                else
                {
                    targetBytes = EncodeForMove(targetCodec, value, deadline, out lease);
                }
            }

            return true;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && ex is not OperationCanceledException)
        {
            return false;
        }
    }

    private long MillisecondsLeft(DateTimeOffset deadline) => (long)Math.Ceiling((deadline - _p.Clock.GetUtcNow()).TotalMilliseconds);

    private void CheckAdmissionRerun(int run)
    {
        if (run >= _options.MaxReruns)
        {
            throw Unavailable();
        }
    }

    // The steps were built under an older state: the whole operation is built again under the one in force.
    private async ValueTask<WriteResult?> BuildAgainAsync(int run, bool applied, CancellationToken cancellationToken)
    {
        if (AdmissionRerunRefusal(run, applied) is { } exhausted)
        {
            return exhausted;
        }

        await Task.Delay(_options.AdmissionPoll, _p.Clock, cancellationToken).ConfigureAwait(false);
        return null;
    }

    // N outranks L in copying-back and copied-back. A whole write of a cache with no origin moves N back first, as a merge of a hash does, and then replaces L in one step, so the key is never without a copy.
    // An N that no read can serve is deleted instead. False when N holds a value that cannot be moved now.
    private async ValueTask<(bool Moved, bool Again)> KeepOnlyCopyAsync(string key, KeyMovePlan plan, WriteHistory history, CancellationToken cancellationToken)
    {
        for (var attempt = 0; attempt < MaxMoveBacks; attempt++)
        {
            var present = await ExistsAsync(Standard(key), SchedulePointStep.ProbeSource, cancellationToken).ConfigureAwait(false);
            if (present != true)
            {
                return (present == false, false);
            }

            var result = await MoveBackAsync(key, plan, replaces: true, cancellationToken).ConfigureAwait(false);
            history.Applied |= result.Cleared;
            if (result.Readmitted || result.Kind is PromotionKind.TooLarge or PromotionKind.Unmappable)
            {
                return (false, result.Readmitted);
            }
        }

        // The last move back may have succeeded, and its answer may be what was lost.
        return (await ExistsAsync(Standard(key), SchedulePointStep.ProbeSource, cancellationToken).ConfigureAwait(false) == false, false);
    }

    private WriteResult? AdmissionRerunRefusal(int run, bool applied) => run < _options.MaxReruns ? null : ClosedOrUnknown(applied);

    private async ValueTask<(WriteResult Result, bool Rerun)> RunStepsAsync(Form form, AdmittedUnit unit, WriteHistory history, CancellationToken cancellationToken)
    {
        for (var i = 0; i < form.Steps.Length; i++)
        {
            var sent = await SendAsync(form, form.Steps[i], cancellationToken).ConfigureAwait(false);
            if (sent.Marker is not null)
            {
                form.MarkerValue = sent.Marker;
            }

            if (sent.Failed is { } failed)
            {
                return (i == 0 ? FirstStepFailed(form, failed) : LaterStepFailed(form, i), false);
            }

            if (MarkedSetRefused(form.Steps[i], sent))
            {
                return (Unsent(form.Prior), false);
            }

            if (sent.Code == MoveScripts.Superseded)
            {
                return (Unsent(form.Prior || i != 0), false);
            }

            if (sent.Code == MoveScripts.IdentityMismatch)
            {
                return IdentityChanged(form, i, unit, history);
            }
        }

        await FinishMarkAsync(form).ConfigureAwait(false);
        return (WriteOutcome.Committed, false);
    }

    // The identity changed: the whole unit runs again under the new rules, never retried under the old one.
    private (WriteResult Result, bool Rerun) IdentityChanged(Form form, int step, AdmittedUnit unit, WriteHistory history)
    {
        if (unit.Readmit())
        {
            history.Record(step != 0 || form.MarkerValue is not null);
            return (default, true);
        }

        // The node does not know the server's identity yet. At the first step nothing applied, and in returning only L is gone, so the write runs again once the node has read it.
        if (step == 0 || form.DeletesTargetFirst)
        {
            history.Record(step != 0 || form.MarkerValue is not null);
            history.RefusedUnder = (unit.Ep, unit.Id);
            return (default, true);
        }

        return (Pending(form, step), false);
    }

    // The script changed nothing: a first attempt at the limit, a late command, or a record with no binding value. An earlier attempt of this write may have applied.
    private bool MarkedSetRefused(WriteStep step, StepSent sent)
    {
        if (step != WriteStep.BumpSetMarked || sent.Code is not (MoveScripts.RecordFull or MoveScripts.Late or MoveScripts.NoBinding))
        {
            return false;
        }

        var refusal = sent.Code switch
        {
            MoveScripts.RecordFull => RouterTelemetry.KeyMoveMarkerCapacity,
            MoveScripts.Late => RouterTelemetry.KeyMoveMarkerLate,
            _ => RouterTelemetry.KeyMoveMarkerNoBinding,
        };
        RouterTelemetry.CountMarker(refusal, _p.CacheId, _p.Group);
        return true;
    }

    // After the delete of L: the marker is removed later, in a batch, or before the caller is acknowledged while the node's queue is saturated.
    private async ValueTask FinishMarkAsync(Form form)
    {
        if (form.Steps[0] != WriteStep.BumpSetMarked || form.MarkerValue is not { } value || Data is not { } data)
        {
            return;
        }

        var control = ControlOf(data, Standard(form.CallerKey));
        var field = data.Names.MarkerField(_p.InPlaceKey(form.CallerKey));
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

    private WriteResult Typed(WriteOutcome failed) => failed == WriteOutcome.Unknown ? WriteResult.UnknownWithin(_p.SettleWithin()) : failed;

    // In returning the later step writes or deletes N, which is in another slot than the fence: a late retry could undo a newer write of another node, so it is not retried.
    private WriteResult LaterStepFailed(Form form, int step) => form.DeletesTargetFirst ? Typed(WriteOutcome.Unknown) : Pending(form, step);

    // A later step that failed: retried with backoff until it succeeds, its write's life has passed, or the node stops. The call reports Unknown while it is pending.
    // A retry runs outside the epoch gate, so the drain of a transition does not wait for it; it is safe because every script checks the identity and the fence.
    private WriteResult Pending(Form form, int step)
    {
        _retries.Add(
            form.CallerKey,
            form.Deadline ?? _p.Clock.GetUtcNow() + _options.RetryLife,
            async token =>
            {
                await using var shared = await AcquireMoveWriteAsync(token).ConfigureAwait(false);
                for (var i = step; i < form.Steps.Length; i++)
                {
                    var sent = await SendAsync(form, form.Steps[i], token, retry: true).ConfigureAwait(false);
                    if (sent.Failed is { } failed)
                    {
                        shared?.Settle(Typed(failed));
                        return false;
                    }

                    // A newer write or a promotion moved the fence, or the identity changed: losing an unknown write is allowed, overwriting a newer value is not.
                    // A retry is never run again as an ordinary write, which would carry no fence condition.
                    if (sent.Code is MoveScripts.Superseded or MoveScripts.IdentityMismatch)
                    {
                        Count(RetrySuperseded);
                        shared?.Settled();
                        return true;
                    }
                }

                await FinishMarkAsync(form).ConfigureAwait(false);
                shared?.Settled();
                return true;
            },
            form.FormatLease.Retain());
        return WriteResult.UnknownWithin(_p.SettleWithin());
    }

    private async ValueTask<StepSent> SendAsync(Form form, WriteStep step, CancellationToken cancellationToken, bool retry = false)
    {
        if (step is WriteStep.BumpSet or WriteStep.BumpDel && !retry)
        {
            await ObserveFenceAsync(form).ConfigureAwait(false);
        }

        await At(Point(step)).ConfigureAwait(false);
        if (cancellationToken.IsCancellationRequested || Data is not { } data || !data.IsConnected() || SourceUnavailable(step is WriteStep.SrcDel or WriteStep.SrcSet))
        {
            return StepSent.NotSent;
        }

        var px = LifeLeft(form);
        if (ExpiredSet(form, step, px))
        {
            return new StepSent(MoveScripts.Superseded);
        }

        if (step == WriteStep.BumpSetMarked)
        {
            return await SendMarkedAsync(data, form, px, cancellationToken).ConfigureAwait(false);
        }

        try
        {
            var code = step switch
            {
                WriteStep.SrcDel or WriteStep.SrcSet => await SendSourceAsync(data, form, step, px).ConfigureAwait(false),
                WriteStep.BumpSet when retry => await data.Scripts.BumpIfFenceAsync(TargetOf(data, form), form.Id, form.Nonce, form.Observed, FenceTtlMs, BumpOperation.Set, form.TargetBytes ?? throw MissingWriteValue(), px, layout: ReverseLayout(form.Reverse)).ConfigureAwait(false),
                WriteStep.BumpSet => await data.Scripts.BumpAsync(TargetOf(data, form), form.Id, form.Nonce, FenceTtlMs, BumpOperation.Set, form.TargetBytes ?? throw MissingWriteValue(), px, layout: ReverseLayout(form.Reverse)).ConfigureAwait(false),
                WriteStep.BumpDel => await SendBumpDeleteAsync(data, form, retry).ConfigureAwait(false),
                WriteStep.StandardSet => BooleanCode(await data.Db.StringSetAsync(Key(Standard(form.CallerKey)), form.TargetBytes ?? throw MissingWriteValue(), Expiry(px), When.Always, Master).ConfigureAwait(false)),
                _ => BooleanCode(await data.Db.KeyDeleteAsync(Key(Standard(form.CallerKey)), Master).ConfigureAwait(false)),
            };
            return new StepSent(code);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return StepSent.Unknown;
        }
    }

    private Task<long> SendBumpDeleteAsync(KeyMoveData data, Form form, bool retry)
    {
        var target = TargetOf(data, form);
        var markerField = form.Reverse ? null : MarkerFieldOf(data, form.CallerKey);
        return retry
            ? data.Scripts.BumpIfFenceAsync(target, form.Id, form.Nonce, form.Observed, FenceTtlMs, BumpOperation.Delete, markerField: markerField)
            : data.Scripts.BumpAsync(target, form.Id, form.Nonce, FenceTtlMs, BumpOperation.Delete, markerField: markerField);
    }

    // A marked set with no reply may still apply; its permit is kept until it cannot.
    private async ValueTask<StepSent> SendMarkedAsync(KeyMoveData data, Form form, long px, CancellationToken cancellationToken)
    {
        var now = _p.Clock.GetUtcNow();
        var deadline = now + _options.CommandTimeout;
        try
        {
            var n = Standard(form.CallerKey);
            var reply = await data.Scripts.BumpMarkedAsync(Fenced(data, n), form.Id, form.Nonce, FenceTtlMs, form.TargetBytes ?? throw MissingWriteValue(), px, data.Names.MarkerField(_p.InPlaceKey(form.CallerKey)), form.First, deadline.ToUnixTimeMilliseconds()).ConfigureAwait(false);
            return new StepSent(reply.Committed ? 1 : reply.Code, null, reply.Marker);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            form.Lease?.Unanswered(deadline, now, data);
            return StepSent.Unknown;
        }
    }

    private string? MarkerFieldOf(KeyMoveData data, string key) => _p.NoOrigin ? data.Names.MarkerField(_p.InPlaceKey(key)) : null;

    // Counted at every send: an earlier step, a rerun or a retry takes time.
    private long LifeLeft(Form form) => form.Deadline is { } deadline ? MillisecondsLeft(deadline) : MoveScripts.NoExpiry;

    private FencedKeys Fenced(KeyMoveData data, string n) => new(data.Names.ForwardFence(n), Key(n), ControlOf(data, n));

    // The key a fenced step writes: N under G forward, L under GL in reverse.
    private FencedKeys TargetOf(KeyMoveData data, Form form)
    {
        if (!form.Reverse)
        {
            return Fenced(data, Standard(form.CallerKey));
        }

        return ReverseFenced(data, form.CallerKey);
    }

    // L under GL, the target of every reverse step.
    private FencedKeys ReverseFenced(KeyMoveData data, string key)
    {
        var l = _p.InPlaceKey(key);
        return new FencedKeys(data.Names.ReverseFence(l), Key(l), ControlOf(data, l));
    }

    // Forward, Src is L through its side; reverse, Src is N under its own control record.
    private Task<long> SendSourceAsync(KeyMoveData data, Form form, WriteStep step, long px)
    {
        if (!form.Reverse)
        {
            return step == WriteStep.SrcDel
                ? Source.DeleteAsync(form.CallerKey, form.Id)
                : Source.SetAsync(form.CallerKey, form.Id, form.SourceBytes ?? throw MissingWriteValue(), px, false);
        }

        var n = Standard(form.CallerKey);
        return step == WriteStep.SrcDel
            ? data.Scripts.SourceDeleteAsync(Key(n), ControlOf(data, n), form.Id)
            : data.Scripts.SourceSetAsync(Key(n), ControlOf(data, n), form.Id, form.SourceBytes ?? throw MissingWriteValue(), px, false);
    }

    private CacheUnavailableException Unavailable() => new($"Cache '{_p.CacheId}' is closed for writes while its group moves.");

    private ValueTask<KeyMovePlan> SettleWaitAsync(KeyMovePlan plan, CancellationToken cancellationToken) => _waits.SettleAsync(plan, cancellationToken);

    private ValueTask<KeyMovePlan?> NextPlanAsync(AdmittedUnit unit, string key, CancellationToken cancellationToken) => _waits.NextAsync(unit, Standard(key), cancellationToken);

    private ValueTask<KeyMovePlan?> CaughtUpPlanAsync((long Ep, string Id) refused, string key, CancellationToken cancellationToken) =>
        _waits.CaughtUpAsync(refused, Standard(key), cancellationToken);

    // The first attempt of a fence step that has an earlier step may be retried, so the token in force just before it is kept: the retry may apply over it or over the nonce this attempt sets.
    private async Task ObserveFenceAsync(Form form)
    {
        if (form.Steps[0] is WriteStep.BumpSet or WriteStep.BumpSetMarked or WriteStep.BumpDel || form.Looked || Data is not { } data || !data.IsConnected())
        {
            return;
        }

        form.Looked = true;
        await At(SchedulePointStep.FenceObserve).ConfigureAwait(false);
        try
        {
            form.Observed = await data.Db.StringGetAsync(TargetOf(data, form).Fence, Master).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && ex is not OperationCanceledException)
        {
            // Unobserved: only the nonce of the first attempt can let the retry apply.
            form.Observed = null;
        }
    }

    private sealed record Form(string CallerKey, WriteStep[] Steps, byte[]? SourceBytes, byte[]? TargetBytes, string Id, string Nonce, DateTimeOffset? Deadline)
    {
        /// <summary>Src is N and the target is L under GL.</summary>
        public bool Reverse { get; init; }

        /// <summary>The form of returning: L is deleted under GL before N is written or deleted.</summary>
        public bool DeletesTargetFirst => Steps[0] == WriteStep.BumpDel;

        public string? Observed { get; set; }

        /// <summary>True only while no attempt of this logical write has been sent.</summary>
        public bool First { get; init; }

        /// <summary>An earlier attempt of this logical write applied its marked set, or deleted L or an unreadable N.</summary>
        public bool Prior { get; init; }

        public WritePermitLease? Lease { get; init; }

        public WriteLease FormatLease { get; init; }

        /// <summary>The marker this attempt's marked set wrote, as the script answered it.</summary>
        public string? MarkerValue { get; set; }

        public bool Looked { get; set; }
    }

    // The history of the logical write across its reruns: once an attempt has been sent, a rerun is never refused for the marker limit.
    private sealed class WriteHistory(StandardDeleteSet? standards)
    {
        public StandardDeleteSet.Reservation Standard;

        public StandardDeleteSet? Standards { get; } = standards;

        public bool Attempted { get; private set; }

        public bool Applied { get; set; }

        /// <summary>The identity a first step was refused under while the gate knew no newer one.</summary>
        public (long Ep, string Id)? RefusedUnder { get; set; }

        public void Record(bool applied)
        {
            Attempted = true;
            Applied |= applied;
        }
    }
}
