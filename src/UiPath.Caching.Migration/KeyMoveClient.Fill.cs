using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

internal sealed partial class KeyMoveClient<T>
{
    public ValueTask<WriteResult> FillAsync(string key, T value, DateTimeOffset? deadline, FillBox<T>? stored, CancellationToken cancellationToken)
    {
        var plan = PlanFor(write: true);
        return plan.Mode == KeyMoveMode.Plain ? FillPlain(key, value, deadline, stored, cancellationToken) : FillManagedAsync(key, value, deadline, stored, plan, cancellationToken);
    }

    private static long CreatedCode(bool created) => created ? MoveScripts.Published : MoveScripts.DestinationExists;

    private static FillBox<T>? BoxForWinner(long code, FillBox<T>? box) => code == MoveScripts.DestinationExists ? box : null;

    private static SchedulePointStep FillPoint(KeyMoveMode mode) => mode switch
    {
        KeyMoveMode.Preparing or KeyMoveMode.Switching => SchedulePointStep.SourceSet,
        KeyMoveMode.Done => SchedulePointStep.StandardWrite,
        _ => SchedulePointStep.Fill,
    };

    private static (WriteResult Result, bool Rerun) WriteFillOutcome(long code, AdmittedUnit unit) => code switch
    {
        MoveScripts.IdentityMismatch => Mismatched(unit),
        MoveScripts.DestinationExists or MoveScripts.GateRefused => (WriteOutcome.NotSent, false),
        _ => (WriteOutcome.Committed, false),
    };

    // Re-admitted or not, the fill runs again: one the gate refused reads the state first.
    private static (WriteResult Result, bool Rerun) Mismatched(AdmittedUnit unit)
    {
        _ = unit.Readmit();
        return (default, true);
    }

    private static void KeepFillWinner(FillBox<T> box, PathRead<T> held)
    {
        box.Lost = true;
        box.Unreadable = held.Kind == ReadOutcome.Unreadable;
        if (held.Kind == ReadOutcome.Found)
        {
            box.CachedNull = held.Value is null;
            box.Stored = held.Value;
            box.StoredExpiration = held.Expiration;
            box.Uncached = held.Uncached;
        }
        else
        {
            box.Stored = null;
            box.StoredExpiration = null;
            box.Uncached = false;
        }
    }

    // A fill uses NX to write a value just made by the origin. If the key exists, the fill writes nothing and returns the stored value in the box.
    private async ValueTask<WriteResult> FillManagedAsync(string key, T value, DateTimeOffset? deadline, FillBox<T>? box, KeyMovePlan plan, CancellationToken cancellationToken)
    {
        if (FillMilliseconds(deadline) is null)
        {
            return WriteOutcome.NotSent;
        }

        var run = 0;
        while (true)
        {
            plan = await SettleWaitAsync(plan, cancellationToken).ConfigureAwait(false);
            if (plan.Mode == KeyMoveMode.Plain)
            {
                return await FillPlain(key, value, deadline, box, cancellationToken).ConfigureAwait(false);
            }

            if (CreateIsClosed(plan.Mode))
            {
                throw Unavailable();
            }

            var (admitted, replan) = await AdmitAsync(promotion: false, plan.Act?.Id, cancellationToken).ConfigureAwait(false);
            if (replan)
            {
                plan = await AdmissionReplanAsync(run, cancellationToken).ConfigureAwait(false);
                run += 2;
                continue;
            }

            using var unit = admitted ?? throw Unavailable();
            unit.RecordId = plan.RecordId;
            if (await LosesToStoredAsync(key, plan, unit, box, cancellationToken).ConfigureAwait(false) || FillMilliseconds(deadline) is not { } px)
            {
                return WriteOutcome.NotSent;
            }

            var (result, rerun) = await FillOnceAsync(key, value, px, deadline, plan.Mode, unit, box, cancellationToken).ConfigureAwait(false);
            if (!rerun)
            {
                return result;
            }

            if (await FillRerunPlanAsync(unit, key, run, cancellationToken).ConfigureAwait(false) is not { } next)
            {
                return WriteOutcome.NotSent;
            }

            plan = next;
            run += 2;
        }
    }

    private ValueTask<bool> LosesToStoredAsync(string key, KeyMovePlan plan, AdmittedUnit unit, FillBox<T>? box, CancellationToken cancellationToken)
    {
        if (plan.Mode is KeyMoveMode.ReverseS3 or KeyMoveMode.ReverseS4)
        {
            return LosesToStandardAsync(key, box, cancellationToken);
        }

        return KeyMovePlanning.MayHideSource(plan, box?.ReadIn, _p.CacheId) ? LosesToSourceAsync(key, plan, unit, box, cancellationToken) : ValueTask.FromResult(false);
    }

    // An L that is there can be newer than the made value, and N would hide it. No read returns anything from an L of another type, and a foreign row that serves nothing still has its bytes.
    private async ValueTask<bool> LosesToSourceAsync(string key, KeyMovePlan plan, AdmittedUnit unit, FillBox<T>? box, CancellationToken cancellationToken)
    {
        if (await ReadSourceBesideAsync(key, cancellationToken).ConfigureAwait(false) is not { } source)
        {
            return false;
        }

        if (box is null)
        {
            return true;
        }

        // N is written before L is deleted, so an N that is read after L and that a read stops at is the newer one. Without its answer nobody knows who won.
        var (standard, exists) = await ReadStandardAsync(key, cancellationToken).ConfigureAwait(false);
        if (!standard.FallsThrough || source.Kind == ReadOutcome.Unavailable)
        {
            KeepFillWinner(box, standard);
            box.CachedNull |= standard.Stops;
            return true;
        }

        return await LosesPastStandardAsync(key, plan, unit, box, standard, exists, cancellationToken).ConfigureAwait(false);
    }

    // No value of N answers. L does, unless a marker makes it obsolete or it went between the reads; and a caller hears of it only where a read goes on to it.
    private async ValueTask<bool> LosesPastStandardAsync(string key, KeyMovePlan plan, AdmittedUnit unit, FillBox<T> box, PathRead<T> standard, bool exists, CancellationToken cancellationToken)
    {
        var helped = _p.NoOrigin ? await _helper.HelpMarkedAsync(key, unit.Id, cancellationToken).ConfigureAwait(false) : null;
        if (helped == SupersessionAction.Retry || await ReadSourceBesideAsync(key, cancellationToken).ConfigureAwait(false) is not { } source)
        {
            return false;
        }

        KeepFillWinner(box, helped is null && KeyMovePlanning.ReadsOnToSource(_p.Plane, _p.Group, _p.CacheId, plan.Rules, exists) ? source : standard);
        return true;
    }

    // Null where no read finds anything in L.
    private async ValueTask<PathRead<T>?> ReadSourceBesideAsync(string key, CancellationToken cancellationToken)
    {
        var snap = await SourceSnapAsync(key, SchedulePointStep.ReadSource, cancellationToken).ConfigureAwait(false);
        return snap is { Kind: ReadOutcome.Absent, Bytes: null } || (snap.Kind == ReadOutcome.Unreadable && _p.SourceLayout is null) ? null : Interpret(snap, Source.Codec);
    }

    private async ValueTask<(PathRead<T> Read, bool Exists)> ReadStandardAsync(string key, CancellationToken cancellationToken)
    {
        var snap = await SnapAsync(Standard(key), replica: false, SchedulePointStep.ReadDestinationOnMaster, cancellationToken).ConfigureAwait(false);
        return (Interpret(snap, _p.Standard, authoritativeNull: true), snap.Kind != ReadOutcome.Absent);
    }

    // In copying-back and copied-back N outranks L, and nothing writes N again: a fill of L beside an N that reads stop at would be read by nobody, and its move would replace it.
    private async ValueTask<bool> LosesToStandardAsync(string key, FillBox<T>? box, CancellationToken cancellationToken)
    {
        var (held, _) = await ReadStandardAsync(key, cancellationToken).ConfigureAwait(false);
        if (held.FallsThrough)
        {
            return false;
        }

        if (box is not null && held.Kind != ReadOutcome.Unavailable)
        {
            KeepFillWinner(box, held);
            box.CachedNull |= held.Stops;
        }

        return true;
    }

    private long? FillMilliseconds(DateTimeOffset? deadline)
    {
        if (deadline is not { } at)
        {
            return MoveScripts.NoExpiry;
        }

        var px = MillisecondsLeft(at);
        return px < 1 ? null : px;
    }

    private async ValueTask<KeyMovePlan> AdmissionReplanAsync(int run, CancellationToken cancellationToken)
    {
        CheckAdmissionRerun(run);
        await Task.Delay(_options.AdmissionPoll, _p.Clock, cancellationToken).ConfigureAwait(false);
        return PlanFor(write: true);
    }

    private ValueTask<KeyMovePlan?> FillRerunPlanAsync(AdmittedUnit unit, string key, int run, CancellationToken cancellationToken)
    {
        Count(IdentityRerun);
        return run >= _options.MaxReruns ? ValueTask.FromResult<KeyMovePlan?>(null) : NextPlanAsync(unit, key, cancellationToken);
    }

    private async ValueTask<(WriteResult Result, bool Rerun)> FillOnceAsync(string key, T value, long px, DateTimeOffset? deadline, KeyMoveMode mode, AdmittedUnit unit, FillBox<T>? box, CancellationToken cancellationToken)
    {
        var stale = box?.ObservedStale;
        var onL = FillsInPlace(mode, stale);
        if (Data is not { } data || !CanSendFill(data, mode, cancellationToken))
        {
            return (WriteOutcome.NotSent, false);
        }

        var n = Standard(key);
        if (EncodeFill(value, onL, deadline, out var lease) is not { } bytes)
        {
            return (WriteOutcome.NotSent, false);
        }

        using var format = lease;
        var (acquired, granted) = await TryAcquireFillAsync(cancellationToken).ConfigureAwait(false);
        await using var shared = acquired;
        if (!granted)
        {
            return (WriteOutcome.NotSent, false);
        }

        long code;
        try
        {
            await At(FillPoint(mode)).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            px = MoveLifetime(px, deadline);
            if (px == 0)
            {
                shared?.Settled();
                return (WriteOutcome.NotSent, false);
            }

            code = StartCheckedFill(data, key, n, bytes, px, onL, unit, stale) is { } checkedFill
                ? await checkedFill.ConfigureAwait(false)
                : mode switch
                {
                    KeyMoveMode.Preparing or KeyMoveMode.Switching => await Source.SetAsync(key, unit.Id, bytes, px, true).ConfigureAwait(false),
                    KeyMoveMode.Done => CreatedCode(await data.Db.StringSetAsync(Key(n), bytes, Expiry(px), When.NotExists, Master).ConfigureAwait(false)),
                    KeyMoveMode.ReverseS3 or KeyMoveMode.ReverseS4 => await data.Scripts.FillAsync(ReverseFenced(data, key), unit.Id, bytes, px, MoveScripts.NewNonce(), FenceTtlMs, Source.Layout).ConfigureAwait(false),
                    _ => await data.Scripts.FillAsync(Fenced(data, n), unit.Id, bytes, px, MoveScripts.NewNonce(), FenceTtlMs).ConfigureAwait(false),
                };
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return (Typed(WriteOutcome.Unknown), false);
        }

        shared?.Settled();
        if (BoxForWinner(code, box) is { } winner)
        {
            // The losing fill returns the winner's value under the original fill mark.
            var held = onL
                ? Interpret(await SourceSnapAsync(key, SchedulePointStep.ReadSource, cancellationToken).ConfigureAwait(false), Source.Codec)
                : Interpret(await SnapAsync(n, replica: false, SchedulePointStep.ReadDestinationOnMaster, cancellationToken).ConfigureAwait(false), _p.Standard, authoritativeNull: true);
            KeepFillWinner(winner, held);
        }

        return WriteFillOutcome(code, unit);
    }

    private async ValueTask<(SourceMoveWriteAdmission? Admission, bool Granted)> TryAcquireFillAsync(CancellationToken cancellationToken)
    {
        if (_p.SourceLayout is not IClearableKeyMoveSource<T> source)
        {
            return (null, true);
        }

        var shared = await SourceMoveWriteAdmission.TryAcquireAsync(source, _p.Clock, _p.SourceTimeout, _p.SettleWithin(), wait: true, cancellationToken).ConfigureAwait(false);
        return (shared, shared is not null);
    }

    private bool CanSendFill(KeyMoveData data, KeyMoveMode mode, CancellationToken token) =>
        !token.IsCancellationRequested && data.IsConnected() && !SourceUnavailable(mode is KeyMoveMode.Preparing or KeyMoveMode.Switching);

    private bool FillsInPlace(KeyMoveMode mode, SourceStaleCandidate<T>? stale) =>
        mode is KeyMoveMode.Preparing or KeyMoveMode.Switching or KeyMoveMode.ReverseS3 or KeyMoveMode.ReverseS4 || RefreshesInPlace(mode, stale);

    private Task<long>? StartCheckedFill(KeyMoveData data, string key, string standard, byte[] bytes, long px, bool inPlace, AdmittedUnit unit, SourceStaleCandidate<T>? stale) =>
        _p.SourceLayout is not null && stale is not null ? CheckedFillAsync(data, key, standard, bytes, px, inPlace, unit, stale) : null;

    private Task<long> CheckedFillAsync(KeyMoveData data, string key, string standard, byte[] bytes, long px, bool inPlace, AdmittedUnit unit, SourceStaleCandidate<T> observed)
    {
        var side = inPlace ? MoveSide.InPlace : MoveSide.Standard;
        if (observed is not { MoveToken: { } expected, MoveFence: { } fence } || observed.MoveSide != side || observed.MoveIdentity != unit.Id)
        {
            return Task.FromResult(MoveScripts.DestinationExists);
        }

        // All checked fills verify the current stage and atomically replace the fence along with the observed value.
        var keys = inPlace ? ReverseFenced(data, key) : Fenced(data, standard);
        return data.Scripts.CheckedFillAsync(keys, unit.RecordId ?? unit.Id, _p.CacheId, bytes, expected, fence, px, MoveScripts.NewNonce(), FenceTtlMs, layout: inPlace ? Source.Layout : null);
    }

    private ValueTask<WriteResult> FillPlain(string key, T value, DateTimeOffset? deadline, FillBox<T>? box, CancellationToken token) =>
        box?.ObservedStale is { MoveToken: not null } ? ValueTask.FromResult<WriteResult>(WriteOutcome.NotSent) : _plain.FillAsync(key, value, deadline, box, token);

    private bool RefreshesInPlace(KeyMoveMode mode, SourceStaleCandidate<T>? stale) =>
        mode == KeyMoveMode.Copying && stale is { MoveSide: MoveSide.InPlace, MoveToken: not null } && !_p.Standard.WritesPreciseFrames;

    private bool CreateIsClosed(KeyMoveMode mode) => mode is KeyMoveMode.Unavailable or KeyMoveMode.Union ||
        (_p.NoOrigin && mode is KeyMoveMode.Switching or KeyMoveMode.ReverseS1);

    private byte[]? EncodeFill(T value, bool inPlace, DateTimeOffset? deadline, out WriteLease lease)
    {
        lease = default;
        try
        {
            return inPlace ? EncodeForMove(Source.Codec, value, deadline, out lease) : _p.Standard.Encode(value);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && ex is not OperationCanceledException)
        {
            return null;
        }
    }

}
