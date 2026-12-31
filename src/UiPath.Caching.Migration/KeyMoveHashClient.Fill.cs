using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

internal sealed partial class KeyMoveHashClient<T>
{
    // How the delete of L after a fill ended: L is gone, the delete is to be sent again, or L stays because the stage no longer lets a fill delete it.
    private enum SourceDelete
    {
        Gone,
        Again,
        Kept,
    }

    public ValueTask<WriteResult> FillAsync(string key, IDictionary<string, T?> fields, HashWriteOptions options, HashFillBox<T>? stored, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fields);
        var plan = PlanFor(write: true);
        if (plan.Mode == KeyMoveMode.Plain)
        {
            return _p.Plain.FillAsync(key, fields, options, stored, cancellationToken);
        }

        ThrowIfFillRefused(options.Metadata, plan);

        return stored is { ObservedUnreadable: true }
            ? FillOverUnreadableAsync(key, fields, options, stored, plan, cancellationToken)
            : FillManagedAsync(key, fields, options, stored, plan, cancellationToken);
    }

    private static ValueTask DiscardStagingAsync(FillAttempt fill) => HashStaging.DeleteAsync(fill.Data, fill.Staging);

    private static void KeepFillWinner(HashFillBox<T> box, HashRead<T> held)
    {
        box.Lost = true;
        box.CachedEmpty = held.Stops;
        box.Stored = held.Kind == ReadOutcome.Found ? held.Fields : null;
        box.StoredExpiration = held.Kind == ReadOutcome.Found ? held.Expiration : null;
        box.Unreadable = held.Kind == ReadOutcome.Unreadable;
    }

    // Once L is deleted, a fill that stores nothing is half done.
    private async ValueTask<WriteResult> FillOverUnreadableAsync(string key, IDictionary<string, T?> fields, HashWriteOptions options, HashFillBox<T> box, KeyMovePlan plan, CancellationToken cancellationToken)
    {
        try
        {
            var result = await FillManagedAsync(key, fields, options, box, plan, cancellationToken).ConfigureAwait(false);
            return result.Outcome == WriteOutcome.NotSent && box.DeletedSource ? Typed(WriteOutcome.Unknown) : result;
        }
        catch (CacheUnavailableException) when (box.DeletedSource)
        {
            return Typed(WriteOutcome.Unknown);
        }
    }

    // A fill publishes a whole hash only over an absent key or a tagged hash. A fill that loses returns the stored hash in the box.
    private async ValueTask<WriteResult> FillManagedAsync(string key, IDictionary<string, T?> fields, HashWriteOptions options, HashFillBox<T>? box, KeyMovePlan plan, CancellationToken cancellationToken)
    {
        // The deadline stays absolute to the publication: staging, admission and reruns all take time, and the script refuses a fill whose deadline has passed.
        if (FillExpireAt(options) is not { } expireAt)
        {
            return WriteOutcome.NotSent;
        }

        var run = -1;
        while (true)
        {
            run++;
            plan = await SettleWaitAsync(plan, cancellationToken).ConfigureAwait(false);
            if (plan.Mode == KeyMoveMode.Plain)
            {
                return await _p.Plain.FillAsync(key, fields, options, box, cancellationToken).ConfigureAwait(false);
            }

            // The state can have changed under a wait or a new plan: the capability of L is judged again before anything is encoded or sent.
            ThrowIfFillRefused(options.Metadata, plan);

            ThrowIfNoManagedWrite(plan.Mode);
            var (admitted, replan) = Admit(promotion: false, plan.Act?.Id);
            if (replan)
            {
                plan = await ReplanAfterAdmissionAsync(run, cancellationToken).ConfigureAwait(false);
                continue;
            }

            using var unit = admitted ?? throw Unavailable();
            if (await LosesToStoredAsync(key, plan, unit, box, cancellationToken).ConfigureAwait(false))
            {
                return WriteOutcome.NotSent;
            }

            var (result, rerun) = await FillOnceAsync(key, fields, options.Metadata, expireAt, plan, unit, box, cancellationToken).ConfigureAwait(false);
            if (!rerun)
            {
                return result;
            }

            Count(RouterTelemetry.KeyMoveIdentityRerun);
            if (run >= _options.MaxReruns)
            {
                return WriteOutcome.NotSent;
            }

            if (await NextPlanAsync(unit, key, cancellationToken).ConfigureAwait(false) is not { } next)
            {
                return WriteOutcome.NotSent;
            }

            plan = next;
        }
    }

    private ValueTask<bool> LosesToStoredAsync(string key, KeyMovePlan plan, AdmittedUnit unit, HashFillBox<T>? box, CancellationToken cancellationToken)
    {
        if (plan.Mode is KeyMoveMode.ReverseS3 or KeyMoveMode.ReverseS4)
        {
            return LosesToStandardAsync(key, box, cancellationToken);
        }

        return KeyMovePlanning.MayHideSource(plan, box?.ReadIn, _p.CacheId) ? LosesToSourceAsync(key, plan, unit, box, cancellationToken) : ValueTask.FromResult(false);
    }

    // An L that is there can be newer than the made hash, and N would hide it. No read returns anything from an L of another type.
    private async ValueTask<bool> LosesToSourceAsync(string key, KeyMovePlan plan, AdmittedUnit unit, HashFillBox<T>? box, CancellationToken cancellationToken)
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
            return true;
        }

        return await LosesPastStandardAsync(key, plan, unit, box, standard, exists, cancellationToken).ConfigureAwait(false);
    }

    // No value of N answers. L does, unless a marker makes it obsolete or it went between the reads; and a caller hears of it only where a read goes on to it.
    private async ValueTask<bool> LosesPastStandardAsync(string key, KeyMovePlan plan, AdmittedUnit unit, HashFillBox<T> box, HashRead<T> standard, bool exists, CancellationToken cancellationToken)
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
    private async ValueTask<HashRead<T>?> ReadSourceBesideAsync(string key, CancellationToken cancellationToken)
    {
        var snap = await _reads.SnapAsync(_p.Source, InPlace(key), replica: false, SchedulePointStep.ReadSource, cancellationToken).ConfigureAwait(false);
        return snap.Kind is ReadOutcome.Absent or ReadOutcome.Unreadable ? null : HashReads<T>.Interpret(snap, _p.InPlace);
    }

    private async ValueTask<(HashRead<T> Read, bool Exists)> ReadStandardAsync(string key, CancellationToken cancellationToken)
    {
        var snap = await _reads.SnapAsync(_p.Destination, Standard(key), replica: false, SchedulePointStep.ReadDestinationOnMaster, cancellationToken).ConfigureAwait(false);
        return (HashReads<T>.Interpret(snap, _p.Standard, authoritativeNull: true), snap.Kind != ReadOutcome.Absent);
    }

    // In copying-back and copied-back N outranks L, and nothing writes N again: a fill of L beside an N that reads stop at would be read by nobody, and its move would replace it.
    private async ValueTask<bool> LosesToStandardAsync(string key, HashFillBox<T>? box, CancellationToken cancellationToken)
    {
        var (held, _) = await ReadStandardAsync(key, cancellationToken).ConfigureAwait(false);
        if (held.FallsThrough)
        {
            return false;
        }

        if (box is not null && held.Kind != ReadOutcome.Unavailable)
        {
            KeepFillWinner(box, held);
        }

        return true;
    }

    // The absolute expiry of a fill, or none; null when the deadline has already passed.
    private long? FillExpireAt(HashWriteOptions options)
    {
        if (options.Deadline is not { } at)
        {
            return MoveScripts.NoExpiry;
        }

        return (long)Math.Ceiling((at - _p.Clock.GetUtcNow()).TotalMilliseconds) < 1 ? null : at.ToUnixTimeMilliseconds();
    }

    private void ThrowIfFillRefused(IDictionary<string, string?>? metadata, KeyMovePlan plan)
    {
        ThrowIfNoOriginReturning(plan.Mode);
        if (MetadataRefused(metadata, plan))
        {
            throw Unavailable();
        }
    }

    private void ThrowIfNoManagedWrite(KeyMoveMode mode)
    {
        if (mode is KeyMoveMode.Unavailable or KeyMoveMode.Union || (mode == KeyMoveMode.Switching && _p.NoOrigin) || IsNoOriginReturning(mode))
        {
            throw Unavailable();
        }
    }

    // The steps were built under an older state: they are built again under the one in force, after a short wait.
    private async ValueTask<KeyMovePlan> ReplanAfterAdmissionAsync(int run, CancellationToken cancellationToken)
    {
        if (run >= _options.MaxReruns)
        {
            throw Unavailable();
        }

        await Task.Delay(_options.AdmissionPoll, _p.Clock, cancellationToken).ConfigureAwait(false);
        return PlanFor(write: true);
    }

    private async ValueTask<(WriteResult Result, bool Rerun)> FillOnceAsync(string key, IDictionary<string, T?> fields, IDictionary<string, string?>? metadata, long expireAt, KeyMovePlan plan, AdmittedUnit unit, HashFillBox<T>? box, CancellationToken cancellationToken)
    {
        var inPlace = LandsInPlace(plan.Mode);
        var data = inPlace ? _p.Source : _p.Destination;
        if (cancellationToken.IsCancellationRequested || data is null || !data.IsConnected())
        {
            return (WriteOutcome.NotSent, false);
        }

        var l = InPlace(key);
        var n = Standard(key);
        var encoded = TryEncodeFill(fields, metadata, inPlace, out var stored, out var lease);
        using var format = lease;
        if (!encoded || stored.Count == 0)
        {
            return (WriteOutcome.NotSent, false);
        }

        // The staging key sits in the destination's slot: L's for preparing, switching, copying-back and copied-back, N's otherwise.
        var staging = inPlace ? data.Names.ReverseStaging(l, MoveScripts.NewNonce()) : data.Names.ForwardStaging(n, MoveScripts.NewNonce());
        var fill = new FillAttempt(data, l, n, staging, expireAt, plan.Mode, unit) { KeyName = key, RecordId = plan.RecordId, Move = MoveMark.Of(plan, unit), Hiding = box is { ObservedUnreadable: true } && KeyMovePlanning.LandsBesideSource(plan) ? box : null };
        var (code, early) = await SendFillAsync(fill, stored, cancellationToken).ConfigureAwait(false);
        if (early is { } settled)
        {
            return (settled, false);
        }

        return await JudgeFillAsync(fill, code, box, cancellationToken).ConfigureAwait(false);
    }

    // False when the fields cannot be encoded; a hash with nothing to store comes back empty.
    private bool TryEncodeFill(IDictionary<string, T?> fields, IDictionary<string, string?>? metadata, bool inPlace, out IReadOnlyList<KeyValuePair<string, byte[]>> stored, out WriteLease lease)
    {
        lease = default;
        try
        {
            var inPlaceMetadata = _p.InPlace.CarriesMetadata ? metadata : null;
            stored = inPlace ? _p.InPlace.EncodeFields(fields, inPlaceMetadata, out lease) : _p.Standard.EncodeFields(fields, metadata);
            return true;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && ex is not OperationCanceledException)
        {
            stored = [];
            return false;
        }
    }

    // Stages the hash and runs the fill script; the early result is set where the fill settles before or without a script reply.
    private async ValueTask<(long Code, WriteResult? Early)> SendFillAsync(FillAttempt fill, IReadOnlyList<KeyValuePair<string, byte[]>> stored, CancellationToken cancellationToken)
    {
        try
        {
            await At(SchedulePointStep.StageHash).ConfigureAwait(false);
            if (!await HashStaging.WriteAsync(fill.Data, fill.Staging, stored, _options.FenceTtl, cancellationToken: cancellationToken).ConfigureAwait(false))
            {
                await DiscardStagingAsync(fill).ConfigureAwait(false);
                return (0, WriteOutcome.NotSent);
            }

            await At(SchedulePointStep.Fill).ConfigureAwait(false);

            // Staging and admission took time; a server without scripts cannot compare the deadline itself, so it is judged here too.
            if (IsPast(fill))
            {
                await DiscardStagingAsync(fill).ConfigureAwait(false);
                return (0, WriteOutcome.NotSent);
            }

            return await SendOverSourceAsync(fill).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            await DiscardStagingAsync(fill).ConfigureAwait(false);
            return (0, Typed(WriteOutcome.Unknown));
        }
    }

    // An L that a whole read cannot decode still serves single fields once N ends, so it goes in the order of a replace: before N, and after it where N would be the only copy.
    private async ValueTask<(long Code, WriteResult? Early)> SendOverSourceAsync(FillAttempt fill)
    {
        if (fill.Hiding is { } box && !_p.NoOrigin)
        {
            if (_p.Source is not { } source || !source.IsConnected())
            {
                await DiscardStagingAsync(fill).ConfigureAwait(false);
                return (0, WriteOutcome.NotSent);
            }

            var deleted = await DeleteOlderSourceAsync(source, fill.L, fill.Unit, fill.Mode).ConfigureAwait(false);
            if (deleted == MoveScripts.IdentityMismatch)
            {
                return (deleted, null);
            }

            box.DeletedSource |= deleted > 0;

            // The delete took time as well.
            if (IsPast(fill))
            {
                await DiscardStagingAsync(fill).ConfigureAwait(false);
                return (0, WriteOutcome.NotSent);
            }
        }

        var code = await FillScriptAsync(fill).ConfigureAwait(false);
        return (code, code == MoveScripts.Published && fill.Hiding is not null && _p.NoOrigin ? await FinishOverSourceAsync(fill).ConfigureAwait(false) : null);
    }

    private bool IsPast(FillAttempt fill) => fill.ExpireAt != MoveScripts.NoExpiry && _p.Clock.GetUtcNow().ToUnixTimeMilliseconds() >= fill.ExpireAt;

    // Null when L is gone. The retry runs after this unit has left, so it admits its own.
    private async ValueTask<WriteResult?> FinishOverSourceAsync(FillAttempt fill)
    {
        var deleted = await DeleteFilledSourceAsync(fill.L, fill.Move, fill.Unit).ConfigureAwait(false);
        if (deleted == SourceDelete.Gone)
        {
            return null;
        }

        if (deleted == SourceDelete.Again)
        {
            _retries.Add(fill.KeyName, _p.Clock.GetUtcNow() + _options.RetryLife, _ => RetrySourceDeleteAsync(fill.L, fill.Move), deletesSource: true);
        }

        return WriteResult.UnknownWithin(_p.SettleWithin());
    }

    private async Task<bool> RetrySourceDeleteAsync(string l, MoveMark move)
    {
        using var unit = _p.Plane.Enter(_p.Group, promotion: false);
        if (unit is null)
        {
            return false;
        }

        var deleted = SourceDeleteUnder(unit, move) ?? await DeleteFilledSourceAsync(l, move, unit).ConfigureAwait(false);
        if (deleted == SourceDelete.Kept)
        {
            Count(RouterTelemetry.KeyMoveRetrySuperseded);
        }

        return deleted != SourceDelete.Again;
    }

    private async ValueTask<SourceDelete> DeleteFilledSourceAsync(string l, MoveMark move, AdmittedUnit unit)
    {
        try
        {
            while (true)
            {
                if (_p.Source is not { } source || !source.IsConnected())
                {
                    return SourceDelete.Again;
                }

                if (await DeleteOlderSourceAsync(source, l, unit, KeyMoveMode.Copying).ConfigureAwait(false) != MoveScripts.IdentityMismatch)
                {
                    return SourceDelete.Gone;
                }

                if (!unit.Readmit())
                {
                    return SourceDelete.Again;
                }

                if (SourceDeleteUnder(unit, move) is { } settled)
                {
                    return settled;
                }
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return SourceDelete.Again;
        }
    }

    // Null when L is still the older copy under the identity of the unit. On the way back it can be the only copy, in a later move it can be newer, and the sweep of done has deleted it.
    private SourceDelete? SourceDeleteUnder(AdmittedUnit unit, MoveMark move)
    {
        var plan = PlanFor(write: true);
        if (plan.Act?.Id != unit.Id || plan.Mode is KeyMoveMode.Wait or KeyMoveMode.Unavailable)
        {
            return SourceDelete.Again;
        }

        if (KeyMovePlanning.RunsOnStandardCopy(plan))
        {
            return SourceDelete.Gone;
        }

        if (plan.Mode is not (KeyMoveMode.Copying or KeyMoveMode.Copied or KeyMoveMode.Done))
        {
            return SourceDelete.Kept;
        }

        var present = MoveMark.Of(plan, unit);
        if (present.IsSameAs(move))
        {
            return null;
        }

        return present.Run is null && move.Run is not null ? SourceDelete.Again : SourceDelete.Kept;
    }

    private async ValueTask<long> FillScriptAsync(FillAttempt fill)
    {
        var (data, l, n, staging, expireAt, unit) = (fill.Data, fill.L, fill.N, fill.Staging, fill.ExpireAt, fill.Unit);
        return fill.Mode switch
        {
            KeyMoveMode.Preparing or KeyMoveMode.Switching => await data.Scripts.FillHashUntilAsync(Key(l), ControlOf(data, l), staging, unit.Id, expireAt, null).ConfigureAwait(false),
            KeyMoveMode.Done => await data.Scripts.FillHashUntilAsync(Key(n), ControlOf(data, n), staging, fill.RecordId ?? unit.Id, expireAt, null).ConfigureAwait(false),
            KeyMoveMode.ReverseS3 or KeyMoveMode.ReverseS4 => await data.Scripts.FillHashUntilAsync(Key(l), ControlOf(data, l), staging, unit.Id, expireAt, new FenceBump(data.Names.ReverseFence(l), MoveScripts.NewNonce(), FenceTtlMs)).ConfigureAwait(false),

            // copying and copied, and returning, whose Src is N: G refuses forward promoters on lagging nodes.
            _ => await data.Scripts.FillHashUntilAsync(Key(n), ControlOf(data, n), staging, unit.Id, expireAt, new FenceBump(data.Names.ForwardFence(n), MoveScripts.NewNonce(), FenceTtlMs)).ConfigureAwait(false),
        };
    }

    // The script's answer: only a published fill commits; a lost fill hands back the stored hash.
    private async ValueTask<(WriteResult Result, bool Rerun)> JudgeFillAsync(FillAttempt fill, long code, HashFillBox<T>? box, CancellationToken cancellationToken)
    {
        if (code == MoveScripts.IdentityMismatch)
        {
            await DiscardStagingAsync(fill).ConfigureAwait(false);
            // Re-admitted or not, the fill runs again: one the gate refused reads the state first.
            _ = fill.Unit.Readmit();
            return (default, true);
        }

        if (code == MoveScripts.DestinationExists)
        {
            // The fill lost: the hash that is stored is returned and kept under the fill mark.
            if (box is not null)
            {
                await RecordLostFillAsync(fill, box, cancellationToken).ConfigureAwait(false);
            }

            return (WriteOutcome.NotSent, false);
        }

        if (code != MoveScripts.Published)
        {
            // The deadline had passed, or the staging key was gone, which only an expiry does: nothing was written.
            await DiscardStagingAsync(fill).ConfigureAwait(false);
            return (WriteOutcome.NotSent, false);
        }

        return (WriteOutcome.Committed, false);
    }

    private async ValueTask RecordLostFillAsync(FillAttempt fill, HashFillBox<T> box, CancellationToken cancellationToken)
    {
        var held = fill.InPlace
            ? HashReads<T>.Interpret(await _reads.SnapAsync(fill.Data, fill.L, replica: false, SchedulePointStep.ReadSource, cancellationToken).ConfigureAwait(false), _p.InPlace)
            : HashReads<T>.Interpret(await _reads.SnapAsync(fill.Data, fill.N, replica: false, SchedulePointStep.ReadDestinationOnMaster, cancellationToken).ConfigureAwait(false), _p.Standard, authoritativeNull: true);
        KeepFillWinner(box, held);
    }

    // What names a move to a waiting delete: its run, which lasts until L takes writes again, or the identity where the node knows no run.
    private readonly record struct MoveMark(string Id, string? Run)
    {
        public static MoveMark Of(KeyMovePlan plan, AdmittedUnit unit) => new(unit.Id, plan.Act?.Run);

        public bool IsSameAs(MoveMark other) => Id == other.Id || (Run is not null && Run == other.Run);
    }

    private readonly record struct FillAttempt(KeyMoveData Data, string L, string N, RedisKey Staging, long ExpireAt, KeyMoveMode Mode, AdmittedUnit Unit)
    {
        public bool InPlace => LandsInPlace(Mode);

        public required string KeyName { get; init; }

        public string? RecordId { get; init; }

        /// <summary>The move that the fill was made in, whose end is the end of a waiting delete of L.</summary>
        public required MoveMark Move { get; init; }

        /// <summary>The box of a fill that lands on N beside an L that the read before it could not decode; null for any other.</summary>
        public HashFillBox<T>? Hiding { get; init; }
    }
}
