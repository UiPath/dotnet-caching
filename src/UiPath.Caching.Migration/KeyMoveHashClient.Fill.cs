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

        return FillManagedAsync(key, fields, options, stored, plan, cancellationToken);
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

    private static bool LandsBesideSource(KeyMovePlan plan) =>
        plan.Mode is KeyMoveMode.Copying or KeyMoveMode.Copied or KeyMoveMode.ReverseS1 || (plan.Mode == KeyMoveMode.Done && !RunsOnStandardCopy(plan));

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
            if (await LosesToStandardAsync(key, plan.Mode, box, cancellationToken).ConfigureAwait(false))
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

            if (await NextPlanAsync(unit, cancellationToken).ConfigureAwait(false) is not { } next)
            {
                return WriteOutcome.NotSent;
            }

            plan = next;
        }
    }

    // In copying-back and copied-back N outranks L, and nothing writes N again: a fill of L beside an N that reads stop at would be read by nobody, and its move would replace it.
    private async ValueTask<bool> LosesToStandardAsync(string key, KeyMoveMode mode, HashFillBox<T>? box, CancellationToken cancellationToken)
    {
        if (mode is not (KeyMoveMode.ReverseS3 or KeyMoveMode.ReverseS4))
        {
            return false;
        }

        var held = HashReads<T>.Interpret(await _reads.SnapAsync(_p.Destination, Standard(key), replica: false, SchedulePointStep.ReadDestinationOnMaster, cancellationToken).ConfigureAwait(false), _p.Standard, authoritativeNull: true);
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
        var fill = new FillAttempt(data, l, n, staging, expireAt, plan.Mode, unit) { KeyName = key, MoveId = plan.Act?.MoveId, HidesSource = box is { ObservedUnreadable: true } && LandsBesideSource(plan) };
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
            if (fill.ExpireAt != MoveScripts.NoExpiry && _p.Clock.GetUtcNow().ToUnixTimeMilliseconds() >= fill.ExpireAt)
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
        if (fill.HidesSource && !_p.NoOrigin)
        {
            if (_p.Source is not { } source || !source.IsConnected())
            {
                await DiscardStagingAsync(fill).ConfigureAwait(false);
                return (0, WriteOutcome.NotSent);
            }

            if (await DeleteOlderSourceAsync(source, fill.L, fill.Unit, fill.Mode).ConfigureAwait(false) == MoveScripts.IdentityMismatch)
            {
                return (MoveScripts.IdentityMismatch, null);
            }
        }

        var code = await FillScriptAsync(fill).ConfigureAwait(false);
        return (code, code == MoveScripts.Published && fill.HidesSource && _p.NoOrigin ? await FinishOverSourceAsync(fill).ConfigureAwait(false) : null);
    }

    // Null when L is gone. The retry runs after this unit has left, so it admits its own.
    private async ValueTask<WriteResult?> FinishOverSourceAsync(FillAttempt fill)
    {
        var deleted = await DeleteFilledSourceAsync(fill.L, fill.MoveId, fill.Unit).ConfigureAwait(false);
        if (deleted == SourceDelete.Gone)
        {
            return null;
        }

        if (deleted == SourceDelete.Again)
        {
            _retries.Add(fill.KeyName, _p.Clock.GetUtcNow() + _options.RetryLife, _ => RetrySourceDeleteAsync(fill.L, fill.MoveId), deletesSource: true);
        }

        return WriteResult.UnknownWithin(_p.SettleWithin());
    }

    private async Task<bool> RetrySourceDeleteAsync(string l, long? moveId)
    {
        using var unit = _p.Plane.Enter(_p.Group, promotion: false);
        if (unit is null)
        {
            return false;
        }

        var deleted = SourceDeleteUnder(unit, moveId) ?? await DeleteFilledSourceAsync(l, moveId, unit).ConfigureAwait(false);
        if (deleted == SourceDelete.Kept)
        {
            Count(RouterTelemetry.KeyMoveRetrySuperseded);
        }

        return deleted != SourceDelete.Again;
    }

    private async ValueTask<SourceDelete> DeleteFilledSourceAsync(string l, long? moveId, AdmittedUnit unit)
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

                if (SourceDeleteUnder(unit, moveId) is { } settled)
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
    private SourceDelete? SourceDeleteUnder(AdmittedUnit unit, long? moveId)
    {
        var plan = PlanFor(write: true);
        var present = plan.Act?.MoveId;
        if (plan.Act?.Id != unit.Id || plan.Mode is KeyMoveMode.Wait or KeyMoveMode.Unavailable || (present is null && moveId is not null))
        {
            return SourceDelete.Again;
        }

        if (present != moveId)
        {
            return SourceDelete.Kept;
        }

        return plan.Mode switch
        {
            KeyMoveMode.Copying or KeyMoveMode.Copied => null,
            KeyMoveMode.Done => RunsOnStandardCopy(plan) ? SourceDelete.Gone : null,
            _ => SourceDelete.Kept,
        };
    }

    private async ValueTask<long> FillScriptAsync(FillAttempt fill)
    {
        var (data, l, n, staging, expireAt, unit) = (fill.Data, fill.L, fill.N, fill.Staging, fill.ExpireAt, fill.Unit);
        return fill.Mode switch
        {
            KeyMoveMode.Preparing or KeyMoveMode.Switching => await data.Scripts.FillHashUntilAsync(Key(l), ControlOf(data, l), staging, unit.Id, expireAt, null).ConfigureAwait(false),
            KeyMoveMode.Done => await data.Scripts.FillHashUntilAsync(Key(n), ControlOf(data, n), staging, unit.Id, expireAt, null).ConfigureAwait(false),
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

    private readonly record struct FillAttempt(KeyMoveData Data, string L, string N, RedisKey Staging, long ExpireAt, KeyMoveMode Mode, AdmittedUnit Unit)
    {
        public bool InPlace => LandsInPlace(Mode);

        public required string KeyName { get; init; }

        /// <summary>The move that the fill was made in, which ends a waiting delete of L.</summary>
        public long? MoveId { get; init; }

        /// <summary>The fill lands on N beside an L that the read before it could not decode.</summary>
        public bool HidesSource { get; init; }
    }
}
