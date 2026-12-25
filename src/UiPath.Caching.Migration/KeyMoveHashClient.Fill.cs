using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

internal sealed partial class KeyMoveHashClient<T>
{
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

            var (result, rerun) = await FillOnceAsync(key, fields, options.Metadata, expireAt, plan.Mode, unit, box, cancellationToken).ConfigureAwait(false);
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

    private async ValueTask<(WriteResult Result, bool Rerun)> FillOnceAsync(string key, IDictionary<string, T?> fields, IDictionary<string, string?>? metadata, long expireAt, KeyMoveMode mode, AdmittedUnit unit, HashFillBox<T>? box, CancellationToken cancellationToken)
    {
        var inPlace = LandsInPlace(mode);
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
        var fill = new FillAttempt(data, l, n, staging, expireAt, mode, unit);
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

            return (await FillScriptAsync(fill).ConfigureAwait(false), null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            await DiscardStagingAsync(fill).ConfigureAwait(false);
            return (0, Typed(WriteOutcome.Unknown));
        }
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
    }
}
