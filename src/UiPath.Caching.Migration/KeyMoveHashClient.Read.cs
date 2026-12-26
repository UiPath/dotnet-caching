using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

internal sealed partial class KeyMoveHashClient<T>
{
    public ValueTask<HashRead<T>> ReadAsync(string key, string[]? fields, CancellationToken cancellationToken)
    {
        var plan = PlanFor(write: false);
        return plan.Mode == KeyMoveMode.Plain ? _p.Plain.ReadAsync(key, fields, cancellationToken) : ReadManagedAsync(key, fields, plan, cancellationToken);
    }

    public async ValueTask<bool?> ContainsAsync(string key, CancellationToken cancellationToken)
    {
        if (!Moving)
        {
            return await _p.Plain.ContainsAsync(key, cancellationToken).ConfigureAwait(false);
        }

        return await RemainingLifeAsync(key).ConfigureAwait(false) is not null;
    }

    public async ValueTask<DateTimeOffset?> ExpireTimeAsync(string key, CancellationToken cancellationToken)
    {
        if (!Moving)
        {
            return await _p.Plain.ExpireTimeAsync(key, cancellationToken).ConfigureAwait(false);
        }

        return await RemainingLifeAsync(key).ConfigureAwait(false) is { } life && life >= 0 ? _p.Clock.GetUtcNow().AddMilliseconds(life) : null;
    }

    // The read plan checks N in done, L in preparing and switching, otherwise N, L, then N again. Read only life and existence, without decoding or promotion.
    private async ValueTask<long?> RemainingLifeAsync(string key)
    {
        var mode = PlanFor(write: false).Mode;
        var sourceOnly = mode is KeyMoveMode.Preparing or KeyMoveMode.Switching;
        var probes = sourceOnly || mode == KeyMoveMode.Done ? 1 : 3;
        try
        {
            for (var i = 0; i < probes; i++)
            {
                var inPlace = sourceOnly || i == 1;
                var data = LifeProbeData(inPlace);
                var sideKey = inPlace ? InPlace(key) : Standard(key);

                // A life is asked for first, and only a key with none is asked whether it exists.
                var life = await data.Db.KeyTimeToLiveAsync(Key(sideKey), Master).ConfigureAwait(false);
                if (life is { } span)
                {
                    return (long)Math.Ceiling(span.TotalMilliseconds);
                }

                if (await data.Db.KeyExistsAsync(Key(sideKey), Master).ConfigureAwait(false))
                {
                    return -1;
                }
            }

            return null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException and not CacheUnavailableException)
        {
            throw new CacheUnavailableException($"Cache '{_p.CacheId}' could not answer a read of the hash.", ex);
        }
    }

    private KeyMoveData LifeProbeData(bool inPlace)
    {
        var data = inPlace ? _p.Source : _p.Destination;
        if (data is null || !data.IsConnected())
        {
            throw new CacheUnavailableException($"Cache '{_p.CacheId}' could not answer a read of the hash.");
        }

        return data;
    }

    private async ValueTask<HashRead<T>> ReadManagedAsync(string key, string[]? fields, KeyMovePlan plan, CancellationToken cancellationToken)
    {
        var run = -1;
        var caughtUp = false;
        while (true)
        {
            run++;
            var step = plan.Mode switch
            {
                KeyMoveMode.Preparing or KeyMoveMode.Switching => await ReadInPlaceOnlyAsync(key, plan, fields, cancellationToken).ConfigureAwait(false),
                KeyMoveMode.Copying => await PromoteReadAsync(key, fields, cancellationToken).ConfigureAwait(false),
                KeyMoveMode.Done => await _reads.ReadUnionAsync(key, withSource: false, fields, cancellationToken).ConfigureAwait(false),
                _ when KeyMovePlanning.PromotesReverse(plan) => await ReadReverseAsync(key, fields, cancellationToken).ConfigureAwait(false),
                _ => await _reads.ReadUnionAsync(key, withSource: true, fields, cancellationToken).ConfigureAwait(false),
            };
            if (!step.Rerun)
            {
                return fields is null ? step.Read : step.Read.Only(fields);
            }

            Count(RouterTelemetry.KeyMoveIdentityRerun);
            if (run >= _options.MaxReruns)
            {
                return HashRead<T>.Of(ReadOutcome.Unavailable);
            }

            (plan, caughtUp) = await ReplanAsync(plan, caughtUp, cancellationToken).ConfigureAwait(false);

            if (plan.Mode == KeyMoveMode.Plain)
            {
                return await _p.Plain.ReadAsync(key, fields, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    // The plan of a rerun; rules behind the identity the records hold read the state once before it, reusing a read younger than the admission poll.
    private async ValueTask<(KeyMovePlan Plan, bool CaughtUp)> ReplanAsync(KeyMovePlan stale, bool caughtUp, CancellationToken cancellationToken)
    {
        var plan = PlanFor(write: false);
        if (caughtUp || !plan.SameIdentity(stale))
        {
            return (plan, caughtUp);
        }

        await _p.Plane.CatchUpAsync(_p.Group, _options.AdmissionPoll, cancellationToken).ConfigureAwait(false);
        return (PlanFor(write: false), true);
    }

    private async ValueTask<HashReadStep<T>> PromoteReadAsync(string key, string[]? fields, CancellationToken cancellationToken)
    {
        var promoted = await _promotion.PromoteAsync(key, HashPromotionFlavour.Read, fields, cancellationToken).ConfigureAwait(false);
        return promoted.Status == HashPromotionStatus.Replan ? HashReadStep<T>.Again : HashReadStep<T>.Of(promoted.Read);
    }

    // A reverse promoter publishes L before deleting N, so an N miss only needs one read of L and sets no hint.
    private async ValueTask<HashReadStep<T>> ReadReverseAsync(string key, string[]? fields, CancellationToken cancellationToken)
    {
        var snap = await _reads.SnapAsync(_p.Destination, Standard(key), replica: false, SchedulePointStep.ReadDestinationOnMaster, cancellationToken).ConfigureAwait(false);
        var standard = HashReads<T>.Interpret(snap, _p.Standard, authoritativeNull: true, fields: fields);
        if (standard.Kind == ReadOutcome.Found && !standard.Uncached && !_p.KeepsStandard)
        {
            _ = await _reversePromotion.PromoteAsync(key, HashPromotionFlavour.Ensure, cancellationToken).ConfigureAwait(false);
        }

        if (!standard.FallsThrough)
        {
            return HashReadStep<T>.Of(standard);
        }

        var inPlace = await _reads.SnapAsync(_p.Source, InPlace(key), replica: false, SchedulePointStep.ReadSource, cancellationToken).ConfigureAwait(false);
        return HashReadStep<T>.Of(HashReads<T>.Interpret(inPlace, _p.InPlace, fields: fields).OfInPlace(inPlace));
    }

    // preparing and switching read only L before promotion starts. A NoOrigin miss reads the identity first because promotion may have moved the key.
    private async ValueTask<HashReadStep<T>> ReadInPlaceOnlyAsync(string key, KeyMovePlan plan, string[]? fields, CancellationToken cancellationToken)
    {
        var data = _p.Source;
        var l = InPlace(key);
        var snap = await _reads.SnapAsync(data, l, replica: false, SchedulePointStep.ReadSource, cancellationToken).ConfigureAwait(false);
        var read = HashReads<T>.Interpret(snap, _p.InPlace, fields: fields).OfInPlace(snap);
        if (read.Kind != ReadOutcome.Absent || !_p.NoOrigin || data is null)
        {
            return HashReadStep<T>.Of(read);
        }

        string? id;
        try
        {
            await At(SchedulePointStep.ControlCheck).ConfigureAwait(false);
            id = await data.Db.HashGetAsync(ControlOf(data, l), "id", Master).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            // The state of the key cannot be read: the blind rule, union N-first without promotion.
            return await _reads.ReadUnionAsync(key, withSource: true, fields, cancellationToken).ConfigureAwait(false);
        }

        // A record that is absent or lost is not "unchanged": it follows the unreadable branch, the blind union rule.
        if (id is null)
        {
            return await _reads.ReadUnionAsync(key, withSource: true, fields, cancellationToken).ConfigureAwait(false);
        }

        return id != plan.Act?.Id ? HashReadStep<T>.Again : HashReadStep<T>.Of(read);
    }
}
