using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

internal sealed partial class KeyMoveClient<T>
{
    public ValueTask<PathRead<T>> ReadAsync(string key, CancellationToken cancellationToken)
    {
        if (_p.SourceLayout is not null)
        {
            return ReadAdmittedSourceAsync(key, static (self, callerKey, plan, token) => self.ReadSourceForPlanAsync(callerKey, plan, token), PathRead<T>.Of(ReadOutcome.Unavailable), cancellationToken);
        }

        var plan = PlanFor(write: false);
        if (plan.Mode == KeyMoveMode.Plain)
        {
            return _plain.ReadAsync(key, cancellationToken);
        }

        return ReadManagedAsync(key, plan, cancellationToken);
    }

    internal ValueTask<PathRead<T>> ConfirmSourceFallbackAsync(string key, CancellationToken token) =>
        ReadAdmittedSourceAsync(key, static (self, callerKey, plan, ct) => self.ConfirmSourceForPlanAsync(callerKey, plan, ct), PathRead<T>.Of(ReadOutcome.Unavailable), token);

    private static async Task<RedisValue?> ReadFillFenceAsync(KeyMoveData data, RedisKey fence)
    {
        try
        {
            return await data.Db.StringGetAsync(fence, Master).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or RedisCommandException)
        {
            return null;
        }
    }

    private ValueTask<PathRead<T>> ReadSourceForPlanAsync(string key, KeyMovePlan plan, CancellationToken token) =>
        plan.Mode == KeyMoveMode.Plain ? _p.Plain.ReadAsync(key, token) : ReadWithFillFenceAsync(key, plan, token);

    private async ValueTask<PathRead<T>> ConfirmSourceForPlanAsync(string key, KeyMovePlan plan, CancellationToken token)
    {
        if (plan.Mode == KeyMoveMode.Plain)
        {
            return await _p.Plain.ReadAsync(key, token).ConfigureAwait(false);
        }

        if (plan.Mode is KeyMoveMode.Preparing or KeyMoveMode.Switching)
        {
            return Interpret(await SourceSnapAsync(key, SchedulePointStep.ReadSource, token).ConfigureAwait(false), Source.Codec);
        }

        return (await ReadUnionAsync(key, plan.Mode != KeyMoveMode.Done, token, masterOnly: true).ConfigureAwait(false)).Read;
    }

    private async ValueTask<PathRead<T>> ReadWithFillFenceAsync(string key, KeyMovePlan plan, CancellationToken token)
    {
        var read = await ReadManagedAsync(key, plan, token).ConfigureAwait(false);
        return await ObserveStaleForFillAsync(key, read, plan, token).ConfigureAwait(false);
    }

    private async ValueTask<PathRead<T>> ObserveStaleForFillAsync(string key, PathRead<T> read, KeyMovePlan plan, CancellationToken token)
    {
        if (read.Stale?.MoveToken is null || Data is not { } data)
        {
            return read;
        }

        // Read the fence first, then sample the row that will be exposed to the factory.
        // If a write changed the fence between these reads, the fill will refuse that observation.
        var inPlace = read.Stale.MoveSide == MoveSide.InPlace;
        var standard = Standard(key);
        var keys = inPlace ? ReverseFenced(data, key) : Fenced(data, standard);
        var fence = await ReadFillFenceAsync(data, keys.Fence).ConfigureAwait(false);
        if (fence is null)
        {
            return read;
        }

        var current = inPlace
            ? Interpret(await SourceSnapAsync(key, SchedulePointStep.ReadSource, token).ConfigureAwait(false), Source.Codec)
            : Interpret(await SnapAsync(standard, replica: false, SchedulePointStep.ReadDestinationOnMaster, token).ConfigureAwait(false), _p.Standard, authoritativeNull: true);
        return current.Stale is { } stale ? current with { Stale = stale with { MoveFence = fence, MoveIdentity = plan.Act?.Id } } : current;
    }

    private async ValueTask<PathRead<T>> ReadManagedAsync(string key, KeyMovePlan plan, CancellationToken cancellationToken)
    {
        var run = 0;
        var caughtUp = false;
        while (true)
        {
            var step = plan.Mode switch
            {
                KeyMoveMode.Preparing => await ReadInPlaceOnlyAsync(key, plan, cancellationToken).ConfigureAwait(false),
                KeyMoveMode.Copying => await PromoteAsync(key, plan, cancellationToken).ConfigureAwait(false),
                KeyMoveMode.Done => await ReadUnionAsync(key, withSource: false, cancellationToken).ConfigureAwait(false),
                KeyMoveMode.Switching => await ReadInPlaceOnlyAsync(key, plan, cancellationToken).ConfigureAwait(false),
                _ when KeyMovePlanning.PromotesReverse(plan) => await ReadReverseAsync(key, plan, cancellationToken).ConfigureAwait(false),
                _ => await ReadUnionAsync(key, withSource: true, cancellationToken).ConfigureAwait(false),
            };
            if (!step.Rerun)
            {
                return step.Read;
            }

            Count(IdentityRerun);
            if (run++ >= _options.MaxReruns)
            {
                return PathRead<T>.Of(ReadOutcome.Unavailable);
            }

            (plan, caughtUp) = await ReplanAsync(plan, caughtUp, cancellationToken).ConfigureAwait(false);

            if (plan.Mode == KeyMoveMode.Plain)
            {
                return await _plain.ReadAsync(key, cancellationToken).ConfigureAwait(false);
            }

            run++;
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

    // preparing and switching read only L before promotion starts. On a NoOrigin miss, check the identity before returning because promotion may have moved the key.
    private async ValueTask<ReadStep<T>> ReadInPlaceOnlyAsync(string key, KeyMovePlan plan, CancellationToken cancellationToken)
    {
        var snap = await SourceSnapAsync(key, SchedulePointStep.ReadSource, cancellationToken).ConfigureAwait(false);
        var read = Interpret(snap, Source.Codec);
        if (read.Kind != ReadOutcome.Absent || !_p.NoOrigin || Data is null)
        {
            return ReadStep<T>.Of(read);
        }

        string? id;
        try
        {
            await At(SchedulePointStep.ControlCheck).ConfigureAwait(false);
            id = await Source.ControlIdAsync(key).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            // The state of the key cannot be read: the blind rule, union N-first without promotion.
            return await ReadUnionAsync(key, withSource: true, cancellationToken).ConfigureAwait(false);
        }

        // A record that is absent or lost is not "unchanged": it follows the unreadable branch, the blind union rule.
        if (id is null)
        {
            return await ReadUnionAsync(key, withSource: true, cancellationToken).ConfigureAwait(false);
        }

        return id != plan.Act?.Id ? ReadStep<T>.Again : ReadStep<T>.Of(read);
    }

    // In copying-back, read N on the master, serve a hit, then promote it to L in the same unit. A miss reads L without re-reading: reverse promoters publish L before deleting N.
    private async ValueTask<ReadStep<T>> ReadReverseAsync(string key, KeyMovePlan plan, CancellationToken cancellationToken)
    {
        var standard = Interpret(await SnapAsync(Standard(key), replica: false, SchedulePointStep.ReadDestinationOnMaster, cancellationToken).ConfigureAwait(false), _p.Standard, authoritativeNull: true);
        return await ReadReverseFromStandardAsync(key, plan, standard, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask<ReadStep<T>> ReadReverseFromStandardAsync(string key, KeyMovePlan plan, PathRead<T> standard, CancellationToken cancellationToken)
    {
        if (standard.Kind == ReadOutcome.Found || standard.Stale is not null)
        {
            var promoted = await PromoteReverseAsync(key, plan, cancellationToken).ConfigureAwait(false);
            if (promoted && standard.Stale is not null)
            {
                var inPlace = await SourceSnapAsync(key, SchedulePointStep.ReadSource, cancellationToken).ConfigureAwait(false);
                return ReadStep<T>.Of(Interpret(inPlace, Source.Codec));
            }

            return ReadStep<T>.Of(standard);
        }

        if (!standard.FallsThrough)
        {
            return ReadStep<T>.Of(standard);
        }

        // No negative hint here: a miss does no promotion work for a hint to save, and a hint would skip the read of an L that a reverse writer has just set.
        return ReadStep<T>.Of(Interpret(await SourceSnapAsync(key, SchedulePointStep.ReadSource, cancellationToken).ConfigureAwait(false), Source.Codec));
    }

    // The value read is served whatever the promotion ends with; a promotion that does not finish is left to a later read or the mover.
    private async ValueTask<bool> PromoteReverseAsync(string key, KeyMovePlan plan, CancellationToken cancellationToken) =>
        !_p.KeepsStandard && (await MoveBackAsync(key, plan, replaces: false, cancellationToken).ConfigureAwait(false)).Kind == PromotionKind.Promoted;

    // One admitted move of N to L; readmitted tells that the state moved on and the caller plans again.
    private async ValueTask<PromotionResult<T>> MoveBackAsync(string key, KeyMovePlan plan, bool replaces, CancellationToken cancellationToken)
    {
        try
        {
            if (!_p.CanMoveBack(key))
            {
                return PromotionResult<T>.Of(PromotionKind.Unmappable);
            }

            var (admitted, replan) = await AdmitAsync(promotion: true, plan.Act?.Id, cancellationToken).ConfigureAwait(false);
            using var unit = admitted;
            if (unit is null || Data is not { } data)
            {
                return new PromotionResult<T>(PromotionKind.Unavailable, Readmitted: replan);
            }

            for (var attempt = 0; attempt <= _options.MaxFenceRetries; attempt++)
            {
                var result = replaces
                    ? await _reversePromotion.RunForReplaceAsync(key, unit, data, attempt, cancellationToken).ConfigureAwait(false)
                    : await _reversePromotion.RunAsync(key, null, unit, data, attempt, AlwaysOwned.Instance, cancellationToken).ConfigureAwait(false);
                if (result.Kind != PromotionKind.Restart)
                {
                    return result;
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException && ex is not OutOfMemoryException)
        {
            _ = ex;
        }

        return new PromotionResult<T>(PromotionKind.Unavailable);
    }

    // N on a replica, N on the master, then L and N on the master again: a replica miss is never a miss before the primary agrees, and forward N is the destination.
    private async ValueTask<ReadStep<T>> ReadUnionAsync(string key, bool withSource, CancellationToken cancellationToken, bool masterOnly = false)
    {
        var n = Standard(key);
        if (!masterOnly)
        {
            var first = Interpret(await SnapAsync(n, replica: true, SchedulePointStep.ReadDestination, cancellationToken).ConfigureAwait(false), _p.Standard, authoritativeNull: true);
            if (!first.FallsThrough)
            {
                return ReadStep<T>.Of(first);
            }
        }

        var master = Interpret(await SnapAsync(n, replica: false, SchedulePointStep.ReadDestinationOnMaster, cancellationToken).ConfigureAwait(false), _p.Standard, authoritativeNull: true);
        if (!master.FallsThrough || !withSource)
        {
            return ReadStep<T>.Of(master);
        }

        var source = Interpret(await SourceSnapAsync(key, SchedulePointStep.ReadSource, cancellationToken).ConfigureAwait(false), Source.Codec);
        if (source.Kind != ReadOutcome.Absent)
        {
            return ReadStep<T>.Of(source);
        }

        var latest = Interpret(await SnapAsync(n, replica: false, SchedulePointStep.ReadDestinationOnMaster, cancellationToken).ConfigureAwait(false), _p.Standard, authoritativeNull: true);
        return ReadStep<T>.Of(latest.FallsThrough && latest.Stale is null && source.Stale is not null ? source : latest);
    }
}
