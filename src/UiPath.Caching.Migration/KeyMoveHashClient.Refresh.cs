using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

internal sealed partial class KeyMoveHashClient<T>
{
    // What reads make of N: they stop at it, or there is no hash in L; they go past it to L; or there is no key.
    private enum StandardSide
    {
        Serves,
        PassedOver,
        Missing,
    }

    /// <summary>The refresh that sets the expiry only, as the library's expiry overloads do: the metadata the hash holds stays.</summary>
    public ValueTask<WriteResult> RefreshAsync(string key, CacheExpiry expiry, CancellationToken cancellationToken) =>
        RefreshCoreAsync(key, expiry, null, withOptions: false, cancellationToken);

    /// <summary>The refresh with options, as the library's options overload does: null metadata clears the metadata the hash holds, and others replace it.</summary>
    public ValueTask<WriteResult> RefreshAsync(string key, CacheExpiry expiry, IDictionary<string, string?>? metadata, CancellationToken cancellationToken) =>
        RefreshCoreAsync(key, expiry, metadata, withOptions: true, cancellationToken);

    // 1 refreshed, 0 the hash is not there, -1 the identity changed: re-admitted or not, the refresh runs again, and one the gate refused reads the state first.
    private static (WriteResult Result, bool Again) Judged(long code, AdmittedUnit unit) => code switch
    {
        MoveScripts.IdentityMismatch => Mismatched(unit),
        0 => (WriteOutcome.NotSent, false),
        _ => (WriteOutcome.Committed, false),
    };

    private static (WriteResult Result, bool Again) Mismatched(AdmittedUnit unit)
    {
        _ = unit.Readmit();
        return (WriteOutcome.NotSent, true);
    }

    private static HashMetadataClear MetadataClear(bool clearing, bool cachesNulls)
    {
        if (!clearing)
        {
            return HashMetadataClear.Keep;
        }

        return cachesNulls ? HashMetadataClear.Mark : HashMetadataClear.Remove;
    }

    private async ValueTask<WriteResult> RefreshCoreAsync(string key, CacheExpiry expiry, IDictionary<string, string?>? metadata, bool withOptions, CancellationToken cancellationToken)
    {
        var plan = PlanFor(write: true);
        if (plan.Mode == KeyMoveMode.Plain)
        {
            return await PlainRefreshAsync(key, expiry, metadata, withOptions, cancellationToken).ConfigureAwait(false);
        }

        ThrowIfNoOriginReturning(plan.Mode);
        if (RefreshMetadataRefused(metadata, plan))
        {
            return WriteOutcome.NotSent;
        }

        var at = expiry.Deadline ?? (expiry.Relative is { } span ? _p.Clock.ToDateTimeOffset(span) : throw new ArgumentException("The router resolves the default life before a refresh.", nameof(expiry)));

        // A life that is a count below 1 ms is a delete.
        if ((long)Math.Ceiling((at - _p.Clock.GetUtcNow()).TotalMilliseconds) < 1)
        {
            return await RemoveAsync(key, cancellationToken).ConfigureAwait(false);
        }

        return await RefreshManagedAsync(key, at.ToUnixTimeMilliseconds(), metadata, withOptions, plan, run: -1, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask<WriteResult> RefreshManagedAsync(string key, long at, IDictionary<string, string?>? metadata, bool withOptions, KeyMovePlan plan, int run, CancellationToken cancellationToken)
    {
        while (true)
        {
            run++;
            plan = await SettleWaitAsync(plan, cancellationToken).ConfigureAwait(false);
            if (plan.Mode == KeyMoveMode.Plain)
            {
                return await PlainRefreshAsync(key, CacheExpiry.At(DateTimeOffset.FromUnixTimeMilliseconds(at)), metadata, withOptions, cancellationToken).ConfigureAwait(false);
            }

            ThrowIfNoManagedWrite(plan.Mode);
            var (admitted, replan) = Admit(promotion: false, plan.Act?.Id);
            if (replan)
            {
                plan = await ReplanAfterAdmissionAsync(run, cancellationToken).ConfigureAwait(false);
                continue;
            }

            using var unit = admitted ?? throw Unavailable();
            var (result, again) = await RefreshOnceAsync(key, at, metadata, withOptions, plan, unit, cancellationToken).ConfigureAwait(false);
            if (!again)
            {
                return result;
            }

            // The identity changed, or the key moved: the refresh runs again under the rules in force.
            Count(RouterTelemetry.KeyMoveIdentityRerun);
            if (run >= _options.MaxReruns || await NextPlanAsync(unit, key, cancellationToken).ConfigureAwait(false) is not { } next)
            {
                return result;
            }

            plan = next;
            if (result.Outcome == WriteOutcome.Unknown)
            {
                break;
            }
        }

        return await RefreshAfterDeleteAsync(key, at, metadata, withOptions, plan, run, cancellationToken).ConfigureAwait(false);
    }

    // L is deleted, so a refresh that refreshes nothing from here on is half done.
    private async ValueTask<WriteResult> RefreshAfterDeleteAsync(string key, long at, IDictionary<string, string?>? metadata, bool withOptions, KeyMovePlan plan, int run, CancellationToken cancellationToken)
    {
        try
        {
            return AfterDelete(await RefreshManagedAsync(key, at, metadata, withOptions, plan, run, cancellationToken).ConfigureAwait(false), deleted: true);
        }
        catch (CacheUnavailableException)
        {
            return Typed(WriteOutcome.Unknown);
        }
    }

    private WriteResult AfterDelete(WriteResult result, bool deleted) => deleted && result.Outcome == WriteOutcome.NotSent ? Typed(WriteOutcome.Unknown) : result;

    // The result of a run that is to be repeated is NotSent, or Unknown once it deleted L.
    private (WriteResult Result, bool Again) AfterDelete((WriteResult Result, bool Again) refreshed, bool deleted) => (AfterDelete(refreshed.Result, deleted), refreshed.Again);

    private async ValueTask<(WriteResult Result, bool Again)> RefreshOnceAsync(string key, long at, IDictionary<string, string?>? metadata, bool withOptions, KeyMovePlan plan, AdmittedUnit unit, CancellationToken cancellationToken)
    {
        if (RefreshMetadataRefused(metadata, plan) || !TryEncodeMetadata(metadata, out var written))
        {
            return (WriteOutcome.NotSent, false);
        }

        var inPlace = LandsInPlace(plan.Mode);
        var data = inPlace ? _p.Source : _p.Destination;
        if (cancellationToken.IsCancellationRequested || data is null || !data.IsConnected())
        {
            return (WriteOutcome.NotSent, false);
        }

        var l = InPlace(key);
        var n = Standard(key);

        // The options refresh with no metadata clears what the side holding the hash keeps, atomically with the expiry: where the library caches nulls it leaves the empty marker, as its own refresh does. An in-place foreign format has no metadata to clear.
        var clearing = withOptions && written is null;
        var clearOfN = MetadataClear(clearing, _p.Standard.CachesNulls);
        var clearOfL = MetadataClear(clearing && _p.InPlace.CarriesMetadata, _p.InPlace.CachesNulls);
        try
        {
            switch (plan.Mode)
            {
                case KeyMoveMode.Preparing:
                case KeyMoveMode.Switching:
                    return Judged(await ExpireAsync(data, l, unit, at, null, clearOfL).ConfigureAwait(false), unit);
                case KeyMoveMode.Done:
                    var (stopped, _, deleted) = await ClearUnsweptSourceAsync(key, plan, unit, data, cancellationToken).ConfigureAwait(false);
                    if (stopped is { } early)
                    {
                        return early;
                    }

                    return AfterDelete(Judged(await ExpireAsync(data, n, unit, at, null, clearOfN, written, plan.RecordId).ConfigureAwait(false), unit), deleted);
                case KeyMoveMode.Copied when !_p.Plane.KeepsSourceFallback(_p.Group, _p.CacheId):
                    return Judged(await ExpireAsync(data, n, unit, at, ForwardFence(data, n), clearOfN).ConfigureAwait(false), unit);
                case KeyMoveMode.ReverseS1:
                    return await RefreshReturningAsync(key, at, clearOfN, clearOfL, unit, data, cancellationToken).ConfigureAwait(false);
                case KeyMoveMode.ReverseS3:
                case KeyMoveMode.ReverseS4:
                    return await RefreshReverseAsync(key, at, clearOfL, unit, data, cancellationToken).ConfigureAwait(false);
                default:
                    return await RefreshForwardAsync(key, at, clearOfN, unit, data, plan.Mode, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            // The extension may have applied.
            return (Typed(WriteOutcome.Unknown), false);
        }
    }

    // In copying and copied, acknowledge a refresh only when it lands on N. Never extend L: a field delete can make oversized or corrupt L promotable. A promoter holding its earlier expiry would publish that expiry and delete L.
    // N is refreshed, or in copying the hash is promoted and N is asked again, after every promotion including the last. A hash that cannot be promoted (above the caps or unreadable), or whose promotion does not finish, is not sent.
    private async ValueTask<(WriteResult Result, bool Again)> RefreshForwardAsync(string key, long at, HashMetadataClear clear, AdmittedUnit unit, KeyMoveData data, KeyMoveMode mode, CancellationToken cancellationToken)
    {
        var n = Standard(key);
        var promotions = mode == KeyMoveMode.Copied ? 0 : MaxEnsureAttempts;
        while (true)
        {
            var (stopped, standard, deleted) = await ClearOlderSourceAsync(key, mode, unit, data, cancellationToken).ConfigureAwait(false);
            if (stopped is { } result)
            {
                return result;
            }

            if (standard == StandardSide.PassedOver)
            {
                return (WriteOutcome.NotSent, false);
            }

            if (standard == StandardSide.Serves || promotions-- == 0)
            {
                return AfterDelete(Judged(await ExpireAsync(data, n, unit, at, ForwardFence(data, n), clear).ConfigureAwait(false), unit), deleted);
            }

            var promoted = await _promotion.PromoteAsync(key, HashPromotionFlavour.Ensure, cancellationToken).ConfigureAwait(false);
            switch (promoted.Status)
            {
                case HashPromotionStatus.Replan:
                    return (WriteOutcome.NotSent, true);
                case HashPromotionStatus.Unavailable:
                case HashPromotionStatus.TooLarge:
                case HashPromotionStatus.Unreadable:
                    return (WriteOutcome.NotSent, false);
            }
        }
    }

    // A reverse promotion can replace L even if it already exists. Finish moving N before refreshing L, then bump the fence so a promotion that read N earlier cannot publish over the refresh.
    private async ValueTask<(WriteResult Result, bool Again)> RefreshReverseAsync(string key, long at, HashMetadataClear clear, AdmittedUnit unit, KeyMoveData data, CancellationToken cancellationToken)
    {
        var l = InPlace(key);
        var present = await _reads.ExistsAsync(_p.Destination, Standard(key), SchedulePointStep.ProbeSource, cancellationToken).ConfigureAwait(false);
        if (present == false)
        {
            return Judged(await ExpireAsync(data, l, unit, at, ReverseFence(data, l), clear).ConfigureAwait(false), unit);
        }

        if (present is null)
        {
            return (WriteOutcome.NotSent, false);
        }

        for (var attempt = 0; attempt < MaxEnsureAttempts; attempt++)
        {
            var promoted = await _reversePromotion.PromoteAsync(key, HashPromotionFlavour.Ensure, cancellationToken).ConfigureAwait(false);
            switch (promoted.Status)
            {
                case HashPromotionStatus.Replan:
                    return (WriteOutcome.NotSent, true);
                case HashPromotionStatus.Unavailable:
                case HashPromotionStatus.TooLarge:
                case HashPromotionStatus.Unreadable:
                    return (WriteOutcome.NotSent, false);
                case HashPromotionStatus.Complete:
                    return Judged(await ExpireAsync(data, l, unit, at, ReverseFence(data, l), clear).ConfigureAwait(false), unit);
            }

            await WaitForMoverAsync(promoted.Status, attempt, cancellationToken).ConfigureAwait(false);
        }

        return await IsMovedBackAsync(key, cancellationToken).ConfigureAwait(false)
            ? Judged(await ExpireAsync(data, l, unit, at, ReverseFence(data, l), clear).ConfigureAwait(false), unit)
            : (WriteOutcome.NotSent, false);
    }

    // An L that reads serve is refreshed itself; an extension lost against a concurrent replace is harmless.
    private async ValueTask<(WriteResult Result, bool Again)> RefreshReturningAsync(string key, long at, HashMetadataClear clearOfN, HashMetadataClear clearOfL, AdmittedUnit unit, KeyMoveData data, CancellationToken cancellationToken)
    {
        var (stopped, standard, deleted) = await ClearOlderSourceAsync(key, KeyMoveMode.ReverseS1, unit, data, cancellationToken).ConfigureAwait(false);
        if (stopped is { } result)
        {
            return result;
        }

        return standard != StandardSide.Serves && _p.Source is { } source
            ? Judged(await ExpireAsync(source, InPlace(key), unit, at, null, clearOfL).ConfigureAwait(false), unit)
            : AfterDelete(Judged(await ExpireAsync(data, Standard(key), unit, at, null, clearOfN).ConfigureAwait(false), unit), deleted);
    }

    // In done a node one stage behind still reads L once N ends, until the sweep has deleted it.
    private ValueTask<((WriteResult Result, bool Again)? Stopped, StandardSide Standard, bool Deleted)> ClearUnsweptSourceAsync(string key, KeyMovePlan plan, AdmittedUnit unit, KeyMoveData data, CancellationToken cancellationToken) =>
        KeyMovePlanning.RunsOnStandardCopy(plan) ? default : ClearOlderSourceAsync(key, plan.Mode, unit, data, cancellationToken);

    // Reads go on to L once N ends, so an L behind an N that reads stop at goes before N is refreshed, as in the other writes of these stages.
    private async ValueTask<((WriteResult Result, bool Again)? Stopped, StandardSide Standard, bool Deleted)> ClearOlderSourceAsync(string key, KeyMoveMode mode, AdmittedUnit unit, KeyMoveData data, CancellationToken cancellationToken)
    {
        var l = InPlace(key);
        var type = await _reads.TypeAsync(_p.Source, l, SchedulePointStep.ProbeSource, cancellationToken).ConfigureAwait(false);
        if (type is null || _p.Source is not { } source)
        {
            return ((WriteOutcome.NotSent, false), default, false);
        }

        // No read returns anything from an L of another type.
        if (type != RedisType.Hash)
        {
            return (null, StandardSide.Serves, false);
        }

        // Only with no origin does it matter whether the whole of N decodes.
        var snap = _p.NoOrigin
            ? await _reads.SnapAsync(data, Standard(key), replica: false, SchedulePointStep.ReadDestinationOnMaster, cancellationToken).ConfigureAwait(false)
            : await _reads.DecidingFieldAsync(data, Standard(key), _p.Standard, SchedulePointStep.ReadDestinationOnMaster, cancellationToken).ConfigureAwait(false);
        var standard = HashReads<T>.Interpret(snap, _p.Standard, authoritativeNull: true);
        var otherType = snap.Kind == ReadOutcome.Unreadable;
        if (standard.Kind == ReadOutcome.Unavailable || otherType)
        {
            return ((WriteOutcome.NotSent, false), default, false);
        }

        // With no origin, an L beside an N that does not decode may be the only copy that this node can read.
        if (standard.Kind == ReadOutcome.Unreadable && _p.NoOrigin)
        {
            return (null, StandardSide.Serves, false);
        }

        if (standard.FallsThrough)
        {
            return (null, snap.Kind == ReadOutcome.Absent ? StandardSide.Missing : StandardSide.PassedOver, false);
        }

        var deleted = await DeleteOlderSourceAsync(source, l, unit, mode).ConfigureAwait(false);
        return deleted == MoveScripts.IdentityMismatch
            ? (Mismatched(unit), default, false)
            : (null, StandardSide.Serves, deleted > 0);
    }

    // The first step of a write that leaves no older L behind N: in returning L goes under its fence. An L that is no hash any more stays, as no read returns anything from it.
    private async ValueTask<long> DeleteOlderSourceAsync(KeyMoveData source, string l, AdmittedUnit unit, KeyMoveMode mode)
    {
        if (mode == KeyMoveMode.ReverseS1)
        {
            await At(SchedulePointStep.Bump).ConfigureAwait(false);
            return await source.Scripts.BumpDeleteHashAsync(ReverseTarget(source, l), unit.Id, MoveScripts.NewNonce(), FenceTtlMs).ConfigureAwait(false);
        }

        await At(SchedulePointStep.SourceDelete).ConfigureAwait(false);
        return await source.Scripts.SourceDeleteHashAsync(Key(l), ControlOf(source, l), unit.Id).ConfigureAwait(false);
    }

    private FenceBump ForwardFence(KeyMoveData data, string n) => new(data.Names.ForwardFence(n), MoveScripts.NewNonce(), FenceTtlMs);

    private FenceBump ReverseFence(KeyMoveData data, string l) => new(data.Names.ReverseFence(l), MoveScripts.NewNonce(), FenceTtlMs);

    private ValueTask<WriteResult> PlainRefreshAsync(string key, CacheExpiry expiry, IDictionary<string, string?>? metadata, bool withOptions, CancellationToken cancellationToken) =>
        withOptions ? _p.Plain.RefreshAsync(key, expiry, metadata, cancellationToken) : _p.Plain.RefreshAsync(key, expiry, cancellationToken);

    // The metadata field has no checked form for a refresh while the keys move: nothing is sent, and the refusal is counted.
    private bool RefreshMetadataRefused(IDictionary<string, string?>? metadata, KeyMovePlan plan)
    {
        if (metadata is null || (plan.Mode is not (KeyMoveMode.Preparing or KeyMoveMode.Switching or KeyMoveMode.Copying or KeyMoveMode.Copied) && !KeyMovePlanning.IsReverseWrite(plan.Mode)))
        {
            return false;
        }

        CountRefusedMetadata();
        return true;
    }

    // Only a hash that has moved takes metadata, so it is stored in the format of the standard key.
    private bool TryEncodeMetadata(IDictionary<string, string?>? metadata, out byte[]? stored)
    {
        stored = null;
        try
        {
            stored = metadata is null ? null : _p.Standard.EncodeMetadata(metadata);
            return true;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return false;
        }
    }

    private async ValueTask<long> ExpireAsync(KeyMoveData data, string side, AdmittedUnit unit, long at, FenceBump? fence, HashMetadataClear clear = HashMetadataClear.Keep, byte[]? metadata = null, string? recordId = null)
    {
        await At(SchedulePointStep.HashExpire).ConfigureAwait(false);
        // A refresh to the end of time removes the expiry, as the library's does.
        at = at == DateTimeOffset.MaxValue.ToUnixTimeMilliseconds() ? MoveScripts.NoExpiry : at;
        return await data.Scripts.HashExpireAsync(Key(side), ControlOf(data, side), recordId ?? unit.Id, at, fence, clear, metadata).ConfigureAwait(false);
    }
}
