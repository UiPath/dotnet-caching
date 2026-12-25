using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

internal sealed partial class KeyMoveHashClient<T>
{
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
        return (default, true);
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

        return await RefreshManagedAsync(key, at.ToUnixTimeMilliseconds(), metadata, withOptions, plan, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask<WriteResult> RefreshManagedAsync(string key, long at, IDictionary<string, string?>? metadata, bool withOptions, KeyMovePlan plan, CancellationToken cancellationToken)
    {
        var run = -1;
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

    private async ValueTask<(WriteResult Result, bool Again)> RefreshOnceAsync(string key, long at, IDictionary<string, string?>? metadata, bool withOptions, KeyMovePlan plan, AdmittedUnit unit, CancellationToken cancellationToken)
    {
        if (RefreshMetadataRefused(metadata, plan))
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
        var clearing = withOptions && metadata is null;
        var clearOfN = MetadataClear(clearing, _p.Standard.CachesNulls);
        var clearOfL = MetadataClear(clearing && _p.InPlace.CarriesMetadata, _p.InPlace.CachesNulls);
        try
        {
            switch (plan.Mode)
            {
                case KeyMoveMode.Preparing:
                case KeyMoveMode.Switching:
                    return Judged(await ExpireAsync(data, l, unit, at, null, clearOfL).ConfigureAwait(false), unit);
                case KeyMoveMode.Done when withOptions:
                    // The keys have moved, so the hash is the library's own and the refresh is the library's options refresh, which sets or clears the metadata with the expiry on a hash that is there.
                    return (await PlainRefreshAsync(key, CacheExpiry.At(DateTimeOffset.FromUnixTimeMilliseconds(at)), metadata, withOptions, cancellationToken).ConfigureAwait(false), false);
                case KeyMoveMode.Done:
                    return Judged(await ExpireAsync(data, n, unit, at, null).ConfigureAwait(false), unit);
                case KeyMoveMode.Copied:
                    // A refresh is acknowledged only where it lands on N: L is no copy that survives for good.
                    return Judged(await ExpireAsync(data, n, unit, at, ForwardFence(data, n), clearOfN).ConfigureAwait(false), unit);
                case KeyMoveMode.ReverseS1:
                    // The side that holds the key, N first; an extension lost against a concurrent replace is harmless.
                    return Judged(await ExpireEitherAsync(data, n, l, unit, at, null, clearOfN, clearOfL, inPlace).ConfigureAwait(false), unit);
                case KeyMoveMode.ReverseS3:
                case KeyMoveMode.ReverseS4:
                    return await RefreshReverseAsync(key, at, clearOfL, unit, data, cancellationToken).ConfigureAwait(false);
                default:
                    return await RefreshForwardAsync(key, at, clearOfN, unit, data, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            // The extension may have applied.
            return (Typed(WriteOutcome.Unknown), false);
        }
    }

    // In copying, acknowledge a refresh only when it lands on N. Never extend L: a field delete can make oversized or corrupt L promotable. A promoter holding its earlier expiry would publish that expiry and delete L.
    // N is refreshed, or the hash is promoted and N is asked again, after every promotion including the last. A hash that cannot be promoted (above the caps or unreadable), or whose promotion does not finish, is not sent.
    private async ValueTask<(WriteResult Result, bool Again)> RefreshForwardAsync(string key, long at, HashMetadataClear clear, AdmittedUnit unit, KeyMoveData data, CancellationToken cancellationToken)
    {
        var l = InPlace(key);
        var n = Standard(key);
        var fence = ForwardFence(data, n);
        for (var attempt = 0; attempt < MaxEnsureAttempts; attempt++)
        {
            var code = await ExpireAsync(data, n, unit, at, fence, clear).ConfigureAwait(false);
            if (code != 0)
            {
                return Judged(code, unit);
            }

            var present = await _reads.ExistsAsync(_p.Source, l, SchedulePointStep.ProbeSource, cancellationToken).ConfigureAwait(false);
            if (present is null)
            {
                return (WriteOutcome.NotSent, false);
            }

            if (present == false)
            {
                // An L that is absent proves a promoter published N before, so N is asked once more.
                return Judged(await ExpireAsync(data, n, unit, at, fence, clear).ConfigureAwait(false), unit);
            }

            var promoted = await _promotion.PromoteAsync(key, HashPromotionFlavour.Ensure, cancellationToken).ConfigureAwait(false);
            switch (promoted.Status)
            {
                case HashPromotionStatus.Replan:
                    return (default, true);
                case HashPromotionStatus.Unavailable:
                case HashPromotionStatus.TooLarge:
                case HashPromotionStatus.Unreadable:
                    return (WriteOutcome.NotSent, false);
            }
        }

        // The last promotion has had its turn: N is asked once more.
        return Judged(await ExpireAsync(data, n, unit, at, fence, clear).ConfigureAwait(false), unit);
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
                    return (default, true);
                case HashPromotionStatus.Unavailable:
                case HashPromotionStatus.TooLarge:
                case HashPromotionStatus.Unreadable:
                    return (WriteOutcome.NotSent, false);
                case HashPromotionStatus.Complete:
                    return Judged(await ExpireAsync(data, l, unit, at, ReverseFence(data, l), clear).ConfigureAwait(false), unit);
            }
        }

        return await IsMovedBackAsync(key, cancellationToken).ConfigureAwait(false)
            ? Judged(await ExpireAsync(data, l, unit, at, ReverseFence(data, l), clear).ConfigureAwait(false), unit)
            : (WriteOutcome.NotSent, false);
    }

    // The first side, then the other when the first holds no hash.
    private async ValueTask<long> ExpireEitherAsync(KeyMoveData data, string first, string second, AdmittedUnit unit, long at, FenceBump? fence, HashMetadataClear clearFirst, HashMetadataClear clearSecond, bool inPlace)
    {
        var code = await ExpireAsync(data, first, unit, at, fence, clearFirst).ConfigureAwait(false);
        if (code != 0)
        {
            return code;
        }

        var fallback = inPlace ? _p.Destination : _p.Source;
        return fallback is not null && fallback.IsConnected()
            ? await ExpireAsync(fallback, second, unit, at, null, clearSecond).ConfigureAwait(false)
            : 0;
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

    private async ValueTask<long> ExpireAsync(KeyMoveData data, string side, AdmittedUnit unit, long at, FenceBump? fence, HashMetadataClear clear = HashMetadataClear.Keep)
    {
        await At(SchedulePointStep.HashExpire).ConfigureAwait(false);
        return await data.Scripts.HashExpireAsync(Key(side), ControlOf(data, side), unit.Id, at, fence, clear).ConfigureAwait(false);
    }
}
