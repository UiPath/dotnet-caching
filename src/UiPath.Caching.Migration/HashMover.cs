using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>Promotes hash keys found by the mover using the cache's supersession handler, and copies them back in the reverse.</summary>
internal sealed class HashMover<T>(KeyMoveHashClientParts<T> parts, HashPromotion<T> promotion, HashPromotion<T> reversePromotion) : IMoveTarget
    where T : class
{
    private const int MaxAttempts = 3;

    private readonly HashPromotion<T> _promotion = promotion ?? throw new ArgumentNullException(nameof(promotion));
    private readonly HashPromotion<T> _reversePromotion = reversePromotion ?? throw new ArgumentNullException(nameof(reversePromotion));

    public string CacheId => Parts.CacheId;

    public bool NoOrigin => Parts.NoOrigin;

    public bool MovesBack => !Parts.KeepsStandard;

    /// <summary>The target of each other live version; null when the cache's keys carry no version.</summary>
    public Func<string, IMoveTarget>? Versions { get; init; }

    internal KeyMoveHashClientParts<T> Parts { get; } = parts ?? throw new ArgumentNullException(nameof(parts));

    public IMoveTarget? ForVersion(string version) => Versions?.Invoke(version);

    public async ValueTask<MoveResult> MoveAsync(string key, TimeSpan minTtl, string identity, IMoveOwnership ownership, Action<long, long>? observeSourceTtl, CancellationToken cancellationToken)
    {
        var move = new HashPromotion<T>.MoveRequest(identity, NoOrigin ? TimeSpan.Zero : minTtl, ownership, observeSourceTtl);
        var result = await RunAsync(_promotion, key, move, cancellationToken).ConfigureAwait(false);
        return result with { Bytes = move.Bytes };
    }

    // The standard hash is the only authority in the reverse, so a short one is moved too: the release sweep would delete it.
    public async ValueTask<MoveResult> MoveBackAsync(string key, string identity, IMoveOwnership ownership, CancellationToken cancellationToken)
    {
        if (!MovesBack)
        {
            return MoveResult.Skip(MoveResult.NoReverse);
        }

        if (Parts.Mappable?.Invoke(key) == false)
        {
            return MoveResult.Skip("unmappable");
        }

        var move = new HashPromotion<T>.MoveRequest(identity, TimeSpan.Zero, ownership);
        var result = await RunAsync(_reversePromotion, key, move, cancellationToken).ConfigureAwait(false);
        return result with { Bytes = move.Bytes };
    }

    public ValueTask<DryRunProbe> ProbeAsync(string key, TimeSpan minTtl, bool decode, CancellationToken cancellationToken) =>
        _promotion.ProbeAsync(key, NoOrigin ? TimeSpan.Zero : minTtl, decode, cancellationToken);

    private static MoveResult ResultOf(HashPromotionResult<T> result) => result.Status switch
    {
        HashPromotionStatus.Complete => result.Read.Kind == ReadOutcome.Found ? MoveResult.Done : MoveResult.Drain,
        HashPromotionStatus.TooLarge => MoveResult.Skip("too_large"),
        HashPromotionStatus.ShortTtl => MoveResult.Skip("short_ttl"),
        HashPromotionStatus.Unreadable => MoveResult.Skip("unreadable"),
        HashPromotionStatus.WrongDestinationType => MoveResult.Skip("destination_type"),
        HashPromotionStatus.NotPromoted => MoveResult.Skip("abandoned"),
        HashPromotionStatus.Replan => MoveResult.Skip("identity"),
        _ => MoveResult.Skip("unavailable"),
    };

    private async ValueTask<MoveResult> RunAsync(HashPromotion<T> promotion, string key, HashPromotion<T>.MoveRequest move, CancellationToken cancellationToken)
    {
        try
        {
            for (var attempt = 0; attempt < MaxAttempts; attempt++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (!await move.Ownership.HoldsAsync(cancellationToken).ConfigureAwait(false))
                {
                    return MoveResult.Skip(MoveResult.OwnershipLost);
                }

                if (Parts.Plane.Data is not { } data || !data.IsConnected())
                {
                    return MoveResult.Skip("unavailable");
                }

                var promoted = await promotion.PromoteForMoverAsync(key, move, cancellationToken).ConfigureAwait(false);
                if (promoted.Status != HashPromotionStatus.Changing)
                {
                    return ResultOf(promoted);
                }
            }

            return MoveResult.Skip("changing");
        }
        catch (OwnershipLostException)
        {
            return MoveResult.Skip(MoveResult.OwnershipLost);
        }
        catch (RedisServerException ex) when (HashPromotion<T>.IsMemoryRefusal(ex))
        {
            return MoveResult.Skip("oom");
        }
        catch (TimeoutException)
        {
            return MoveResult.Skip("timeout");
        }
    }
}
