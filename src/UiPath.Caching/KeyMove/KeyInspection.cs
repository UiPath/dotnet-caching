namespace UiPath.Caching.KeyMove;

/// <param name="Version">The version of the owner's key when it is another live version's; null for the own version or an unversioned key.</param>
/// <param name="DeadVersionOf">The cache whose dead version wrote the key: in no advert and not in the durable set, so the key is left to age out, never moved and never a blocker.</param>
/// <param name="ObsoleteStandardOf">The cache of an old standard-key name that its live version no longer uses.</param>
internal readonly record struct KeyInspection(IReadOnlyList<string> Owners, IReadOnlyList<KeyBlocker> Blockers, Func<TimeSpan?, KeyMapping>? MapOwner = null, string? Version = null, string? DeadVersionOf = null, string? ObsoleteStandardOf = null)
{
    public Func<CancellationToken, ValueTask<long?>>? ReadPayloadBytes { get; init; }

    public KeyMapping Map(TimeSpan? timeToLive = null) => MapOwner?.Invoke(timeToLive) ?? default;
}
