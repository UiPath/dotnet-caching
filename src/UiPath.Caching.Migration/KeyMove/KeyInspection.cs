namespace UiPath.Caching.Migration.KeyMove;

internal readonly record struct KeyInspection(IReadOnlyList<string> Owners, IReadOnlyList<KeyBlocker> Blockers, Func<TimeSpan?, KeyMapping>? MapOwner = null, string? Version = null, string? DeadVersionOf = null, string? ObsoleteStandardOf = null)
{
    public Func<CancellationToken, ValueTask<long?>>? ReadPayloadBytes { get; init; }

    public KeyMapping Map(TimeSpan? timeToLive = null) => MapOwner?.Invoke(timeToLive) ?? default;
}
