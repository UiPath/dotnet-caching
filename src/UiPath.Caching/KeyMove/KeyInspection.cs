namespace UiPath.Caching.KeyMove;

internal readonly record struct KeyInspection(IReadOnlyList<string> Owners, IReadOnlyList<KeyBlocker> Blockers, Func<TimeSpan?, KeyMapping>? MapOwner = null)
{
    public KeyMapping Map(TimeSpan? timeToLive = null) => MapOwner?.Invoke(timeToLive) ?? default;
}
