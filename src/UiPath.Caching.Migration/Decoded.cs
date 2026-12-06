namespace UiPath.Caching.Migration;

internal readonly record struct Decoded<T>(DecodeClass Class, T? Value)
    where T : class
{
    /// <summary>The frame expiration: <see cref="DateTimeOffset.MaxValue"/> for "never", null without a window.</summary>
    public DateTimeOffset? ExpiresAt { get; init; }

    /// <summary>The stale window of a windowed frame; null for a value that is not framed or a frame without a window.</summary>
    public TimeSpan? StaleWindow { get; init; }

    public DateTimeOffset? PhysicalUntil { get; init; }

    public static Decoded<T> Of(T value) => new(DecodeClass.Ok, value);
}
