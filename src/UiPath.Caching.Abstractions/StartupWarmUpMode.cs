namespace UiPath.Caching;

/// <summary>When the start-up warm-up set by <see cref="CacheOptions.StartupWarmUp"/> runs.</summary>
public enum StartupWarmUpMode
{
    /// <summary>No warm-up; the first request compiles the cache paths.</summary>
    Off = 0,

    /// <summary>In the background after host start; host start does not wait for it.</summary>
    Background = 1,

    /// <summary>During host start, so the app reports ready only after it; it waits at most 10 seconds and never fails the start.</summary>
    BeforeReady = 2,
}
