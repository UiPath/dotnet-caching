namespace UiPath.Caching.Tests.Fakes;

/// <summary>The system clock, for the few tests of what runs only on it: the built-in resilience pipeline pools its timeout sources for this clock alone, and the Polly package registers its pipelines on it.</summary>
internal static class RealClock
{
#pragma warning disable RS0030 // The one exception; no test may assert more on it than wide bounds.
    public static TimeProvider Instance { get; } = TimeProvider.System;
#pragma warning restore RS0030
}
