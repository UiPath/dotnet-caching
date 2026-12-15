namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The source breaker of an instance move and the cap on origin loads while it is not closed. Restart settings.</summary>
internal sealed record InstanceSourceBreakerOptions
{
    // The breaker keeps one timestamp per failure it counts.
    private const int MaxBreaker = 1000;

    // A probe's deadline and its wait both take a timer, which cannot run for longer than this.
    private static readonly TimeSpan MaxOpenFor = TimeSpan.FromDays(1);

    /// <summary>The source failures within <see cref="SrcDownWindow"/> that open the breaker.</summary>
    public int SrcDownBreaker { get; init; } = 20;

    /// <summary>The window in which source failures are counted.</summary>
    public TimeSpan SrcDownWindow { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>How long the breaker stays open before one probe may close it.</summary>
    public TimeSpan SrcDownOpenFor { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>The origin loads, per node across the caches of the group, that may run at once while the breaker is not closed; beyond it a load waits for a slot.</summary>
    public int SrcDownOriginCap { get; init; } = 64;

    internal void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(SrcDownBreaker, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(SrcDownBreaker, MaxBreaker);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(SrcDownWindow, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(SrcDownOpenFor, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(SrcDownOpenFor, MaxOpenFor);
        ArgumentOutOfRangeException.ThrowIfNegative(SrcDownOriginCap);
    }
}
