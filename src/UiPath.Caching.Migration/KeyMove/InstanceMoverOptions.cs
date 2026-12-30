namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The settings of the mover over two instances.</summary>
internal sealed record InstanceMoverOptions(InstancePromotionOptions Promotion)
{
    /// <summary>The default of <see cref="KeyConcurrency"/>.</summary>
    internal const int DefaultKeyConcurrency = 64;

    /// <summary>COUNT of a copy step's SCAN call.</summary>
    internal const int CopyScanCount = 500;

    /// <summary>COUNT of a delete-only sweep step's SCAN call; the sweep copies nothing, so its page is larger.</summary>
    internal const int SweepScanCount = 2_000;

    /// <summary>Overrides the SCAN count for both copy and sweep steps; null uses <see cref="CopyScanCount"/> for a copy and <see cref="SweepScanCount"/> for the sweep.</summary>
    public int? ScanCount { get; init; }

    /// <summary>How many keys of one scan page are promoted at the same time.</summary>
    public int KeyConcurrency { get; init; } = DefaultKeyConcurrency;

    /// <summary>How many steps in a row may find an instance unreachable before the mover reports it once.</summary>
    public int UnavailableAlertSteps { get; init; } = 30;

    /// <summary>Receives the mover's alerts as a kind and a detail.</summary>
    public Action<string, string>? Report { get; init; }

    /// <summary>The ownership of a scanned key for the group; null moves every key of the scans.</summary>
    public Func<string, InstanceKeyOwnership>? Ownership { get; init; }

    /// <summary>The cache of a key, for the counts by cache; empty when no single cache owns it.</summary>
    public Func<string, string>? CacheOf { get; init; }

    /// <summary>Counts one moved key by its cache.</summary>
    public Action<string>? Moved { get; init; }

    /// <summary>The rate each key is reserved against before it moves; null moves at the speed of the server.</summary>
    public InstanceMoverPace? Pace { get; init; }

    internal void Validate()
    {
        ArgumentNullException.ThrowIfNull(Promotion);
        if (ScanCount is not null)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(ScanCount.Value, 1);
        }

        ArgumentOutOfRangeException.ThrowIfLessThan(KeyConcurrency, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(UnavailableAlertSteps, 1);
        if (Pace is { } pace)
        {
            ArgumentNullException.ThrowIfNull(pace.Rate);
            ArgumentNullException.ThrowIfNull(pace.Time);
            ArgumentOutOfRangeException.ThrowIfLessThan(pace.Slice, TimeSpan.FromMilliseconds(1));
        }
    }
}
