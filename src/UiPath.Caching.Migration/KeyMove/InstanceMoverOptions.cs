namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The settings of the mover over two instances and of its headroom guard.</summary>
internal sealed record InstanceMoverOptions(InstancePromotionOptions Promotion)
{
    /// <summary>The default of <see cref="KeyConcurrency"/>.</summary>
    internal const int DefaultKeyConcurrency = 64;

    /// <summary>COUNT of a copy step's SCAN call, which also sets how often the headroom guard is asked.</summary>
    internal const int CopyScanCount = 500;

    /// <summary>COUNT of a delete-only sweep step's SCAN call; the sweep copies nothing, so a larger page does not widen the copy guard's exposure.</summary>
    internal const int SweepScanCount = 2_000;

    /// <summary>Overrides the SCAN count for both copy and sweep steps; null uses <see cref="CopyScanCount"/> for a copy and <see cref="SweepScanCount"/> for the sweep.</summary>
    public int? ScanCount { get; init; }

    /// <summary>How many keys of one scan page are promoted at the same time while the target has headroom; one key at a time within one reserve of the pause threshold.</summary>
    public int KeyConcurrency { get; init; } = DefaultKeyConcurrency;

    /// <summary>How long one memory reading stands before the guard reads again, unless a primary is within one reserve of the pause.</summary>
    public TimeSpan HeadroomInterval { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>The free bytes each primary the copy writes to keeps; below it the mover pauses. The default is the reserve of the start capacity check.</summary>
    public long HeadroomReserveBytes { get; init; } = 64L * 1024 * 1024;

    /// <summary>The share of a primary's limit at which the mover pauses, above zero and at most one.</summary>
    public double HeadroomCeilingFraction { get; init; } = 0.95;

    /// <summary>How many steps in a row may find an instance unreachable before the mover reports it once.</summary>
    public int UnavailableAlertSteps { get; init; } = 30;

    /// <summary>Receives the mover's alerts as a kind and a detail.</summary>
    public Action<string, string>? Report { get; init; }

    /// <summary>The ownership of a scanned key for the group; null moves every key of the scans.</summary>
    public Func<string, InstanceKeyOwnership>? Ownership { get; init; }

    /// <summary>Whether a scanned key is one that only a library cache owns: its source copy is deleted and nothing is copied, as the factory cache serves the destination itself and fills it again on a miss. Null when a library cache and another cache both claim it: the key is neither copied nor deleted and the pass fails.</summary>
    public Func<string, bool?>? Retires { get; init; }

    /// <summary>The signature of the library caches this node registers for the group, which must be the one the start stored with the move before the mover copies or deletes a key; null for none.</summary>
    public string? LibrarySignature { get; init; }

    /// <summary>The caches that own a scanned key, named in the report of a key two groups' caches claim; null reports the key alone.</summary>
    public Func<string, IReadOnlyList<string>>? OwnersOf { get; init; }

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
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(HeadroomInterval, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfNegative(HeadroomReserveBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(HeadroomCeilingFraction);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(HeadroomCeilingFraction, 1d);
        if (Pace is { } pace)
        {
            ArgumentNullException.ThrowIfNull(pace.Rate);
            ArgumentNullException.ThrowIfNull(pace.Time);
            ArgumentOutOfRangeException.ThrowIfLessThan(pace.Slice, TimeSpan.FromMilliseconds(1));
        }
    }
}
