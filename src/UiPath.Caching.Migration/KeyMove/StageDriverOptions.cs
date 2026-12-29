namespace UiPath.Caching.Migration.KeyMove;

internal sealed record StageDriverOptions
{
    /// <summary>The bound the step interval stays below, so a result that ends within one step is still fresh on the next.</summary>
    public static TimeSpan InventoryReuse { get; } = InventoryMoverStatus.ReuseFor < SetDrainGate.ReuseFor ? InventoryMoverStatus.ReuseFor : SetDrainGate.ReuseFor;

    /// <summary>The age beyond which an advert is not fresh: the advertisement lifetime.</summary>
    public TimeSpan AdvertFresh { get; init; } = TimeSpan.FromSeconds(6);

    public TimeSpan FlagLowerHold { get; init; } = TimeSpan.FromSeconds(60);

    public TimeSpan CloseConfirm { get; init; } = TimeSpan.FromMinutes(2);

    public TimeSpan AckStableWindow { get; init; } = TimeSpan.FromMinutes(2);

    /// <summary>The required stable view duration, or two advertisement lifetimes when unspecified.</summary>
    public TimeSpan? NodeListStableWindow { get; init; }

    public TimeSpan RequiredNodeListStability => NodeListStableWindow ?? AdvertFresh * 2;

    /// <summary>The operator-supplied capacity per primary, which takes precedence over the limit reported by Redis.</summary>
    public long? MemoryCapacityBytes { get; init; }

    /// <summary>The capacity per primary of the destination of an instance move (<c>InstanceMove:Destination:MemoryCapacityBytes</c>); null takes <see cref="MemoryCapacityBytes"/>.</summary>
    public long? DestinationMemoryCapacityBytes { get; init; }

    /// <summary>The capacity per primary of the source of an instance move (<c>InstanceMove:Source:MemoryCapacityBytes</c>); null takes the limit reported by Redis.</summary>
    public long? SourceMemoryCapacityBytes { get; init; }

    /// <summary>The standard keys of registered caches a key move start tolerates (<c>KeyMove:Leftovers</c>); none by default.</summary>
    public KeyMoveLeftoverSettings Leftovers { get; init; } = new();

    public TimeSpan CopiedSoak { get; init; } = TimeSpan.FromDays(7);

    public TimeSpan? CloseDelay { get; init; }

    /// <summary>How long complete discovery passes may keep finding markers of the retiring generation before <c>reverse_blocked</c> is raised.</summary>
    public TimeSpan RetireWait { get; init; } = TimeSpan.FromSeconds(60);

    /// <summary>How long a transition may sit at <c>dur=0</c> before another leader step resumes it.</summary>
    public TimeSpan DurRetry { get; init; } = TimeSpan.FromSeconds(10);

    public TimeSpan DryRunRetry { get; init; } = TimeSpan.FromMinutes(1);

    public TimeSpan DryRunMaxAge { get; init; } = TimeSpan.FromDays(7);

    /// <summary>Headroom the memory plan must keep after the growth of the move.</summary>
    public decimal MemoryHeadroom { get; init; } = 0.2m;

    public long CanaryThreshold { get; init; } = 5;

    public TimeSpan StepInterval { get; init; } = TimeSpan.FromSeconds(2);

    public TimeSpan AckInterval { get; init; } = TimeSpan.FromMilliseconds(200);

    public TimeSpan RepeatAlertAfter { get; init; } = TimeSpan.FromDays(1);

    /// <summary>The shortest advert lifetime with which an instance move's passes can tell that a node's advert stayed alive from one pass to the next: the step interval for the wait, as much again for the pass and its reads, and one advertise interval, since the latest renewal before a pass can be that far behind it.</summary>
    public TimeSpan MinimumAdvertFresh(TimeSpan advertiseInterval) => (StepInterval * 2) + advertiseInterval;

    /// <summary>The configured capacity per primary of one side of an instance move; only the destination takes <see cref="MemoryCapacityBytes"/>.</summary>
    public long? MemoryCapacityOf(RecordSide side) => side == RecordSide.Src ? SourceMemoryCapacityBytes : DestinationMemoryCapacityBytes ?? MemoryCapacityBytes;

    /// <summary>The configured capacity per primary a start judges a group by: an instance move group has its destination's, a group that moves its keys in place <see cref="MemoryCapacityBytes"/>.</summary>
    public long? StartMemoryCapacity(bool sidesOnInstances) => sidesOnInstances ? MemoryCapacityOf(RecordSide.Dst) : MemoryCapacityBytes;
}
