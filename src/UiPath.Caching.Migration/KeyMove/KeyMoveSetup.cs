namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What a host gives the key move node: its groups, the stage flag, what the registrations say about the groups, and the seams that belong to other changes.</summary>
internal sealed record KeyMoveSetup(
    IReadOnlyList<GroupRegistration> Groups,
    IMigrationStageSource Stages,
    IGroupFacts Facts,
    IGroupKeySpace KeySpace,
    IMoveClaim? Claim,
    string LibraryPrefix)
{
    /// <summary>The factory cache definitions of an instance move, whose keys it leaves alone.</summary>
    public IReadOnlyList<CacheDefinition> FactoryCaches { get; init; } = [];

    /// <summary>The key prefixes of <see cref="FactoryCaches"/>, known once the router is created.</summary>
    public IReadOnlyList<string> FactoryCachePrefixes { get; init; } = [];

    /// <summary>The leftover caps this node advertises, as <see cref="InstanceMoveGateSettings.AdvertisedLeftoverCaps"/> writes them; null for a node that tolerates no leftover or has no instance move.</summary>
    public string? LeftoverCaps { get; init; }

    /// <summary>The composer of the application's cache keys, as its key strategy reports it; null when none is known and <see cref="LibraryPrefix"/> is read as a leading prefix.</summary>
    public KeyComposer? Composer { get; init; }

    /// <summary>The text the data keys of the library carry; see <see cref="KeyOwnership.DataAffix"/>.</summary>
    public string DataAffix => Composer.DataAffix(LibraryPrefix);

    /// <summary>The composer of each registered cache's own layout, which differ only in the affix their strategies report; empty when the move was placed against one composer.</summary>
    public IReadOnlyList<KeyComposer> KindComposers { get; init; } = [];

    /// <summary>The registered caches, which the router binds a codec and a key map to.</summary>
    public IReadOnlyList<KeyMoveCache> Caches { get; init; } = [];

    /// <summary>The scan patterns of every routed cache with versioned keys, whether it is in the move or not; the library sweeps the keys of the other versions of such a cache when it clears.</summary>
    public IReadOnlyList<string> RoutedScanPatterns { get; init; } = [];

    /// <summary>The codec's verdict on stored values, for the inventory; null counts every owned key as movable.</summary>
    public IValueClassifier? Values { get; init; }

    public KeyMoveStateOptions State { get; init; } = new();

    public StageDriverOptions Driver { get; init; } = new();

    /// <summary>Told of every alert of the node and the leader.</summary>
    public Action<KeyMoveAlert>? Alert { get; init; }

    /// <summary>The pause settings of an instance move, read on each leader pass; null uses the defaults.</summary>
    public Func<InstanceMovePauseSettings>? PauseSettings { get; init; }

    /// <summary>Whether the mover finished a pass for <c>(group, direction)</c> after the acknowledgement of copying; null uses the pass records the mover stores, which leaves the confirming pass pending while no mover has finished a pass.</summary>
    public Func<string, string, CancellationToken, Task<bool>>? MoverFinishedPass { get; init; }

    /// <summary>Closes the data connections and opens new ones, which a node does before it acknowledges the off of the abandon from done to off; null recycles the connector's.</summary>
    public Action? RecycleConnections { get; init; }

    /// <summary>Runs before the node acknowledges the identity it acts under in a group, with that identity; false withholds the acknowledgement for this tick.</summary>
    public Func<string, ActedState, bool>? BeforeAck { get; init; }

    /// <summary>Runs when the node has confirmed that neither instance holds a move record for a group, so there is no identity to acknowledge; with the number of reads the confirmation stands on.</summary>
    public Action<string, long>? NoMoveRecords { get; init; }

    /// <summary>CLAIMDROP, for <c>RemoveGroup</c>; null when no group takes a claim.</summary>
    public Func<string, LeaseFence?, CancellationToken, Task<ClaimOutcome>>? DropClaim { get; init; }

    /// <summary>The logical claim key to bind to Redis when the node starts.</summary>
    internal string? RouterClaimKey { get; init; }

    /// <summary>The instance host's claim connections and the side on which this router starts.</summary>
    internal (SideConnections Connections, RecordSide LocalSide)? RouterClaimTopology { get; init; }

    /// <summary>The instance move's journal over both data views.</summary>
    internal ContractJournal? ContractJournal { get; init; }

    /// <summary>Spaces the pages of the node's scans; null scans without a pause.</summary>
    internal IScanPace? ScanPace { get; init; }

    /// <summary>Overrides the retry clock and optionally wraps the topology for the router's inventory scanner in tests.</summary>
    internal (TimeProvider RetryClock, Func<IStateTopology, IStateTopology>? WrapTopology)? InventoryScanOverride { get; init; }

    /// <summary>Reads a server's clock for the skew check in place of its topology's, in tests.</summary>
    internal Func<System.Net.EndPoint, CancellationToken, Task<ClockReading?>>? ClockRead { get; init; }

    /// <summary>The WAIT timeout of the replica probes, in tests whose servers have no replica: such a WAIT lasts its full timeout on the server's clock. Null for the defaults.</summary>
    internal TimeSpan? ReplicaProbeWait { get; init; }

    internal Action<Task>? SnapshotPollScheduled { get; init; }

    internal Action<Task>? StagePollScheduled { get; init; }

    internal Action<Task>? VersionPollScheduled { get; init; }

    internal Action<StepOutcome?>? DriverStepped { get; init; }

    internal Action<Task>? MarkerSweepScheduled { get; init; }

    /// <summary>Every text the data keys of the library carry: one per distinct affix of <see cref="KindComposers"/>, or <see cref="DataAffix"/> alone.</summary>
    public IReadOnlyList<string> DataAffixes() => KindComposers.Count == 0 ? [DataAffix] : [.. KindComposers.Select(composer => composer.DataAffix(LibraryPrefix)).Distinct(StringComparer.Ordinal)];
}
