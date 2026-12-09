namespace UiPath.Caching.KeyMove;

/// <summary>What the host knows of an instance move's gates: the facts of the registrations and the configuration, and the source's own adverts.</summary>
/// <param name="SourceAdverts">The node adverts on the source instance, which the source side's gate reads.</param>
/// <param name="ClockRegressionBound">How far Redis time on the destination can fall behind elapsed time, including a change of primary.</param>
/// <param name="Capabilities">Each side's capabilities as the host probed them, with the generations read before.</param>
/// <param name="Reprobe">Probes both sides again, for a generation that changed since the last probe.</param>
/// <param name="Maintainer">The stream maintainer patterns of a group.</param>
/// <param name="ReceivingStreams">The exact stream keys of a group's caches, which the copy gate requires on the destination.</param>
/// <param name="StreamCaches">The caches whose invalidations go through a stream.</param>
internal sealed record InstanceGateParts(
    IAdvertSource SourceAdverts,
    InstanceSide Source,
    InstanceSide Destination,
    InstanceKeyRegistration Registration,
    InstanceMoveGateSettings Settings,
    InstanceMoveBroadcast Broadcast,
    bool KeySpacesValid,
    TimeSpan? ClockRegressionBound,
    CapabilitySnapshot Capabilities,
    Func<CancellationToken, Task<CapabilitySnapshot>> Reprobe,
    IReadOnlyList<string> Groups,
    Func<string, InstanceMaintainerPatterns> Maintainer,
    Func<string, IReadOnlyCollection<string>> ReceivingStreams,
    IReadOnlySet<string> StreamCaches);
