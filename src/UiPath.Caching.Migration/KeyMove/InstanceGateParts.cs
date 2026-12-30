namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What the host knows of an instance move's gates: the facts of the registrations and the configuration, and the source's own adverts.</summary>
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
    IReadOnlySet<string> StreamCaches)
{
    /// <inheritdoc cref="InstanceMoveGateInput.OwnNode"/>
    public string? OwnNode { get; init; }
}
