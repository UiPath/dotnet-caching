namespace UiPath.Caching.KeyMove;

/// <summary>What the instance move host opened for the node: the placement and views over both instances, the host's own connections, their generations and each side's capabilities.</summary>
internal sealed record InstanceNodeParts(MovePlacement Placement, MoveViews Views, SideConnections Connections, IGenerationSource Generations, SideCapabilities Source, SideCapabilities Destination);
