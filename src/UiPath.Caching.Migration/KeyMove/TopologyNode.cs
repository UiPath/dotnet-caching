using System.Net;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>A node of the cluster configuration, reduced to what naming the scan units needs.</summary>
internal sealed record TopologyNode(string NodeId, EndPoint EndPoint, bool IsReplica, bool IsFail, string? ParentNodeId, bool HasSlots);
