namespace UiPath.Caching.Migration;

/// <summary>What one read of the nodes gave: the nodes that answered, and the first refusal of admin mode and scripts when others refused, which is then judged after the answers.</summary>
internal readonly record struct NodeReading(IReadOnlyList<NodeInfo> Nodes, Exception? Refusal = null);
