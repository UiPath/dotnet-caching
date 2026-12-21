namespace UiPath.Caching.Migration;

/// <summary>One reading of the nodes: their load, and the pause the memory rules ask for, if any. When some nodes refused admin mode and scripts, the reading covers the others and carries the refusal.</summary>
internal sealed record InfoReading(IReadOnlyList<NodeLoad> Loads, string? MemoryPause, Exception? Refusal = null);
