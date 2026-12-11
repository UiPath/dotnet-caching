namespace UiPath.Caching.Migration;

/// <summary>One reading of every node: their load, and the pause the memory rules ask for, if any.</summary>
internal sealed record InfoReading(IReadOnlyList<NodeLoad> Loads, string? MemoryPause);
