namespace UiPath.Caching.Migration;

/// <summary>The deadlines and optional validators of the exact source snapshot.</summary>
public sealed class SourceValidity(DateTimeOffset? freshUntil, DateTimeOffset? physicalUntil)
{
    /// <summary>The logical deadline, or null when the source has none.</summary>
    public DateTimeOffset? FreshUntil { get; } = freshUntil;

    /// <summary>The storage deadline, or null when the source has none.</summary>
    public DateTimeOffset? PhysicalUntil { get; } = physicalUntil;

    public string? Version { get; init; }

    public string? ETag { get; init; }

    public DateTimeOffset? LastModified { get; init; }

    /// <summary>Opaque bytes for later checked mutations and moves. The adapter keeps them immutable.</summary>
    public ReadOnlyMemory<byte> ComparisonToken { get; init; }

    /// <summary>The stored payload size in bytes, independent of the comparison token. Required for a move snapshot.</summary>
    public int? StoredPayloadBytes { get; init; }
}
