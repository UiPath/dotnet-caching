namespace UiPath.Caching;

/// <summary>A miss that carries the expired copy the tier still holds, inside the writer's window and the key's deadline.</summary>
internal interface IStaleMiss
{
    ICacheEntry Kept { get; }

    /// <summary>The plain miss this entry stands for, without the copy.</summary>
    ICacheEntry Miss { get; }

    DateTimeOffset LogicalExpiration { get; }

    /// <summary>The copy's deadline, capped by the Redis key's deadline.</summary>
    DateTimeOffset Until { get; }

    /// <summary>The confirm read's monotonic bounds, also carried by <see cref="Kept"/>.</summary>
    ObservedBounds Observed { get; }
}
