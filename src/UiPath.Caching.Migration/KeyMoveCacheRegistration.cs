using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>One cache of a key move group: its traits and the key map between its in-place and standard keys.</summary>
public sealed class KeyMoveCacheRegistration
{
    /// <summary>The name of the cache's router registration.</summary>
    public required string Name { get; init; }

    /// <summary>The key move group the cache moves with; the router registration names the same group.</summary>
    public required string Group { get; init; }

    /// <summary>The cache has no origin to refill it, so its group enters switching and its writes close during it; <see cref="AtMostOnce"/> implies it.</summary>
    public bool NoOrigin { get; init; }

    /// <summary>The cache holds claims that two creators must not both win across the flip, so it is treated as <see cref="NoOrigin"/>; the runbook also holds its claim traffic during a reverse.</summary>
    public bool AtMostOnce { get; init; }

    /// <summary>The app refills what is lost: it consents to the cold start of the abandon from done to off (which purges the standard keys and the in-place residue), and accepts that a late standard write can leave a stale standard key or delete an in-place key; a NoOrigin cache that is not AtMostOnce then moves to another instance without a confirmed side.</summary>
    public bool AcceptRefill { get; init; }

    /// <summary>The longest life of a value the old client wrote, which bounds the canary and the soak before done; null when unknown.</summary>
    public TimeSpan? MaxSourceTtl { get; init; }

    /// <summary>Glob over every in-place key of the cache, covering every version and omitting the connection's key prefix.</summary>
    public required string InPlacePattern { get; init; }

    /// <summary>the in-place key to the caller key, or null for a key that is not the cache's.</summary>
    public required Func<string, string?> ParseInPlaceKey { get; init; }

    /// <summary>The format for standard keys in the application namespace, without the connector prefix.</summary>
    public required IStandardKeyFormat StandardKeyFormat { get; init; }

    /// <summary>The current values in the format's declared order, leaving the version to <see cref="Version"/>.</summary>
    public StandardKeyParts Parts { get; init; }

    /// <summary>The value of the version part, read once during registration, required for a format that declares parts.</summary>
    public Func<string>? Version { get; init; }

    /// <summary>Other versions whose values this version reads and writes alike, so all of them share the standard key named by the first listed version’s durable root anchor. Opt in only after <see cref="RouterConformance.CheckCompatibleAsync{TOwn, TMember}"/> passes for each listed version. The in-place keys stay per version.</summary>
    public IReadOnlyList<string>? CompatibleWith { get; init; }

    /// <summary>The ownership predicate for in-place keys; by default a key that <see cref="ParseInPlaceKey"/> reads is owned.</summary>
    public Func<string, bool>? OwnsInPlaceKey { get; init; }

    /// <summary>An optional predicate over the full standard key, including its parts, to separate caches that share a pattern.</summary>
    public Func<string, bool>? OwnsStandardKey { get; init; }

    /// <summary>A caller key the format must format, parse and round-trip when registered; without one, the format is checked on a few generic keys and skipped where it accepts none of them.</summary>
    public string? SampleKey { get; init; }

    /// <summary>Declares that the in-place keys carry no version, so the pattern is not checked against the version; the pattern must still match the router's key.</summary>
    public bool InPlaceKeysHaveNoVersion { get; init; }

    /// <summary>The remaining life below which the mover leaves a key of this cache to its next read, overriding the group's <see cref="KeyMoveBuilder.UseMoveMinTtl"/>; null follows the group. Zero moves every key. A <see cref="NoOrigin"/> cache is always moved in full, and a read-through promotion ignores it.</summary>
    public TimeSpan? MoveMinTtl { get; init; }

    /// <summary>The cache's writes wait for a replica during an instance move, which an AtMostOnce cache, and a NoOrigin cache without AcceptRefill, needs.</summary>
    public bool Durable { get; init; }

    /// <summary>The cache's entries must not outlive their expiry, which an instance move cannot promise, so the move refuses the cache.</summary>
    public bool HardExpiry { get; init; }

    /// <summary>What the cache stores under each key; a hash cache is judged by its field count in the inventory.</summary>
    internal KeyMoveKind Kind { get; init; }
}
