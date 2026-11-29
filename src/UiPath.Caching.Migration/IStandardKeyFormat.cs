namespace UiPath.Caching.Migration;

/// <summary>Formats logical standard keys without the connector prefix.</summary>
/// <remarks>Parsing a formatted key returns its canonical caller key and all parts in declared order. Formatting those results reproduces the exact key, which every matching pattern must cover.</remarks>
public interface IStandardKeyFormat
{
    /// <summary>The stable, unique names of the parts in wire order.</summary>
    IReadOnlyList<string> Parts { get; }

    /// <summary>Receives the caller key and the current parts, which may be reused across calls.</summary>
    string Format(string key, StandardKeyParts parts);

    /// <summary>Receives the complete standard key and reads its caller key and parts, including values from other registrations.</summary>
    bool TryParse(string standardKey, out string key, out StandardKeyParts parts);

    /// <summary>Identifies keys under the exact keyspace prefix so unreadable keys can block a drain.</summary>
    bool IsInKeyspace(string standardKey) => false;

    /// <summary>Returns a Redis glob over the given parts, with an unset part matching every value.</summary>
    string Pattern(StandardKeyParts parts);
}
