namespace UiPath.Caching;

/// <summary>Where the cache part of a key, such as the application and keyspace, sits against the name.</summary>
public enum KeyPlacement
{
    /// <summary>The cache part leads: <c>app:keyspace:name</c>.</summary>
    Prefix,

    /// <summary>The cache part trails: <c>name:app:keyspace</c>.</summary>
    Suffix,
}
