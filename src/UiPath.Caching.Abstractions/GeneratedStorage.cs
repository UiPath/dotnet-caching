namespace UiPath.Caching;

/// <summary>Where a generated value is kept, as <see cref="GeneratedValue{T}.Storage"/> asks.</summary>
public enum GeneratedStorage
{
    /// <summary>The local tier and the distributed tier, announced to peers: what every generated value gets by default.</summary>
    Both = 0,

    /// <summary>The local tier of this node only: no distributed write and no peer event. Not kept over a value the local tier gained while the generator ran. A cache without a local tier keeps nothing.</summary>
    MemoryOnly = 1,

    /// <summary>Returned to the caller and to the calls that joined its run, and kept nowhere. Under the distributed lock each node that takes the lock runs its generator again.</summary>
    None = 2,
}
