namespace UiPath.Caching;

internal abstract class RehydrateOverride
{
    public DateTimeOffset? Expiration { get; set; }

    public IDictionary<string, string?>? Metadata { get; set; }

    public bool SkipFailSafe { get; set; }

    public bool NotModified { get; set; }

    public ICacheEntry? LocalEntry { get; protected set; }

    public abstract void SawLocal();

    public abstract void SawStamped(ICacheEntry seen, object stamp, IStampedTier tier, CachePolicy policy);

    public abstract void BeforeConfirmedStore();
}
