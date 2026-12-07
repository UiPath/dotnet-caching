namespace UiPath.Caching.Broadcast;

/// <summary>Lets a tier that was built with its own masking policy pass that decision into the change tokens it creates.</summary>
internal interface IMaskedChangeTokenFactory
{
    /// <summary>What every token of one cache shares, made once by the cache so that a token holds one reference to it.</summary>
    object CreateContext(string cacheName, KeyMasker masker, bool ignoreSubscriptionGaps = false);

    /// <param name="context">What <see cref="CreateContext"/> of this factory returned. Any other object is refused with an <see cref="ArgumentException"/> that names both types.</param>
    ICacheChangeToken Create(string token, ITopic<ICacheEvent> topic, Type entryType, CacheKey callerKey, object context);
}
