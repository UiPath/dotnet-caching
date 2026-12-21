namespace UiPath.Caching;

internal static class ConditionalWriteArguments
{
    /// <summary>A lifetime that is given has to be positive, whichever cache or route the call ends up on.</summary>
    public static void ThrowIfNotPositive(HashCacheEntryOptions options)
    {
        if (options.TimeToLive is { } life && life <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(options), life, "The time to live of a conditional write must be a positive duration; leave it out to keep the lifetime the hash has.");
        }
    }
}
