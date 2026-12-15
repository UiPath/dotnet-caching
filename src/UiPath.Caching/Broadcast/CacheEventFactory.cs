using System.Collections.Immutable;

namespace UiPath.Caching.Broadcast;

public sealed class CacheEventFactory(IOptions<CacheOptions> optionsAccessor) : ICacheEventFactory
{
    private readonly Uri? _sourceUri = optionsAccessor.Value.SourceUri ?? CacheOptions.MachineUri;

    public ICacheEvent Create(string cacheName, string eventType, CacheEventData eventData, string? id = null)
    {
        if (string.IsNullOrWhiteSpace(eventType))
        {
            throw new ArgumentException("Value cannot be null or whitespace.", nameof(eventType));
        }

        return new CacheEvent
        {
            Id = id ?? Guid.NewGuid().ToString(),
            Type = eventType.Trim(),
            Source = _sourceUri,
            Data = eventData,
        };
    }

    public bool IsKnown(string? eventType) =>
         !string.IsNullOrEmpty(eventType) && KnownTypes.Set.Contains(eventType);

    // Built on the first IsKnown rather than at host start: the reflection and the set cost start time.
    private static class KnownTypes
    {
        internal static readonly ImmutableHashSet<string> Set = typeof(KnownEventTypes).GetAllPublicConstantValues<string>().ToImmutableHashSet(StringComparer.OrdinalIgnoreCase);
    }
}
