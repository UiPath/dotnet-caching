using System.Collections.Concurrent;

namespace UiPath.Caching.Broadcast;

public sealed class DefaultTopicKeyStrategy(char? separator = null) : ITopicKeyStrategy
{
    private readonly char _separator = separator ?? CacheOptions.KeySeparator;

    /// <summary>Cached per type: a generic type's friendly name is built with a <see cref="System.Text.StringBuilder"/>, and the strategy runs on every cache operation.</summary>
    private readonly ConcurrentDictionary<Type, TopicKey> _keys = new();

    private KeyLayout? _layout;

    public KeyLayout Layout => _layout ??= new(_separator, KeyPlacement.Prefix, string.Empty);

    public TopicKey GetTopicKey(Type topicType) =>
        _keys.GetOrAdd(topicType, static (type, separator) => type.GetCacheFriendlyTypeName(separator), _separator);
}
