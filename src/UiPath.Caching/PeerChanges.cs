using System.Text.Json;

namespace UiPath.Caching;

/// <summary>What a peer's event says: its cause where it names one, its type otherwise.</summary>
internal static class PeerChanges
{
    private const string WriteCause = "write";
    private const string FillCause = "fill";
    private const string RefreshCause = "refresh";
    private const string UndoCause = "undo";

    /// <summary>New ones for each event, since an event factory may add to them.</summary>
    public static IDictionary<string, object?>? PropertiesOf(EventCause cause) => TextOf(cause) is { } text ? Properties(text) : null;

    /// <summary>The value of <see cref="KnownFieldNames.CauseKey"/>; null for an event that names no cause.</summary>
    public static string? TextOf(EventCause cause) => cause switch
    {
        EventCause.Write => WriteCause,
        EventCause.Fill => FillCause,
        EventCause.Refresh => RefreshCause,
        EventCause.Undo => UndoCause,
        _ => null,
    };

    public static PeerChangeKinds Of(ICacheEvent value)
    {
        switch (TextOf(value, KnownFieldNames.CauseKey))
        {
            case WriteCause:
                return PeerChangeKinds.Write;
            case FillCause or RefreshCause:
                return PeerChangeKinds.None;
            case UndoCause:
                return PeerChangeKinds.Undo;
        }

        if (Is(value, KnownEventTypes.CacheRemoved) || Is(value, KnownEventTypes.TopicInvalidated))
        {
            return PeerChangeKinds.Removal;
        }

        return Is(value, KnownEventTypes.CacheSet) ? PeerChangeKinds.Write : PeerChangeKinds.None;
    }

    /// <summary>What the keys that an invalidated topic is about start with; empty for all of them.</summary>
    public static string PrefixOf(ICacheEvent value) => TextOf(value, KnownFieldNames.PrefixKey) ?? string.Empty;

    // The version without a value is for 3.1.x nodes, which take a removal with other properties for a refresh, and a set for no write.
    private static Dictionary<string, object?> Properties(string cause) => new(2, StringComparer.Ordinal) { [KnownFieldNames.CauseKey] = cause, [KnownFieldNames.VersionKey] = null };

    // In process the text arrives as it was sent; after a decode an unknown property stays a JsonElement.
    private static string? TextOf(ICacheEvent value, string name)
    {
        if (value.Data?.Properties is not { } properties || !properties.TryGetValue(name, out var text))
        {
            return null;
        }

        if (text is not JsonElement { ValueKind: JsonValueKind.String } element)
        {
            return text as string;
        }

        try
        {
            return element.GetString();
        }
        catch (InvalidOperationException)
        {
            // A string with a lone surrogate cannot be decoded: it says no more than an absent one.
            return null;
        }
    }

    private static bool Is(ICacheEvent value, string type) => string.Equals(value.Type, type, StringComparison.OrdinalIgnoreCase);
}
