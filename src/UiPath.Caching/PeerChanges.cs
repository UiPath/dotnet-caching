using System.Text.Json;

namespace UiPath.Caching;

/// <summary>What a peer's event says: its cause where it names one, its type otherwise.</summary>
internal static class PeerChanges
{
    private const string WriteCause = "write";
    private const string FillCause = "fill";
    private const string RefreshCause = "refresh";
    private const string UndoCause = "undo";

    // Shared by every event of the cause: nothing changes the properties of an event after it is made.
    private static readonly Dictionary<string, object?> WriteProperties = Properties(WriteCause);
    private static readonly Dictionary<string, object?> FillProperties = Properties(FillCause);
    private static readonly Dictionary<string, object?> RefreshProperties = Properties(RefreshCause);
    private static readonly Dictionary<string, object?> UndoProperties = Properties(UndoCause);

    public static IDictionary<string, object?>? PropertiesOf(EventCause cause) => cause switch
    {
        EventCause.Write => WriteProperties,
        EventCause.Fill => FillProperties,
        EventCause.Refresh => RefreshProperties,
        EventCause.Undo => UndoProperties,
        _ => null,
    };

    public static PeerChange Of(ICacheEvent value)
    {
        switch (TextOf(value, KnownFieldNames.CauseKey))
        {
            case WriteCause:
                return PeerChange.Write;
            case FillCause or RefreshCause:
                return PeerChange.None;
            case UndoCause:
                return PeerChange.Undo;
        }

        if (Is(value, KnownEventTypes.CacheRemoved) || Is(value, KnownEventTypes.TopicInvalidated))
        {
            return PeerChange.Removal;
        }

        return Is(value, KnownEventTypes.CacheSet) ? PeerChange.Write : PeerChange.None;
    }

    /// <summary>What the keys that an invalidated topic is about start with; empty for all of them.</summary>
    public static string PrefixOf(ICacheEvent value) => TextOf(value, KnownFieldNames.PrefixKey) ?? string.Empty;

    // The version without a value is for 3.1.x nodes, which take a removal with other properties for a refresh, and a set for no write.
    private static Dictionary<string, object?> Properties(string cause) => new(StringComparer.Ordinal) { [KnownFieldNames.CauseKey] = cause, [KnownFieldNames.VersionKey] = null };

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
