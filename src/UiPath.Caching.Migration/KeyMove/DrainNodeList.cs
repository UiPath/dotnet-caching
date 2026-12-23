using UiPath.Caching.Negotiation;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>One read of the node list as the stream drain judges it: the nodes that left or went stale, and the names that have an entry at all, which is null when no node is fresh.</summary>
internal sealed record DrainNodeList(IReadOnlyCollection<string>? Departed, IReadOnlySet<string>? Listed, TimeSpan Fresh, TimeSpan Gone)
{
    /// <summary>A router node may have only its router entry, so every field counts as an entry of its node, whether or not it parses.</summary>
    public static DrainNodeList Of(IReadOnlyCollection<string>? departed, IReadOnlyList<NodeEntry> entries, TimeSpan fresh, TimeSpan gone)
    {
        var listed = entries.Select(entry => NameOf(entry.Field)).ToHashSet(StringComparer.Ordinal);
        return new DrainNodeList(departed, entries.Any(entry => entry.Age <= fresh && IsPresent(entry.Text)) ? listed : null, fresh, gone);
    }

    private static string NameOf(string field) =>
        field.EndsWith(RouterAdvertisement.FieldSuffix, StringComparison.Ordinal) ? field[..^RouterAdvertisement.FieldSuffix.Length] : field;

    private static bool IsPresent(string text) =>
        (NodeAdvertisement.TryParse(text, out var node) && !node.Left) || (RouterAdvertisement.TryParse(text, out var router) && !router.Left);
}
