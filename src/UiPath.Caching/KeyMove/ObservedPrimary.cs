using System.Globalization;
using System.Net;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>One primary as a CLUSTER NODES view shows it.</summary>
internal readonly record struct ObservedPrimary(string? NodeId, EndPoint? EndPoint, string? Raw, IReadOnlyList<SlotRange> Slots)
{
    public static ObservedPrimary Of(ClusterNode node) => new(node.NodeId, node.EndPoint, node.Raw, [.. node.Slots]);

    /// <summary>Reads the configuration epoch from a CLUSTER NODES line.</summary>
    public static long ReadEpoch(string? raw)
    {
        var fields = raw?.Split(' ', StringSplitOptions.RemoveEmptyEntries);
        return fields is { Length: >= 8 } && long.TryParse(fields[6], NumberStyles.None, CultureInfo.InvariantCulture, out var epoch)
            ? epoch
            : throw new RedisException("Redis did not return a primary configuration epoch.");
    }

    /// <summary>Whether the view lists exactly the expected primaries with the same node ids, epochs and slots.</summary>
    public static bool Agrees(IReadOnlyList<MasterLayout> expected, IReadOnlyList<ObservedPrimary> observed) =>
        observed.Count == expected.Count && expected.All(master => observed.Any(node =>
            node.NodeId == master.NodeId && node.EndPoint is { } endpoint && EndPointMatch.Same(endpoint, master.Endpoint) && ReadEpoch(node.Raw) == master.ConfigEpoch &&
            node.Slots.OrderBy(range => range.From).SequenceEqual(master.Slots.OrderBy(range => range.From))));
}
