using System.Net;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class ClusterLayout
{
    private readonly EndPoint?[] _owners = new EndPoint?[HashSlot.Count];

    public ClusterLayout(IReadOnlyList<MasterLayout> masters, IReadOnlySet<int>? unsettled = null, IReadOnlyList<EndPoint>? replicaEndpoints = null)
    {
        Masters = masters;
        Unsettled = unsettled ?? new HashSet<int>();
        ReplicaEndpoints = replicaEndpoints;
        foreach (var master in masters)
        {
            foreach (var range in master.Slots)
            {
                for (var slot = range.From; slot <= range.To; slot++)
                {
                    _owners[slot] = master.Endpoint;
                }
            }
        }
    }

    public IReadOnlyList<MasterLayout> Masters { get; }

    /// <summary>The configured replica node list, including disconnected replicas. Null means the node list is unknown.</summary>
    public IReadOnlyList<EndPoint>? ReplicaEndpoints { get; }

    /// <summary>Slots that are migrating or importing: a write there may land on the node the owner is handing the slot to, which no WAIT on the owner covers.</summary>
    public IReadOnlySet<int> Unsettled { get; }

    /// <summary>The slots a CLUSTER NODES line shows in transit: <c>[93-&gt;-id]</c> migrating, <c>[77-&lt;-id]</c> importing.</summary>
    public static IEnumerable<int> ParseTransitions(string nodeLine) =>
        TransitionPattern().Matches(nodeLine).Select(m => int.Parse(m.Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture));

    public bool IsSettledAndComplete()
    {
        if (Unsettled.Count != 0)
        {
            return false;
        }

        var next = 0;
        foreach (var range in Masters.SelectMany(master => master.Slots).OrderBy(range => range.From))
        {
            if (range.From != next || range.To < range.From)
            {
                return false;
            }

            next = range.To + 1;
        }

        return next == HashSlot.Count;
    }

    public bool HasSamePrimaryIdentities(ClusterLayout other) =>
        Masters.Count == other.Masters.Count && Masters.All(master => other.Masters.Any(candidate =>
            EndPointMatch.Same(master.Endpoint, candidate.Endpoint) && master.NodeId == candidate.NodeId && master.ConfigEpoch == candidate.ConfigEpoch));

    public EndPoint OwnerOf(int slot) =>
        _owners[slot] ?? throw new RedisException($"No master owns slot {slot}.");

    public MasterLayout MasterAt(EndPoint endpoint) =>
        Masters.First(m => EndPointMatch.Same(m.Endpoint, endpoint));

    public ClusterLayout WithUnsettled(IEnumerable<int> slots) => new(Masters, new HashSet<int>(slots), ReplicaEndpoints);

    public IReadOnlyList<int> MovedSince(ClusterLayout other, IEnumerable<int> slots) =>
        [.. slots.Where(s => !EndPointMatch.Same(OwnerOf(s), other.OwnerOf(s)))];

    /// <summary>Both layouts list the same primaries, slotless ones included, and give every slot to the same one.</summary>
    public bool SamePrimaries(ClusterLayout other) =>
        Masters.All(master => other.Masters.Any(candidate => EndPointMatch.Same(master.Endpoint, candidate.Endpoint))) &&
        other.Masters.All(master => Masters.Any(candidate => EndPointMatch.Same(master.Endpoint, candidate.Endpoint))) &&
        MovedSince(other, Enumerable.Range(0, HashSlot.Count)).Count == 0;

    // A CLUSTER NODES line is short and comes from the server, but a match is still bounded in time.
    [System.Text.RegularExpressions.GeneratedRegex(@"\[(\d+)-[<>]-", System.Text.RegularExpressions.RegexOptions.CultureInvariant, matchTimeoutMilliseconds: 1000)]
    private static partial System.Text.RegularExpressions.Regex TransitionPattern();
}
