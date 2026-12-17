namespace UiPath.Caching.Migration;

/// <summary>Reads the node hash for the cutover; an entry naming no application counts as ours, so it can only hold a gate, never open one.</summary>
internal static class CutoverGateEvaluator
{
    public const string UnattributedNode = "unattributed_node";
    public const string OwnEntryMissing = "own_entry_missing";
    public const string StreamReaderWithoutRouter = "stream_reader_without_router";

    /// <param name="streamReaders">The live consumer groups on the application's stream keys that the check counts, or null with no such check; one that no fresh router entry accounts for holds the gate.</param>
    public static CutoverVerdict Evaluate(IReadOnlyList<NodeEntry> nodes, string? scope, string ownField, IReadOnlyCollection<string> groups, TimeSpan fresh, StreamReads? streamReaders = null)
    {
        var routers = FreshRouters(nodes, fresh);
        var ours = routers.Where(pair => InScope(pair.Value, scope)).ToList();
        if (!ours.Any(pair => pair.Key == ownField))
        {
            return new CutoverVerdict(new HashSet<string>(), OwnEntryMissing, []);
        }

        // What names no application may be ours or anyone's: it holds the gate, and its cutover, if it has one, approves nothing.
        if (ours.Any(pair => pair.Value.Scope is null))
        {
            return new CutoverVerdict(new HashSet<string>(), UnattributedNode, []);
        }

        // The application's own source identities, which a router entry names with `as`: the library advertisement and the stream group of a node of this application carry one of them, not the router's identity.
        var applications = new HashSet<string>(routers.Values.Select(entry => entry.ApplicationSource).OfType<string>(), StringComparer.OrdinalIgnoreCase);
        foreach (var node in nodes)
        {
            // A library advertisement is judged through the router entry of its node, whoever it belongs to; with none, it may be ours and has no cutover.
            if (node.Age <= fresh
                && !node.Field.EndsWith(RouterAdvertisement.FieldSuffix, StringComparison.Ordinal)
                && IsLiveLibraryAdvertisement(node.Text)
                && !routers.ContainsKey(node.Field + RouterAdvertisement.FieldSuffix)
                && !applications.Contains(node.Field))
            {
                return new CutoverVerdict(new HashSet<string>(), UnattributedNode, []);
            }
        }

        // A stream consumer group is a node that may advertise nothing, as a 3.1.x node does. A router entry accounts for it: by `as`, or by being the router's own identity. A group of a named stack belongs to the node whose `as`, without its query, the name starts with.
        if (streamReaders is { SinceRead.Count: > 0 } reads)
        {
            var unaccounted = Unaccounted(nodes, scope, fresh, reads);
            if (unaccounted.Count > 0)
            {
                return new CutoverVerdict(new HashSet<string>(), StreamReaderWithoutRouter, [], unaccounted);
            }
        }

        var satisfied = new HashSet<string>(StringComparer.Ordinal);
        foreach (var group in groups.Where(group => ours.All(pair => pair.Value.Has(RouterAdvertisement.Cutover + group))))
        {
            satisfied.Add(group);
        }

        return new CutoverVerdict(satisfied, null, [.. ours.Select(pair => pair.Key)]);
    }

    /// <summary>A fresh router entry of this application that reports the group switched.</summary>
    public static bool SwitchedBy(IReadOnlyList<NodeEntry> nodes, string? scope, string group, TimeSpan fresh) =>
        FreshRouters(nodes, fresh).Values.Any(entry => InScope(entry, scope) && entry.Has(RouterAdvertisement.SwitchedPrefix + group));

    /// <summary>The identities that a router entry no older than <paramref name="young"/>, and that has not left, accounts for whenever their groups were read: what <see cref="IStreamReaders.Account"/> is told.</summary>
    public static HashSet<string> LiveIdentities(IReadOnlyList<NodeEntry> nodes, string? scope, TimeSpan young, bool ownStreams)
    {
        var live = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var (identity, earliest) in Accounted(nodes, scope, young, ownStreams, TimeSpan.Zero))
        {
            if (earliest == TimeSpan.MinValue)
            {
                live.Add(identity);
            }
        }

        return live;
    }

    // A read on a stream of the application's own needs an entry of the application; a read on any other stream, an entry of any application.
    private static List<string> Unaccounted(IReadOnlyList<NodeEntry> nodes, string? scope, TimeSpan fresh, StreamReads reads)
    {
        var unaccounted = new SortedSet<string>(StringComparer.Ordinal);
        AddUnaccounted(unaccounted, Accounted(nodes, scope, fresh, ownStreams: false, reads.Slack), reads.SinceRead, reads.ListedBefore);
        if (reads.SinceOwnRead.Count > 0)
        {
            AddUnaccounted(unaccounted, Accounted(nodes, scope, fresh, ownStreams: true, reads.Slack), reads.SinceOwnRead, reads.ListedBefore);
        }

        return [.. unaccounted];
    }

    private static void AddUnaccounted(SortedSet<string> unaccounted, Dictionary<string, TimeSpan> accounted, IReadOnlyDictionary<string, TimeSpan> sinceRead, TimeSpan listedBefore)
    {
        foreach (var (group, since) in sinceRead)
        {
            if (!Accounts(accounted, group, since + listedBefore))
            {
                unaccounted.Add(group);
            }
        }
    }

    private static bool Accounts(Dictionary<string, TimeSpan> accounted, string group, TimeSpan sinceRead)
    {
        if (accounted.TryGetValue(group, out var earliest) && sinceRead >= earliest)
        {
            return true;
        }

        var stacks = StreamReaders.StacksOf(group);
        return !stacks.IsEmpty && accounted.GetAlternateLookup<ReadOnlySpan<char>>().TryGetValue(stacks, out earliest) && sinceRead >= earliest;
    }

    // Each identity a fresh router entry names, with the least time since a read that the entry accounts for. A node that stopped keeps its group until the group has been idle for the liveness window, which its departing entry outlasts, so the entry accounts for the reads up to its writing. A later read is another process's under the same identity, which may be an older build. The application's identity also stands for the groups of its named stacks, under the start their names share.
    private static Dictionary<string, TimeSpan> Accounted(IReadOnlyList<NodeEntry> nodes, string? scope, TimeSpan fresh, bool ownStreams, TimeSpan slack)
    {
        var accounted = new Dictionary<string, TimeSpan>(StringComparer.OrdinalIgnoreCase);
        foreach (var node in nodes)
        {
            if (!IsFreshRouter(node, fresh, out var entry) || (ownStreams && entry.Scope != scope))
            {
                continue;
            }

            var earliest = entry.Left ? node.Age - slack : TimeSpan.MinValue;
            Account(accounted, node.Field[..^RouterAdvertisement.FieldSuffix.Length], earliest);
            if (entry.ApplicationSource is { } source)
            {
                Account(accounted, source, earliest);
                Account(accounted, StreamReaders.StacksOfNode(source), earliest);
            }
        }

        return accounted;
    }

    private static void Account(Dictionary<string, TimeSpan> accounted, string identity, TimeSpan earliest)
    {
        if (!accounted.TryGetValue(identity, out var known) || earliest < known)
        {
            accounted[identity] = earliest;
        }
    }

    private static Dictionary<string, RouterAdvertisement> FreshRouters(IReadOnlyList<NodeEntry> nodes, TimeSpan fresh)
    {
        var routers = new Dictionary<string, RouterAdvertisement>(StringComparer.Ordinal);
        foreach (var node in nodes)
        {
            if (IsFreshRouter(node, fresh, out var advertisement) && !advertisement.Left)
            {
                routers[node.Field] = advertisement;
            }
        }

        return routers;
    }

    private static bool IsFreshRouter(NodeEntry node, TimeSpan fresh, [NotNullWhen(true)] out RouterAdvertisement? advertisement)
    {
        advertisement = null;
        return node.Age <= fresh && node.Field.EndsWith(RouterAdvertisement.FieldSuffix, StringComparison.Ordinal) && RouterAdvertisement.TryParse(node.Text, out advertisement);
    }

    private static bool InScope(RouterAdvertisement advertisement, string? scope) =>
        advertisement.Scope is not { } other || scope is null || other == scope;

    private static bool IsLiveLibraryAdvertisement(string text)
    {
        var hasReads = false;
        foreach (var field in text.Split(';'))
        {
            if (field.StartsWith("vr=", StringComparison.Ordinal))
            {
                hasReads = true;
            }
            else if (field == "left=1")
            {
                return false;
            }
        }

        return hasReads;
    }
}
