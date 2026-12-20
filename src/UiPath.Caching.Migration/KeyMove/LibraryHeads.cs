namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The one rule that keeps a library cache apart from everything else on the instance: the text its keys start with is no start of, and is not started by, the text the keys of any other family start with.</summary>
/// <remarks>
/// A library cache owns every key under its head, a key the move retires from the source as cache data the factory refills. A routed cache, a stream, the node list, a lock, a quarantine hash and the move's own records
/// all hold values that must never be taken for it, so each family is named by the literal text its keys start with, and one head that begins the other is refused: no key shape needs to be worked out.
/// A family whose head cannot be bounded is a head of no text, which every head starts with, so it is refused as well.
/// </remarks>
internal static class LibraryHeads
{
    /// <summary>Refuses a library cache whose head starts, or is started by, the head of another library cache or of a family.</summary>
    /// <param name="libraries">Each library cache and every form of the head its keys start with: unwrapped, which also stands for a caller key with a tag of its own, and wrapped when the key format shards.</param>
    /// <param name="families">What else keeps keys on the instance: what holds them, and the head they start with. A null head names a family that does not exist on this application.</param>
    /// <exception cref="InvalidOperationException">Two heads where one starts the other.</exception>
    public static void Require(IEnumerable<(string Name, IReadOnlyList<string> Heads)> libraries, IEnumerable<(string Holder, string? Head)> families)
    {
        var owners = libraries.OrderBy(library => library.Name, StringComparer.Ordinal).ToArray();
        foreach (var (holder, head) in families)
        {
            if (head is not null && owners.FirstOrDefault(library => library.Heads.Any(form => Related(form, head))) is { Name: not null } clash)
            {
                var shown = clash.Heads.First(form => Related(form, head));
                throw new InvalidOperationException($"The library cache '{clash.Name}' (keys starting '{shown}') and {holder} (keys starting '{head}') could write the same key: a library cache needs a prefix of its own, apart from every namespace the router and the application use, so give it a key strategy prefix that neither starts nor is started by the other.");
            }
        }

        for (var i = 0; i < owners.Length; i++)
        {
            for (var j = i + 1; j < owners.Length; j++)
            {
                if (owners[i].Heads.SelectMany(a => owners[j].Heads.Select(b => (A: a, B: b))).Cast<(string A, string B)?>().FirstOrDefault(pair => Related(pair!.Value.A, pair.Value.B)) is { } pair)
                {
                    throw new InvalidOperationException($"The library caches '{owners[i].Name}' (keys starting '{pair.A}') and '{owners[j].Name}' (keys starting '{pair.B}') could write the same key: each library cache needs a prefix of its own, which neither starts nor is started by the other.");
                }
            }
        }
    }

    private static bool Related(string first, string second) =>
        first.StartsWith(second, StringComparison.Ordinal) || second.StartsWith(first, StringComparison.Ordinal);
}
