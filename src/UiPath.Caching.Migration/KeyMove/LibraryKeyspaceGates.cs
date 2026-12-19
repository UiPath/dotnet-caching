using static UiPath.Caching.Migration.KeyMove.KeyMoveGateIds;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The start check of the library cache definitions of an instance move: each owns a keyspace of its own, so a key is never two caches'.</summary>
internal static class LibraryKeyspaceGates
{
    /// <summary>A refusal for each pair of definitions, of any group, whose keys can overlap; null when the keyspaces are apart.</summary>
    public static IReadOnlyList<GateFailure>? Check(IReadOnlyList<(string Cache, LibraryKeyspace Keyspace)> definitions)
    {
        var ordered = definitions.OrderBy(definition => definition.Cache, StringComparer.Ordinal).ToArray();
        var failures = new List<GateFailure>();
        for (var i = 0; i < ordered.Length; i++)
        {
            for (var j = i + 1; j < ordered.Length; j++)
            {
                if (ordered[i].Keyspace.Overlaps(ordered[j].Keyspace))
                {
                    failures.Add(new GateFailure(StartLibraryPrefixOverlap, $"caches={ordered[i].Cache},{ordered[j].Cache}"));
                }
            }
        }

        return failures.Count == 0 ? null : failures;
    }
}
