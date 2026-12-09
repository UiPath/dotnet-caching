namespace UiPath.Caching.KeyMove;

internal static class InstanceKeyOwners
{
    /// <summary>The ownership of a key for the instance move of <paramref name="group"/>, from the owners every registration gives it.</summary>
    public static Func<string, InstanceKeyOwnership> Of(IGroupKeySpace space, string group)
    {
        var caches = space.CacheIds(group).ToHashSet(StringComparer.Ordinal);
        return key => Classify(space.OwnersOf(group, MoveSide.Standard, key), caches);
    }

    private static InstanceKeyOwnership Classify(IReadOnlyList<string> owners, HashSet<string> caches)
    {
        var inside = owners.Count(caches.Contains);
        if (inside == owners.Count)
        {
            return InstanceKeyOwnership.Group;
        }

        return inside == 0 ? InstanceKeyOwnership.Foreign : InstanceKeyOwnership.Shared;
    }
}
