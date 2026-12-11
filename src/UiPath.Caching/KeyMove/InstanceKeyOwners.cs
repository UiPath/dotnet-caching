namespace UiPath.Caching.KeyMove;

internal static class InstanceKeyOwners
{
    /// <summary>The ownership of a key for the instance move of <paramref name="group"/>, from the owners every registration gives it.</summary>
    public static Func<string, InstanceKeyOwnership> Of(IGroupKeySpace space, string group)
    {
        var caches = space.CacheIds(group).ToHashSet(StringComparer.Ordinal);
        return key => Classify(space.OwnersOf(group, MoveSide.Standard, key), caches);
    }

    /// <summary>The most fields of a key a cache of the group keeps as a hash, 0 for a string key: a marker cleanup compares a hash by its digest.</summary>
    public static Func<string, int> HashFieldsOf(IGroupKeySpace space, string group, int maxHashFields)
    {
        var caches = space.CacheIds(group).ToHashSet(StringComparer.Ordinal);
        return key => space.OwnersOf(group, MoveSide.Standard, key, KeyMoveKind.Hash).Any(caches.Contains) ? maxHashFields : 0;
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
