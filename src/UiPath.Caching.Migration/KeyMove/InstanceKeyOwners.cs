namespace UiPath.Caching.Migration.KeyMove;

internal static class InstanceKeyOwners
{
    /// <summary>The ownership of a key for the instance move of <paramref name="group"/>, from the owners every registration gives it. A key no cache owns belongs to the group, except in the scan of a library cache definition, where it is nobody's: such a scan is as wide as the definition's keys, and a key outside them must never be copied or deleted.</summary>
    public static Func<string, InstanceKeyOwnership> Of(IGroupKeySpace space, string group)
    {
        var caches = space.CacheIds(group).ToHashSet(StringComparer.Ordinal);
        return key =>
        {
            var owners = space.OwnersOf(group, MoveSide.Standard, key);
            return owners.Count == 0 && space.IsLibraryKey(group, key) ? InstanceKeyOwnership.Foreign : Classify(owners, caches);
        };
    }

    /// <summary>The most fields of a key a cache of the group keeps as a hash, 0 for a string key: a marker cleanup compares a hash by its digest.</summary>
    public static Func<string, int> HashFieldsOf(IGroupKeySpace space, string group, int maxHashFields)
    {
        var caches = space.CacheIds(group).ToHashSet(StringComparer.Ordinal);
        return key => space.OwnersOf(group, MoveSide.Standard, key, KeyMoveKind.Hash).Any(caches.Contains) ? maxHashFields : 0;
    }

    /// <summary>The cache of a key that one cache of <paramref name="group"/> owns alone; empty for any other key.</summary>
    public static Func<string, string> CacheOf(IGroupKeySpace space, string group)
    {
        var caches = space.CacheIds(group).ToHashSet(StringComparer.Ordinal);
        return key => space.OwnersOf(group, MoveSide.Standard, key) is [var only] && caches.Contains(only) ? only : string.Empty;
    }

    /// <summary>Whether the mover retires a key it scans, as a library cache's key it deletes from the source and copies nowhere: true when one library cache owns it alone, false when none does, and null when a library cache owns it together with another cache, a claim the mover cannot settle and must not act on.</summary>
    public static Func<string, bool?> RetirementOf(IGroupKeySpace space, string group, IReadOnlySet<string> libraryCaches) =>
        key =>
        {
            var owners = space.OwnersOf(group, MoveSide.Standard, key);
            if (!owners.Any(libraryCaches.Contains))
            {
                return false;
            }

            return owners.Count == 1 ? true : null;
        };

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
