namespace UiPath.Caching.KeyMove;

/// <summary>What the registrations say about set caches keyed on the new side: before Done the leader drains only the old layout, so such a set hides from it.</summary>
internal interface INewSideSetGroups
{
    /// <summary>The set caches of the group keyed on the new side, in name order.</summary>
    IReadOnlyList<string> NewSideSetCaches(string group);

    /// <summary>The group's sides are two instances, where a set keys the same on both, so the new-side checks do not apply.</summary>
    bool SidesOnInstances(string group);
}
