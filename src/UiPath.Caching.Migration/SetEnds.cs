namespace UiPath.Caching.Migration;

/// <summary>The data of the old and the new side of a set cache's keys.</summary>
internal readonly record struct SetEnds(KeyMoveData Old, KeyMoveData New);
