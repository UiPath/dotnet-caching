namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What the pause of one leader pass did to the group's state.</summary>
internal enum InstancePassOutcome
{
    Unchanged,
    Written,
    Refused,

    /// <summary>A new leader could not read the generations to compare with, so the pass ends and the next one reads them again.</summary>
    Unseeded,
}
