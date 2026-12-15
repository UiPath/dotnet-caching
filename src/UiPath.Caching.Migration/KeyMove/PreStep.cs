namespace UiPath.Caching.Migration.KeyMove;

internal enum PreStep
{
    None,

    /// <summary>The owned standard-key inventory, a purge of any key it finds, and the inventory again, before the switch to copying.</summary>
    StandardInventory,

    /// <summary>Sweep the standard keys before the flip to off.</summary>
    SweepStandard,
}
