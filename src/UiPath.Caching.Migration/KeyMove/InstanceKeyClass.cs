namespace UiPath.Caching.Migration.KeyMove;

internal enum InstanceKeyClass
{
    Data,
    Invalid,
    Set,
    Stream,
    Control,
    SlotControl,
    TransferRecord,
    Claim,
    WriteDeadline,
    NodeList,

    /// <summary>The stream maintainer's lock or a quarantine hash of one of its streams: infrastructure, not data.</summary>
    Maintainer,
    Lock,
    ForeignSource,

    /// <summary>An in-place key of a registered cache that no scan of the move can select, which the start may leave on the source up to a cap.</summary>
    InPlaceLeftover,

    /// <summary>A record the router keeps for a group outside the library prefix, such as its cutover acknowledgements.</summary>
    RouterRecord,
}
