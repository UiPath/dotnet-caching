namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What a snapshot reads under the control identity, so each comparison loads only what it compares.</summary>
[Flags]
internal enum InstanceReads
{
    /// <summary>The identity alone.</summary>
    None = 0,

    /// <summary>The value.</summary>
    Value = 1,

    /// <summary>Whether the value is present, without the value.</summary>
    Presence = 64,

    /// <summary>The remaining life of the value.</summary>
    Life = 2,

    /// <summary>The fence.</summary>
    Fence = 4,

    /// <summary>The marker.</summary>
    Marker = 8,

    /// <summary>This side's token set and checkpoint token set.</summary>
    Tokens = 16,

    /// <summary>Both sets of witnesses this side holds of its peer.</summary>
    PeerWitnesses = 32,

    /// <summary>The token sets and both sets of witnesses this side holds of its peer.</summary>
    Witnesses = PeerWitnesses | Tokens,

    /// <summary>Everything SNAP compares and publishes.</summary>
    Snapshot = Value | Life | Fence | Marker | Witnesses,
}
