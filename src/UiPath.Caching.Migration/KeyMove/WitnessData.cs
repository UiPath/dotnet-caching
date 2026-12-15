namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What a witness sample reads of the data key besides its evidence.</summary>
internal enum WitnessData
{
    /// <summary>Nothing.</summary>
    None,

    /// <summary>The string value.</summary>
    Value,

    /// <summary>The hash, as <see cref="InstanceHashBlob"/> encodes it.</summary>
    Hash,
}
