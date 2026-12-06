namespace UiPath.Caching;

/// <summary>What the caller's read of the inner tier, just before a generation, told of the key.</summary>
internal enum InnerRead : byte
{
    /// <summary>No read the generation may count on: none was made, or it is too old.</summary>
    None,

    /// <summary>The tier answered that the key is absent.</summary>
    Missed,

    /// <summary>The read failed before the tier answered (<see cref="IUnconfirmedMiss"/>), so the key may hold a value: the generation keeps its value locally only.</summary>
    Unconfirmed,
}
