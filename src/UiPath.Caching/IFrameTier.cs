namespace UiPath.Caching;

/// <summary>A tier of the library that says whether one of its answers can have come out of a frame with a window, and whether it bounds every such entry it hands up.</summary>
internal interface IFrameTier
{
    /// <summary>Whether an answer of this tier can have come out of a frame with a window; once true, never false again.</summary>
    bool MetWindowedFrame { get; }

    /// <summary>Whether every entry this tier hands up that came out of a frame with a window carries its bounds; fixed when the tier is built.</summary>
    bool KeepsBounds { get; }

    /// <summary>The clock that measures observed bounds when the tier can establish it.</summary>
    TimeProvider? ObservedClock { get; }
}
