namespace UiPath.Caching;

/// <summary>The answers for any tier: one the library does not know may have met a windowed frame, and keeps no bounds.</summary>
internal static class FrameTiers
{
    /// <summary>Asked after an answer arrived, on every use; never stored.</summary>
    public static bool MayHaveMet(object tier) => tier is not IFrameTier known || known.MetWindowedFrame;

    /// <summary>Asked once, when a cache or a path client is built.</summary>
    public static bool KeepsBounds(object tier) => tier is IFrameTier { KeepsBounds: true };
}
