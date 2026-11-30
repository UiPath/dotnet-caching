namespace UiPath.Caching;

/// <summary>Layered options that hold a <see cref="CacheEntryOptions"/>, and the anchor of its deadline when they have one.</summary>
internal interface ILayeredEntryOptions<TSelf> : ILayeredOptions<TSelf>
    where TSelf : struct, ILayeredEntryOptions<TSelf>
{
    static abstract CacheEntryOptions EntryOf(in TSelf options);

    static abstract WriteAnchor? AnchorOf(in TSelf options);
}
