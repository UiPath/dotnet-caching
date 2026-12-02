namespace UiPath.Caching;

/// <summary>The non-generic base of the library's entry for a value that came out of a frame with a window: a lookup tests it with one class test, with no type argument and no interface call.</summary>
internal abstract record ObservedEntry : CacheEntryFactory.LocalEntry, ILocalEntry
{
    private protected ObservedEntry(ObservedBounds observed, IDictionary<string, string?>? metadata)
        : base(metadata)
    {
        Observed = observed;
    }

    /// <summary>The bounds the judgment handed on.</summary>
    public ObservedBounds Observed { get; }

    ObservedBounds ILocalEntry.Observed => Observed;
}
