namespace UiPath.Caching;

/// <summary>The non-generic base of the library's entry for a value that came out of a frame with a window: a lookup tests it with one class test, with no type argument and no interface call.</summary>
internal abstract record ObservedEntry
{
    private protected ObservedEntry(ObservedBounds observed) => Observed = observed;

    /// <summary>The bounds the judgment handed on.</summary>
    public ObservedBounds Observed { get; }
}
