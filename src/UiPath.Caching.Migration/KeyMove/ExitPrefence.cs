namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What a scan of every witnessed key of a two-copy state found while both servers stayed of the generations <paramref name="Pair"/>. A scan that is not clean found a lost write, and so does the next one until the settle of an exit repairs it.</summary>
internal readonly record struct ExitPrefence(GenerationPair Pair, bool Clean)
{
    /// <summary>The generations under which no key needs to be read again; null after a lost write.</summary>
    public GenerationPair? CleanPair => Clean ? Pair : null;
}
