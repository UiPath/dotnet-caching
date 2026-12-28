namespace UiPath.Caching.Migration;

/// <summary>Whether a batch made the value of a fill, and where the read before its generator ran.</summary>
internal enum BatchFill
{
    None,
    OneCopy,
    TwoCopies,
}
