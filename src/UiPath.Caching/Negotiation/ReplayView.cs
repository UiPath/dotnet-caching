namespace UiPath.Caching.Negotiation;

/// <summary>The verdict of one view and the number of the view, which rises with each one read.</summary>
internal sealed record ReplayView(ReplayVerdict Verdict, long Generation)
{
    public static ReplayView None { get; } = new(ReplayVerdict.Hold, 0);
}
