namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What a side said when it was asked for the strong failover evidence. A side that did not answer says nothing, so it is asked again.</summary>
internal sealed record EvidenceAnswer(bool Answered, string? Lacks = null)
{
    public static readonly EvidenceAnswer None = new(false);

    public static readonly EvidenceAnswer Given = new(true);
}
