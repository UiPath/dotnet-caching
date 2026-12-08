namespace UiPath.Caching.KeyMove;

internal static class ApprovalKinds
{
    public const string ForceReverse = "force_reverse";
    public const string Abandon = "abandon";
    public const string ForceInit = "force_init";
    public const string DrainDiscard = "drain_discard";
    public const string ForceInitConfirmation = "start the group off and accept possible data loss";

    public static readonly IReadOnlyDictionary<string, string> ConfirmTexts = new Dictionary<string, string>(StringComparer.Ordinal)
    {
        [ForceReverse] = "reverse although a node does not meet the reverse gates",
        [Abandon] = "abandon the move and start every cache of the group cold",
        [DrainDiscard] = "delete the members left on the drained side of the group's set caches",
    };
}
