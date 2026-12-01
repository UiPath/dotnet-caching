namespace UiPath.Caching.KeyMove;

internal static class ApprovalKinds
{
    public const string ForceReverse = "force_reverse";
    public const string Abandon = "abandon";

    public static readonly IReadOnlyDictionary<string, string> ConfirmTexts = new Dictionary<string, string>(StringComparer.Ordinal)
    {
        [ForceReverse] = "reverse although a node does not meet the reverse gates",
        [Abandon] = "abandon the move and start every cache of the group cold",
    };
}
