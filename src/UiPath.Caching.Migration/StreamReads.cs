namespace UiPath.Caching.Migration;

/// <summary>The stream consumer groups of a listing, as the cutover gate judges them against a node list.</summary>
/// <param name="SinceRead">The live groups the check counts, each with how long before the listing a consumer of it last read, on any stream: a router entry of any application accounts for such a read.</param>
/// <param name="SinceOwnRead">The groups among them that read a stream that is the application's own by its namespace, each with its last read on such a stream. Only a router entry of the application accounts for such a read, since another application's node that shares the host identity does not read those streams.</param>
/// <param name="ListedBefore">How long before the node list the groups were read; negative when they were read after it.</param>
/// <param name="Slack">How much later than a departing router entry a group's last read may be and still be that node's.</param>
internal readonly record struct StreamReads(IReadOnlyDictionary<string, TimeSpan> SinceRead, IReadOnlyDictionary<string, TimeSpan> SinceOwnRead, TimeSpan ListedBefore, TimeSpan Slack);
