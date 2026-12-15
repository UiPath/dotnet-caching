using System.Globalization;
using System.Text;
using UiPath.Caching.Migration.KeyMove;
using GenerationPair = UiPath.Caching.Migration.KeyMove.GenerationPair;
using IGroupKeySpace = UiPath.Caching.Migration.KeyMove.IGroupKeySpace;
using InstanceMoverSides = UiPath.Caching.Migration.KeyMove.InstanceMoverSides;
using RecordSide = UiPath.Caching.Migration.KeyMove.RecordSide;

namespace UiPath.Caching.Migration;

/// <summary>Scans the two instances of a move for one cache's string keys, through each side's view, and keeps a key only when the group's key space names that cache as its one owner.</summary>
internal sealed class InstanceKeyScan(InstanceMoverSides sides, IGroupKeySpace space, int count = 512) : IInstanceKeyScan
{
    private const string EndCursor = "0";
    private static readonly CompositeFormat NoPattern = CompositeFormat.Parse("The cache '{0}' has no standard key pattern in the group '{1}', so its keys cannot be cleared.");
    private static readonly CompositeFormat Changed = CompositeFormat.Parse("The key scan of cache '{0}' in the group '{1}' is void: an instance failed over, restarted or reconnected during it, or its generation is unreadable.");

    public async IAsyncEnumerable<string> KeysAsync(string group, string cacheId, RecordSide side, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var patterns = space.PatternsOf(group, cacheId, MoveSide.Standard);
        if (patterns.Count == 0)
        {
            throw new InvalidOperationException(string.Format(CultureInfo.InvariantCulture, NoPattern, cacheId, group));
        }

        var before = await MarksAsync(cancellationToken).ConfigureAwait(false);
        if (before.Generations is null)
        {
            throw Void(cacheId, group);
        }

        var view = sides.View(side);
        foreach (var primary in await sides.Primaries(side, cancellationToken).ConfigureAwait(false))
        {
            foreach (var pattern in patterns)
            {
                await foreach (var logical in PatternKeysAsync(group, cacheId, view, primary, pattern, cancellationToken).ConfigureAwait(false))
                {
                    yield return logical;
                }
            }
        }

        if (await MarksAsync(cancellationToken).ConfigureAwait(false) != before)
        {
            throw Void(cacheId, group);
        }
    }

    private static CacheUnavailableException Void(string cacheId, string group) => new(string.Format(CultureInfo.InvariantCulture, Changed, cacheId, group));

    // The connection counts come first, as the mover takes them, so a change during the generation read counts.
    private async Task<(long Src, long Dst, GenerationPair? Generations)> MarksAsync(CancellationToken cancellationToken)
    {
        var src = sides.Changes.SourceCurrent;
        var dst = sides.Changes.DestinationCurrent;
        return (src, dst, await sides.Generations.ReadPairAsync(cancellationToken).ConfigureAwait(false));
    }

    private async IAsyncEnumerable<string> PatternKeysAsync(string group, string cacheId, InstanceSide view, StackExchange.Redis.IServer primary, string pattern, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var scan = new MoveScan(pattern, KeyMoveKind.String);
        var cursor = EndCursor;
        do
        {
            var page = await view.ScanPageAsync(primary, scan, cursor, count, cancellationToken).ConfigureAwait(false);
            foreach (var key in page.Keys)
            {
                if (view.TryGetOwnedLogicalKey(key, out var logical) && space.OwnersOf(group, MoveSide.Standard, logical) is [var only] && only == cacheId)
                {
                    yield return logical;
                }
            }

            cursor = page.Cursor;
        }
        while (cursor != EndCursor);
    }
}
