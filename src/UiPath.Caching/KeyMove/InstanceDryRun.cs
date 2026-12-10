using System.Globalization;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>
/// The dry run of an instance group before its start: a pass over the source with the mover's scans, which writes nothing and stores the stamp the start gate reads.
/// A key of the group that the mover would fail on counts as unsettled, so the start waits for it; the pass counts only when no instance changed while it ran.
/// </summary>
/// <param name="holdsLease">Whether this node still leads the group; read after each page, so a pass that lost the lease stops and stores nothing.</param>
/// <param name="life">How long the stored report lives, the start gate's dry run age.</param>
/// <param name="pace">The wait between two pages of one scan, as the in-place dry run waits.</param>
internal sealed class InstanceDryRun(
    InstanceMoverSides sides,
    Func<string, IReadOnlyList<MoveScan>> scans,
    Func<string, Func<string, InstanceKeyOwnership>> ownership,
    Func<string, bool> holdsLease,
    TimeProvider time,
    TimeSpan life,
    TimeSpan pace,
    int count = 500)
{
    internal const string MovableClass = "movable";
    internal const string AmbiguousClass = "ambiguous";
    internal const string NotStringClass = "hash";
    internal const string UnavailableClass = "unavailable";
    internal const string ScannedField = "scanned";
    internal const string BytesField = "estimated_standard_bytes";
    private const string EndCursor = "0";

    /// <summary>Scans the source of the group and stores its stamp for the leader's state <paramref name="id"/>; false when the state or the lease moved on.</summary>
    public async Task<bool> RunBeforeStartAsync(StateStore store, string group, string id, LeaseFence fence, CancellationToken cancellationToken)
    {
        var tally = await ScanAsync(group, cancellationToken).ConfigureAwait(false);
        if (tally.LeaseLost)
        {
            return false;
        }

        var stamp = new DryRunStamp(time.GetUtcNow(), tally.Bytes, tally.Summary(), id);
        return await store.StoreDryRunAsync(group, MoverPasses.Forward, id, stamp, tally.Fields(), life, fence).ConfigureAwait(false);
    }

    internal async Task<Tally> ScanAsync(string group, CancellationToken cancellationToken)
    {
        var marks = new Marks(group, sides.Changes.SourceCurrent, sides.Changes.DestinationCurrent);
        if (await sides.Generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) is not { } before)
        {
            return Tally.Void();
        }

        var tally = new Tally();
        var ownershipOf = ownership(group);
        foreach (var primary in await sides.Primaries(RecordSide.Src, cancellationToken).ConfigureAwait(false))
        {
            foreach (var scan in scans(group))
            {
                if (!await ScanPatternAsync(primary, scan, ownershipOf, marks, tally, cancellationToken).ConfigureAwait(false))
                {
                    return tally.LeaseLost ? tally : Tally.Void();
                }
            }
        }

        return await sides.Generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) != before ? Tally.Void() : tally;
    }

    // True for a key the mover moves. A key shared across groups and a key of another kind than string fail the mover's pass.
    private static bool Classify(InstanceKeyOwnership owner, MoveScan scan, Tally tally)
    {
        switch (owner)
        {
            case InstanceKeyOwnership.Foreign:
                return false;
            case InstanceKeyOwnership.Shared:
                tally.Ambiguous++;
                return false;
            default:
                if (scan.Kind != KeyMoveKind.String)
                {
                    tally.NotString++;
                    return false;
                }

                tally.Movable++;
                return true;
        }
    }

    // One pipelined length read per page; a key gone since the scan counts its name only.
    private static async Task MeasureAsync(InstanceSide view, List<(string Logical, int NameBytes)> keys, Tally tally)
    {
        var lengths = await Task.WhenAll(keys.Select(key => view.Database.StringLengthAsync(key.Logical))).ConfigureAwait(false);
        for (var i = 0; i < keys.Count; i++)
        {
            tally.Bytes += lengths[i] + keys[i].NameBytes;
        }
    }

    // A scanned name is the raw bytes the server returned.
    private static int NameBytes(RedisKey physical)
    {
        byte[]? bytes = physical;
        return bytes?.Length ?? 0;
    }

    // False once the pass must stop: this node lost the lease, or an instance changed connection, which voids the pass.
    private async Task<bool> ScanPatternAsync(IServer primary, MoveScan scan, Func<string, InstanceKeyOwnership> ownershipOf, Marks marks, Tally tally, CancellationToken cancellationToken)
    {
        var view = sides.View(RecordSide.Src);
        var cursor = EndCursor;
        do
        {
            if (cursor != EndCursor && pace > TimeSpan.Zero)
            {
                await Task.Delay(pace, time, cancellationToken).ConfigureAwait(false);
            }

            var page = await view.ScanPageAsync(primary, scan, cursor, count, cancellationToken).ConfigureAwait(false);
            tally.Scanned += page.Keys.Length;
            var movable = new List<(string Logical, int NameBytes)>();
            foreach (var key in page.Keys)
            {
                if (view.TryGetOwnedLogicalKey(key, out var logical) && Classify(ownershipOf(logical), scan, tally))
                {
                    movable.Add((logical, NameBytes(key)));
                }
            }

            await MeasureAsync(view, movable, tally).ConfigureAwait(false);
            tally.LeaseLost = !holdsLease(marks.Group);
            if (tally.LeaseLost || marks.Src != sides.Changes.SourceCurrent || marks.Dst != sides.Changes.DestinationCurrent)
            {
                return false;
            }

            cursor = page.Cursor;
        }
        while (cursor != EndCursor);
        return true;
    }

    private readonly record struct Marks(string Group, long Src, long Dst);

    /// <summary>The counts of one pass.</summary>
    internal sealed class Tally
    {
        public long Movable { get; set; }

        public long Ambiguous { get; set; }

        public long NotString { get; set; }

        public long Scanned { get; set; }

        public long Bytes { get; set; }

        public bool Voided { get; private init; }

        public bool LeaseLost { get; set; }

        public static Tally Void() => new() { Voided = true };

        public string Summary() => Voided
            ? Count(UnavailableClass, 1)
            : string.Join(',', new[] { Count(MovableClass, this.Movable), Count(AmbiguousClass, this.Ambiguous), Count(NotStringClass, this.NotString) }.Where(part => part.Length > 0));

        public IReadOnlyList<KeyValuePair<string, string>> Fields() =>
        [
            Field(ScannedField, this.Scanned),
            Field(BytesField, this.Bytes),
            Field(MovableClass, this.Movable),
            Field(AmbiguousClass, this.Ambiguous),
            Field(NotStringClass, this.NotString),
            Field(UnavailableClass, this.Voided ? 1 : 0),
        ];

        private static string Count(string name, long keys) => keys == 0 ? string.Empty : string.Create(CultureInfo.InvariantCulture, $"{name}={keys}");

        private static KeyValuePair<string, string> Field(string name, long value) => new(name, value.ToString(CultureInfo.InvariantCulture));
    }
}
