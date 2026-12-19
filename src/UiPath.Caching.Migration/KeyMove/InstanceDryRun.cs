using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The dry run of an instance group before its start: a pass over the source with the mover's scans, which writes nothing and stores the stamp the start gate reads. A key the mover would fail on counts as unsettled, so the start waits for it; the pass counts only when no instance changed while it ran.</summary>
internal sealed class InstanceDryRun(
    InstanceMoverSides sides,
    Func<string, IReadOnlyList<MoveScan>> scans,
    Func<string, Func<string, InstanceKeyOwnership>> ownership,
    Func<string, bool> holdsLease,
    TimeProvider time,
    TimeSpan life,
    TimeSpan pace,
    int count = InstanceDryRun.DefaultScanCount,
    int maxHashFields = InstancePromotionOptions.DefaultMaxHashFields,
    Func<string, Func<string, string>>? cacheOf = null,
    Func<InstanceAllowedKeys?>? allowedKeys = null)
{
    /// <summary>COUNT of one dry-run SCAN call; the pace is charged once per page.</summary>
    internal const int DefaultScanCount = 2_000;

    internal const string MovableClass = "movable";
    internal const string AmbiguousClass = "ambiguous";
    internal const string RefusedHashClass = "hash";
    internal const string UnavailableClass = "unavailable";
    internal const string ScannedField = "scanned";
    internal const string BytesField = "estimated_standard_bytes";
    internal const string HashFieldsField = "hash_fields";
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
        var written = await store.StoreDryRunAsync(group, MoverPasses.Forward, id, stamp, tally.Fields(), life, fence).ConfigureAwait(false);
        if (written)
        {
            KeyMoveTelemetry.RecordKeysTotal(group, new Dictionary<string, long>(tally.MovableByCache, StringComparer.Ordinal));
        }

        return written;
    }

    internal async Task<Tally> ScanAsync(string group, CancellationToken cancellationToken)
    {
        var marks = new Marks(group, sides.Changes.SourceCurrent, sides.Changes.DestinationCurrent);
        if (await sides.Generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) is not { } before)
        {
            return Tally.Void();
        }

        var tally = new Tally { CacheOf = cacheOf?.Invoke(group), Allowed = allowedKeys?.Invoke() };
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

    // True for a key the mover may move. A key shared across groups fails the mover's pass.
    private static bool Classify(InstanceKeyOwnership owner, Tally tally)
    {
        switch (owner)
        {
            case InstanceKeyOwnership.Foreign:
                return false;
            case InstanceKeyOwnership.Shared:
                tally.Ambiguous++;
                return false;
            default:
                return true;
        }
    }

    // A scanned name is the raw bytes the server returned.
    private static int NameBytes(RedisKey physical)
    {
        byte[]? bytes = physical;
        return bytes?.Length ?? 0;
    }

    // One pipelined length read per page: the bytes of a string, the fields of a hash. A hash over the copy's field limit stays and fails the mover's pass.
    // A key gone since the scan counts its name only. Hash bytes are not measured.
    private async Task MeasureAsync(InstanceSide view, MoveScan scan, List<(string Logical, int NameBytes)> keys, Tally tally)
    {
        var hash = scan.Kind == KeyMoveKind.Hash;
        var lengths = await Task.WhenAll(keys.Select(key => hash ? view.Database.HashLengthAsync(key.Logical) : view.Database.StringLengthAsync(key.Logical))).ConfigureAwait(false);
        for (var i = 0; i < keys.Count; i++)
        {
            tally.Bytes += keys[i].NameBytes;
            if (!hash)
            {
                tally.CountMovable(keys[i].Logical);
                tally.Bytes += lengths[i];
            }
            else if (lengths[i] > maxHashFields)
            {
                tally.RefusedHashes++;
            }
            else
            {
                tally.CountMovable(keys[i].Logical);
                tally.HashFields += lengths[i];
            }
        }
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
                if (view.TryGetOwnedLogicalKey(key, out var logical) && tally.Allowed?.Covers(sides, RecordSide.Src, key, logical) != true && Classify(ownershipOf(logical), tally))
                {
                    movable.Add((logical, NameBytes(key)));
                }
            }

            await MeasureAsync(view, scan, movable, tally).ConfigureAwait(false);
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
        /// <summary>The allowed keys of the dry run; before the start no record holds them, so they are the settings of this node.</summary>
        public InstanceAllowedKeys? Allowed { get; init; }

        public long Movable { get; set; }

        public long Ambiguous { get; set; }

        public long RefusedHashes { get; set; }

        public long HashFields { get; set; }

        public long Scanned { get; set; }

        public long Bytes { get; set; }

        public bool Voided { get; private init; }

        public Func<string, string>? CacheOf { get; init; }

        public Dictionary<string, long> MovableByCache { get; } = [with(StringComparer.Ordinal)];

        public bool LeaseLost { get; set; }

        public static Tally Void() => new() { Voided = true };

        public void CountMovable(string logical)
        {
            this.Movable++;
            if (this.CacheOf?.Invoke(logical) is { Length: > 0 } cache)
            {
                this.MovableByCache[cache] = this.MovableByCache.GetValueOrDefault(cache) + 1;
            }
        }

        public string Summary() => Voided
            ? Count(UnavailableClass, 1)
            : string.Join(',', new[] { Count(MovableClass, this.Movable), Count(AmbiguousClass, this.Ambiguous), Count(RefusedHashClass, this.RefusedHashes) }.Where(part => part.Length > 0));

        public IReadOnlyList<KeyValuePair<string, string>> Fields() =>
        [
            Field(ScannedField, this.Scanned),
            Field(BytesField, this.Bytes),
            Field(MovableClass, this.Movable),
            Field(AmbiguousClass, this.Ambiguous),
            Field(RefusedHashClass, this.RefusedHashes),
            Field(HashFieldsField, this.HashFields),
            Field(UnavailableClass, this.Voided ? 1 : 0),
            .. this.MovableByCache.OrderBy(cache => cache.Key, StringComparer.Ordinal).Select(cache => Field($"{cache.Key}:{MovableClass}", cache.Value)),
        ];

        private static string Count(string name, long keys) => keys == 0 ? string.Empty : string.Create(CultureInfo.InvariantCulture, $"{name}={keys}");

        private static KeyValuePair<string, string> Field(string name, long value) => new(name, value.ToString(CultureInfo.InvariantCulture));
    }
}
