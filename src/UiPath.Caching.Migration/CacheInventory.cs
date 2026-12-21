namespace UiPath.Caching.Migration;

/// <summary>The keys of one cache that a dry run met.</summary>
internal sealed class CacheInventory
{
    /// <summary>The upper bounds of the size buckets, in bytes; a value at or above the last falls in a fifth bucket.</summary>
    public static readonly IReadOnlyList<long> BucketLimits = [1024, 16 * 1024, 256 * 1024, 1024 * 1024];

    private readonly Dictionary<string, long> _counts = [with(StringComparer.Ordinal)];
    private readonly long[] _sizes = new long[BucketLimits.Count + 1];
    private long _movableSourceBytes;
    private long _duplicateBytes;
    private long _started;

    public IReadOnlyDictionary<string, long> Counts => _counts;

    /// <summary>Keys per size bucket of the value on the in-place side: under 1 KiB, 16 KiB, 256 KiB, 1 MiB, and the rest.</summary>
    public IReadOnlyList<long> Sizes => _sizes;

    public long SourceBytes { get; private set; }

    public long Probed { get; private set; }

    public long Decoded { get; private set; }

    public long EncodedBytes { get; private set; }

    /// <summary>The movable keys whose encoded length is in <see cref="EncodedBytes"/>; a duplicate is measured on its own, so neither field holds one.</summary>
    public long EncodedKeys { get; private set; }

    /// <summary>Some key was selected for classification without decoding.</summary>
    public bool Sampled { get; private set; }

    public long Movable => _counts.GetValueOrDefault(DryRunClasses.Movable);

    /// <summary>The keys the mover will copy once the standard key a start tolerated is purged: the movable ones, and the duplicates, whose standard key is replaced by the copy.</summary>
    public long Copied => Movable + _counts.GetValueOrDefault(DryRunClasses.Duplicate);

    /// <summary>What the mover copies: the mean encoded length of the movable sample times the movable keys (their source bytes when there is no sample), plus the bytes measured of every duplicate, which are all decoded and so are not part of that mean.</summary>
    public long EstimatedStandardBytes => (EncodedKeys == 0 ? _movableSourceBytes : (long)((double)EncodedBytes / EncodedKeys * Movable)) + _duplicateBytes;

    /// <summary>Whether the next probed key is decoded: every key up to the cap, then one in every <see cref="DryRunOptions.SampleEvery"/>; the probes started and not yet added count as probed.</summary>
    public bool ShouldDecode(DryRunOptions options)
    {
        var probed = Probed + _started;
        return probed < options.DecodeCap || (probed + 1 - options.DecodeCap) % options.SampleEvery == 0;
    }

    /// <summary>Decides whether a probe that is starting is decoded, and counts it as started until its result is added.</summary>
    public bool Begin(DryRunOptions options)
    {
        var decode = ShouldDecode(options);
        _started++;
        return decode;
    }

    public CacheInventory Clone()
    {
        var copy = new CacheInventory { SourceBytes = SourceBytes, Decoded = Decoded, EncodedBytes = EncodedBytes, EncodedKeys = EncodedKeys, Sampled = Sampled, Probed = Probed, _movableSourceBytes = _movableSourceBytes, _duplicateBytes = _duplicateBytes };
        foreach (var (name, count) in _counts)
        {
            copy._counts[name] = count;
        }

        _sizes.CopyTo(copy._sizes, 0);
        return copy;
    }

    /// <summary>Counts a key that was never probed.</summary>
    public void Count(string name) => _counts[name] = _counts.GetValueOrDefault(name) + 1;

    public void Add(DryRunProbe probe, bool decodeRequested)
    {
        Probed++;
        if (_started > 0)
        {
            _started--;
        }

        Count(probe.Class);
        if (probe.SourceBytes is { } bytes)
        {
            SourceBytes += bytes;
            _sizes[BucketOf(bytes)]++;
            if (probe.Class == DryRunClasses.Movable)
            {
                _movableSourceBytes += bytes;
            }
        }

        if (probe.Decoded)
        {
            Decoded++;
        }
        Sampled |= !decodeRequested;

        if (probe.Class == DryRunClasses.Duplicate)
        {
            // The copy that replaces the standard key: its encoded length, or the source bytes when it was not measured.
            _duplicateBytes += probe.EncodedBytes ?? probe.SourceBytes ?? 0;
        }
        else if (probe.EncodedBytes is { } encoded)
        {
            EncodedBytes += encoded;
            EncodedKeys++;
        }
    }

    private static int BucketOf(long bytes)
    {
        var bucket = 0;
        while (bucket < BucketLimits.Count && bytes >= BucketLimits[bucket])
        {
            bucket++;
        }

        return bucket;
    }
}
