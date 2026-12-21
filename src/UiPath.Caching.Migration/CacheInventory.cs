namespace UiPath.Caching.Migration;

/// <summary>The keys of one cache that a dry run met.</summary>
internal sealed class CacheInventory
{
    /// <summary>The upper bounds of the size buckets, in bytes; a value at or above the last falls in a fifth bucket.</summary>
    public static readonly IReadOnlyList<long> BucketLimits = [1024, 16 * 1024, 256 * 1024, 1024 * 1024];

    private readonly Dictionary<string, long> _counts = [with(StringComparer.Ordinal)];
    private readonly long[] _sizes = new long[BucketLimits.Count + 1];
    private long _copiedSourceBytes;
    private long _started;

    public IReadOnlyDictionary<string, long> Counts => _counts;

    /// <summary>Keys per size bucket of the value on the in-place side: under 1 KiB, 16 KiB, 256 KiB, 1 MiB, and the rest.</summary>
    public IReadOnlyList<long> Sizes => _sizes;

    public long SourceBytes { get; private set; }

    public long Probed { get; private set; }

    public long Decoded { get; private set; }

    public long EncodedBytes { get; private set; }

    /// <summary>The movable keys whose encoded length is in <see cref="EncodedBytes"/>.</summary>
    public long EncodedKeys { get; private set; }

    /// <summary>Some key was selected for classification without decoding.</summary>
    public bool Sampled { get; private set; }

    public long Movable => _counts.GetValueOrDefault(DryRunClasses.Movable);

    /// <summary>The keys the mover will copy once the standard key a start tolerated is purged: the movable ones, and the duplicates, whose standard key is replaced by the copy.</summary>
    public long Copied => Movable + _counts.GetValueOrDefault(DryRunClasses.Duplicate);

    /// <summary>The mean encoded length of the sample times the keys the mover copies; their source bytes when there is no encoded sample.</summary>
    public long EstimatedStandardBytes => EncodedKeys == 0 ? _copiedSourceBytes : (long)((double)EncodedBytes / EncodedKeys * Copied);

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
        var copy = new CacheInventory { SourceBytes = SourceBytes, Decoded = Decoded, EncodedBytes = EncodedBytes, EncodedKeys = EncodedKeys, Sampled = Sampled, Probed = Probed, _copiedSourceBytes = _copiedSourceBytes };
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
            if (probe.Class is DryRunClasses.Movable or DryRunClasses.Duplicate)
            {
                _copiedSourceBytes += bytes;
            }
        }

        if (probe.Decoded)
        {
            Decoded++;
        }
        Sampled |= !decodeRequested;

        if (probe.EncodedBytes is { } encoded)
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
