using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>What a path client read of one hash.</summary>
internal readonly record struct HashRead<T>(ReadOutcome Kind, IDictionary<string, T?>? Fields, DateTimeOffset? Expiration, IDictionary<string, string?>? Metadata = null, long Version = 0, bool Uncached = false)
    where T : class
{
    /// <summary>A miss that is the answer: the hash is cached empty, so a union read stops there and never falls back to an older hash.</summary>
    public bool Stops { get; init; }

    /// <summary>A miss that nobody read, as <see cref="HashSnap.NotAsked"/>: the hash may be there.</summary>
    public bool NotAsked { get; init; }

    /// <summary>What a miss of an instance move saw of the two copies; null for a hit and for a read of one copy.</summary>
    public FillEvidence? Evidence { get; init; }

    /// <summary>What does not decode is an in-place hash, and not the standard one that hides it or a value of another type.</summary>
    public bool InPlaceUnreadable { get; init; }

    /// <summary>A miss that a union read may still answer from the next side.</summary>
    public bool FallsThrough => Kind == ReadOutcome.Absent && !Stops;

    public static HashRead<T> Of(ReadOutcome kind) => new(kind, null, null);

    /// <summary>The same read, as one of the in-place hash in <paramref name="snap"/>.</summary>
    public HashRead<T> OfInPlace(HashSnap snap) => this with { InPlaceUnreadable = Kind == ReadOutcome.Unreadable && snap.Kind == ReadOutcome.Found };

    /// <summary>The fields asked for that the hash holds, with the rest of the read as it is; a read that found nothing stays as it was.</summary>
    public HashRead<T> Only(IReadOnlyCollection<string> fields)
    {
        if (Kind != ReadOutcome.Found || Fields is null)
        {
            return this;
        }

        var kept = new Dictionary<string, T?>(fields.Count, StringComparer.Ordinal);
        foreach (var field in fields)
        {
            if (Fields.TryGetValue(field, out var value))
            {
                kept[field] = value;
            }
        }

        return this with { Fields = kept };
    }
}
