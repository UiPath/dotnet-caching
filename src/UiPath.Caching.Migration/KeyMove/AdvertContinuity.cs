namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Whether a node's advert stayed alive between two samples of the same node: one that expired and renewed in between looks fresh in both samples.</summary>
internal static class AdvertContinuity
{
    /// <summary>True when the advert cannot have been fresh the whole time between the samples: they are further apart than its lifetime, its renewal came after the first sample's advert had expired, or the publication stamps ran back or apart by more than its lifetime.</summary>
    public static bool Lapsed(TimeSpan elapsed, TimeSpan previousAge, long? previousPublishedAt, TimeSpan age, long? publishedAt, TimeSpan fresh)
    {
        if (elapsed > fresh || elapsed - age > fresh - previousAge)
        {
            return true;
        }

        if (previousPublishedAt is { } before && publishedAt is { } published)
        {
            return published < before || published - (double)before > fresh.TotalMilliseconds;
        }

        return false;
    }
}
