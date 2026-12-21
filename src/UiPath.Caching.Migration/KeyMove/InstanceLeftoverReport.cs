using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What a source inventory found of leftover in-place keys, against the cap that applies, for the operator's report. It holds counts and a digest, never a key name.</summary>
/// <param name="InPlace">The distinct leftover in-place keys.</param>
/// <param name="Cap">The effective cap: the larger of the count cap and the percent cap.</param>
/// <param name="Movable">The owned data keys of the same inventory, the base of the percent cap.</param>
/// <param name="Digest">The digest of the leftover listing.</param>
/// <param name="PerCache">The leftover keys of each cache.</param>
/// <param name="AtClose">Whether the close gate read the inventory.</param>
internal sealed record InstanceLeftoverReport(long InPlace, long Cap, long Movable, string Digest, IReadOnlyDictionary<string, long> PerCache, bool AtClose)
{
    /// <summary>The start left keys on the source, within the cap.</summary>
    public const string ToleratedAlert = "instance_leftovers_tolerated";

    /// <summary>The close found more leftover keys than the cap allows.</summary>
    public const string GrewAlert = "instance_leftovers_grew";

    /// <summary>The refusal of a start whose leftovers pass the cap.</summary>
    public const string OverCapReason = "in_place_over_cap";

    /// <summary>The count and cap as the gate line prints them.</summary>
    public string Pair => string.Create(CultureInfo.InvariantCulture, $"in_place={InPlace}/{Cap}");

    /// <summary>The evidence of the over-cap refusal and the alerts: the counts, the base of the percent cap, the keys of each cache and the digest.</summary>
    public string Detail
    {
        get
        {
            var caches = string.Join(';', PerCache.OrderBy(cache => cache.Key, StringComparer.Ordinal).Select(cache => string.Create(CultureInfo.InvariantCulture, $"{cache.Key}={cache.Value}")));
            return string.Create(CultureInfo.InvariantCulture, $"{Pair},base={Movable},caches={caches},in_place_listing={Digest}");
        }
    }

    public static InstanceLeftoverReport Of(InstanceInventory inventory, long cap, bool atClose) =>
        new(inventory.InPlaceLeftovers.Count, cap, inventory.Movable, inventory.InPlaceLeftovers.Digest, inventory.InPlaceLeftovers.PerCache, atClose);

    /// <summary>The alert this report raises, or null. A start within the cap reports what it leaves behind once its transition is bound; the close raises an alert when the count passes the cap, which never fails it.</summary>
    public StageAlert? AlertFor(bool gatePassed, bool bound)
    {
        if (AtClose)
        {
            return InPlace > Cap ? new StageAlert(GrewAlert, Detail) : null;
        }

        return InPlace is > 0 && InPlace <= Cap && gatePassed && bound ? new StageAlert(ToleratedAlert, Detail) : null;
    }
}
