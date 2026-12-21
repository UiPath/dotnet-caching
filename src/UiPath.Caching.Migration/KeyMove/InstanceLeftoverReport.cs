using System.Globalization;
using System.Text;
using System.Text.Json;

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

    /// <summary>The close found more leftover keys than a cap above zero allows. With no cap, or a percent cap whose data has drained, it raises none.</summary>
    public const string GrewAlert = "instance_leftovers_grew";

    /// <summary>The refusal of a start whose leftovers pass the cap.</summary>
    public const string OverCapReason = "in_place_over_cap";

    /// <summary>How many leftovers were counted but not listed, because the listing outgrew its budget; the digest then covers the listed keys only.</summary>
    public long Unlisted { get; init; }

    /// <summary>Whether a name was too long to be sampled, so the names the start alert carries may not be the smallest.</summary>
    public bool NamesSkipped { get; init; }

    /// <summary>How many leftovers have no expiry; a start that requires one refuses them.</summary>
    public long NoTtl { get; init; }

    /// <summary>The first tolerated keys by name, sorted, when the settings ask for the names; null otherwise. Only the start alert carries them.</summary>
    public IReadOnlyList<string>? Names { get; init; }

    /// <summary>The counts as the gate line prints them: the leftovers over the cap, those without an expiry and the base of the percent cap.</summary>
    public string Counts => string.Create(CultureInfo.InvariantCulture, $"in_place={InPlace}/{Cap},in_place_no_ttl={NoTtl},base={Movable}");

    /// <summary>The evidence of the over-cap refusal and the alerts: the counts, the keys of each cache and the digest.</summary>
    public string Detail
    {
        get
        {
            var caches = string.Join(';', PerCache.OrderBy(cache => cache.Key, StringComparer.Ordinal).Select(cache => string.Create(CultureInfo.InvariantCulture, $"{cache.Key}={cache.Value}")));
            var unlisted = Unlisted > 0 ? string.Create(CultureInfo.InvariantCulture, $",in_place_unlisted={Unlisted}") : string.Empty;
            return $"{Counts},caches={caches},in_place_listing={Digest}{unlisted}";
        }
    }

    public static InstanceLeftoverReport Of(InstanceInventory inventory, long cap, bool atClose, int namesToLog = 0)
    {
        var leftovers = inventory.InPlaceLeftovers;
        return new(leftovers.Count, cap, inventory.CapBase, leftovers.Digest, leftovers.PerCache, atClose)
        {
            NoTtl = leftovers.NoTtl,
            Unlisted = leftovers.Unlisted,
            NamesSkipped = leftovers.NamesSkipped,
            Names = namesToLog > 0 ? [.. (leftovers.Smallest ?? leftovers.Keys).Take(namesToLog).Select(key => Encoding.UTF8.GetString(Convert.FromHexString(key)))] : null,
        };
    }

    /// <summary>The alert this report raises, or null. A start within the cap reports what it leaves behind once its transition is bound; the close raises an alert when the count passes the cap, which never fails it.</summary>
    public StageAlert? AlertFor(bool gatePassed, bool bound)
    {
        if (AtClose)
        {
            return Cap > 0 && InPlace > Cap ? new StageAlert(GrewAlert, Detail) : null;
        }

        return InPlace is > 0 && InPlace <= Cap && gatePassed && bound ? new StageAlert(ToleratedAlert, WithNames(Detail)) : null;
    }

    // The names are the physical keys in the order of their bytes, as a JSON array, so a name with a separator or a line break cannot forge a field.
    private string WithNames(string detail)
    {
        var named = Names is { Count: > 0 } ? $"{detail},keys={JsonSerializer.Serialize(Names)}" : detail;
        return Names is not null && NamesSkipped ? $"{named},names_skipped=true" : named;
    }
}
