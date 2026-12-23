using System.Globalization;
using System.Text;
using System.Text.Json;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What a source inventory found of leftover keys, in-place, unclaimed and foreign, against the caps that apply, for the operator's report. It holds counts and digests, never a key name.</summary>
/// <param name="InPlace">The distinct leftover in-place keys.</param>
/// <param name="Cap">The effective cap of the in-place keys: the larger of the count cap and the percent cap.</param>
/// <param name="Movable">The owned data keys of the same inventory, the base of the percent caps.</param>
/// <param name="Digest">The digest of the in-place leftover listing.</param>
/// <param name="PerCache">The leftover in-place keys of each cache.</param>
/// <param name="AtClose">Whether the close gate read the inventory.</param>
internal sealed record InstanceLeftoverReport(long InPlace, long Cap, long Movable, string Digest, IReadOnlyDictionary<string, long> PerCache, bool AtClose)
{
    /// <summary>The start left keys on the source, within the cap.</summary>
    public const string ToleratedAlert = "instance_leftovers_tolerated";

    /// <summary>The close found more leftover keys than a cap above zero allows. With no cap, or a percent cap whose data has drained, it raises none.</summary>
    public const string GrewAlert = "instance_leftovers_grew";

    /// <summary>The refusal of a start whose in-place leftovers pass the cap.</summary>
    public const string OverCapReason = "in_place_over_cap";

    /// <summary>The refusal of a start whose unclaimed leftovers pass the cap.</summary>
    public const string UnclaimedOverCapReason = "unclaimed_over_cap";

    /// <summary>The refusal of a start whose accepted foreign keys pass the limit.</summary>
    public const string ForeignOverCapReason = "foreign_over_cap";

    /// <summary>How many in-place leftovers were counted but not listed, because the listing outgrew its budget; the digest then covers the listed keys only.</summary>
    public long Unlisted { get; init; }

    /// <summary>Whether a name was too long to be sampled, so the names the start alert carries may not be the smallest.</summary>
    public bool NamesSkipped { get; init; }

    /// <summary>How many in-place leftovers have no expiry; a start that requires one refuses them.</summary>
    public long NoTtl { get; init; }

    /// <summary>The first tolerated in-place keys by name, sorted, when the settings ask for the names; null otherwise. Only the start alert carries them.</summary>
    public IReadOnlyList<string>? Names { get; init; }

    /// <summary>The distinct unclaimed leftover keys.</summary>
    public long Unclaimed { get; init; }

    /// <summary>The effective cap of the unclaimed keys, by the same rule as <see cref="Cap"/>.</summary>
    public long UnclaimedCap { get; init; }

    /// <summary>How many unclaimed leftovers have no expiry; a start that requires one refuses them.</summary>
    public long UnclaimedNoTtl { get; init; }

    /// <summary>The digest of the unclaimed leftover listing.</summary>
    public string UnclaimedDigest { get; init; } = InstanceLeftovers.None.Digest;

    /// <summary>How many unclaimed leftovers were counted but not listed.</summary>
    public long UnclaimedUnlisted { get; init; }

    /// <summary>The first tolerated unclaimed keys by name, sorted, when the settings ask for the names; null otherwise.</summary>
    public IReadOnlyList<string>? UnclaimedNames { get; init; }

    /// <summary>Whether a name of an unclaimed key was too long to be sampled.</summary>
    public bool UnclaimedNamesSkipped { get; init; }

    /// <summary>Whether the settings accept foreign keys; the report tells of them only then.</summary>
    public bool ForeignAccepted { get; init; }

    /// <summary>The distinct accepted foreign keys.</summary>
    public long Foreign { get; init; }

    /// <summary>The limit of the accepted foreign keys; null when there is none.</summary>
    public long? ForeignCap { get; init; }

    /// <summary>How many accepted foreign keys have no expiry; a start that requires one refuses them.</summary>
    public long ForeignNoTtl { get; init; }

    /// <summary>The first accepted foreign keys by name, sorted, when the settings ask for the names; null otherwise.</summary>
    public IReadOnlyList<string>? ForeignNames { get; init; }

    /// <summary>The digest of the accepted foreign key listing.</summary>
    public string ForeignDigest { get; init; } = InstanceLeftovers.None.Digest;

    /// <summary>How many accepted foreign keys were counted but not listed.</summary>
    public long ForeignUnlisted { get; init; }

    /// <summary>Whether a name of an accepted foreign key was too long to be sampled.</summary>
    public bool ForeignNamesSkipped { get; init; }

    /// <summary>The counts as the gate line prints them: the leftovers over the cap of each kind, those without an expiry and the base of the percent caps.</summary>
    public string Counts => string.Create(CultureInfo.InvariantCulture, $"in_place={InPlace}/{Cap},in_place_no_ttl={NoTtl},unclaimed={Unclaimed}/{UnclaimedCap},unclaimed_no_ttl={UnclaimedNoTtl}{ForeignCounts},base={Movable}");

    /// <summary>The evidence of the over-cap refusals and the alerts: the counts, the in-place keys of each cache and the digests.</summary>
    public string Detail
    {
        get
        {
            var caches = string.Join(';', PerCache.OrderBy(cache => cache.Key, StringComparer.Ordinal).Select(cache => string.Create(CultureInfo.InvariantCulture, $"{cache.Key}={cache.Value}")));
            var unlisted = Unlisted > 0 ? string.Create(CultureInfo.InvariantCulture, $",in_place_unlisted={Unlisted}") : string.Empty;
            return $"{Counts},caches={caches},in_place_listing={Digest}{unlisted}{UnclaimedDetail}{ForeignDetail}";
        }
    }

    private string ForeignCounts => ForeignAccepted
        ? string.Create(CultureInfo.InvariantCulture, $",foreign={Foreign}/{ForeignCap?.ToString(CultureInfo.InvariantCulture) ?? "*"},foreign_no_ttl={ForeignNoTtl}")
        : string.Empty;

    private string ForeignDetail
    {
        get
        {
            if (Foreign == 0)
            {
                return string.Empty;
            }

            var listing = string.Create(CultureInfo.InvariantCulture, $",foreign_listing={ForeignDigest}");
            return ForeignUnlisted > 0 ? listing + string.Create(CultureInfo.InvariantCulture, $",foreign_unlisted={ForeignUnlisted}") : listing;
        }
    }

    // The unclaimed listing is told only when there is one, so a report of in-place leftovers alone reads as it did.
    private string UnclaimedDetail
    {
        get
        {
            if (Unclaimed == 0)
            {
                return string.Empty;
            }

            var listing = string.Create(CultureInfo.InvariantCulture, $",unclaimed_listing={UnclaimedDigest}");
            return UnclaimedUnlisted > 0 ? listing + string.Create(CultureInfo.InvariantCulture, $",unclaimed_unlisted={UnclaimedUnlisted}") : listing;
        }
    }

    public static InstanceLeftoverReport Of(InstanceInventory inventory, long cap, bool atClose, int namesToLog = 0, long unclaimedCap = 0, bool foreignAccepted = false, long? foreignCap = null)
    {
        var leftovers = inventory.InPlaceLeftovers;
        var unclaimed = inventory.UnclaimedLeftovers;
        var foreign = foreignAccepted ? inventory.ForeignLeftovers : InstanceLeftovers.None;
        return new(leftovers.Count, cap, inventory.CapBase, leftovers.Digest, leftovers.PerCache, atClose)
        {
            NoTtl = leftovers.NoTtl,
            Unlisted = leftovers.Unlisted,
            NamesSkipped = leftovers.NamesSkipped,
            Names = NamesOf(leftovers, namesToLog),
            Unclaimed = unclaimed.Count,
            UnclaimedCap = unclaimedCap,
            UnclaimedNoTtl = unclaimed.NoTtl,
            UnclaimedDigest = unclaimed.Digest,
            UnclaimedUnlisted = unclaimed.Unlisted,
            UnclaimedNames = NamesOf(unclaimed, namesToLog),
            UnclaimedNamesSkipped = unclaimed.NamesSkipped,
            ForeignAccepted = foreignAccepted,
            Foreign = foreign.Count,
            ForeignCap = foreignCap,
            ForeignNoTtl = foreign.NoTtl,
            ForeignDigest = foreign.Digest,
            ForeignUnlisted = foreign.Unlisted,
            ForeignNames = foreignAccepted ? NamesOf(foreign, namesToLog) : null,
            ForeignNamesSkipped = foreign.NamesSkipped,
        };
    }

    /// <summary>The alert this report raises, or null. A start within the caps reports what it leaves behind once its transition is bound; the close raises an alert when the count of a kind passes its cap, which never fails it.</summary>
    public StageAlert? AlertFor(bool gatePassed, bool bound)
    {
        if (AtClose)
        {
            return (Cap > 0 && InPlace > Cap) || (UnclaimedCap > 0 && Unclaimed > UnclaimedCap) || Foreign > ForeignCap ? new StageAlert(GrewAlert, Detail) : null;
        }

        var tolerated = (InPlace is > 0 && InPlace <= Cap) || (Unclaimed is > 0 && Unclaimed <= UnclaimedCap) || (Foreign > 0 && !(Foreign > ForeignCap));
        return tolerated && gatePassed && bound ? new StageAlert(ToleratedAlert, WithNames(Detail)) : null;
    }

    private static string[]? NamesOf(InstanceLeftovers leftovers, int namesToLog) =>
        namesToLog > 0 ? [.. (leftovers.Smallest ?? leftovers.Keys).Take(namesToLog).Select(key => Encoding.UTF8.GetString(Convert.FromHexString(key)))] : null;

    // The names are the physical keys in the order of their bytes, as a JSON array, so a name with a separator or a line break cannot forge a field.
    private string WithNames(string detail)
    {
        var named = Names is { Count: > 0 } ? $"{detail},keys={JsonSerializer.Serialize(Names)}" : detail;
        named = UnclaimedNames is { Count: > 0 } ? $"{named},unclaimed_keys={JsonSerializer.Serialize(UnclaimedNames)}" : named;
        named = ForeignNames is { Count: > 0 } ? $"{named},foreign_keys={JsonSerializer.Serialize(ForeignNames)}" : named;
        return (Names is not null && NamesSkipped) || (UnclaimedNames is not null && UnclaimedNamesSkipped) || (ForeignNames is not null && ForeignNamesSkipped) ? $"{named},names_skipped=true" : named;
    }
}
