using System.Globalization;
using System.Security.Cryptography;
using System.Text;

namespace UiPath.Caching.Migration.KeyMove;

internal sealed record NodeAdvert(string Node, TimeSpan Age, IReadOnlyList<string> Tokens, long? PublishedAt = null)
{
    public const string Km = "km";
    public const string ReleaseFloor = "km_floor";
    public const string Binding = "kmb";
    public const string Bypass = "byp";
    public const string CtlQuestion = "ctlq";

    /// <summary>The node's claim scripts accept the fields of an instance move claim.</summary>
    public const string InstanceClaim = "im_claim";

    /// <summary>The node takes the invalidations of both instances in forward copying and copied, so it hears a way back that publishes on the source alone.</summary>
    public const string InstanceListensBoth = "im_lsb";

    /// <summary>The node sends, while an instance move runs, the writes of a no-origin cache that accepts a refill and of a hash that must keep its data.</summary>
    public const string SendsRefillAndKeptHashWrites = "im_rfl";

    /// <summary>The node takes the failover evidence of a move from its state, the simple one included.</summary>
    public const string SimpleEvidence = "fe_s";

    /// <summary>The prefix of the token that carries the node's leftover caps, written as <see cref="InstanceMoveGateSettings.AdvertisedLeftoverCaps"/>; a node whose caps tolerate nothing advertises none.</summary>
    public const string LeftoverCapsPrefix = "lc=";
    /// <summary>How a report writes the leftover caps of a node that advertises none.</summary>
    public const string NoLeftoverCaps = "none";

    public const int SnapshotBucket = 5;

    private const string ReadersPrefix = "km_readers=";
    private const string CachesPrefix = "ca=";
    private const string SourcelessPrefix = "ns=";
    private const string NewSideSetsPrefix = "sn=";
    private const string LastDurablePrefix = "ld=";
    private const string AwaitsCommitPrefix = "aw=";

    // An entry of the cache list that names the node's factory cache prefixes. '@' and '=' are refused in a cache name, so an older build counts it as a cache
    // no state holds, which fails its own cache set check, and never adopts it into a state.
    private const string FactoryCachePrefixMarker = "@prefixes=";

    public bool HasKm => Has(Km);

    public bool MeetsReleaseFloor => Has(ReleaseFloor);

    public bool HasInstanceClaim => Has(InstanceClaim);

    public bool KnowsSimpleEvidence => Has(SimpleEvidence);

    public bool ListensOnBoth => Has(InstanceListensBoth);

    /// <summary>The node runs a build that keeps the marker binding: the forward generation.</summary>
    public bool HasBinding => Has(Binding);

    /// <summary>The leftover caps the node advertised; null when it advertised none, as a node that tolerates nothing and a build that knows no caps both do.</summary>
    public string? LeftoverCaps => Tokens.FirstOrDefault(t => t.StartsWith(LeftoverCapsPrefix, StringComparison.Ordinal))?[LeftoverCapsPrefix.Length..];

    public bool Bypasses => Has(Bypass);

    public bool Suspects => Has(CtlQuestion);

    /// <summary>The bucketed age in seconds of the node's snapshot, or null when it advertised none.</summary>
    public int? SnapshotSeconds => Tokens.FirstOrDefault(t => t.StartsWith("snap=", StringComparison.Ordinal)) is { } t && int.TryParse(t[5..], NumberStyles.None, CultureInfo.InvariantCulture, out var s) ? s : null;

    public string? Scope => Tokens.FirstOrDefault(t => t.StartsWith("ap=", StringComparison.Ordinal) || t.StartsWith("sc=", StringComparison.Ordinal))?[3..];

    /// <summary>The age rounded up to the next 5 seconds, so the token changes at most every 5 seconds and never understates the age.</summary>
    public static string Snapshot(TimeSpan age) => string.Create(CultureInfo.InvariantCulture, $"snap={(int)(Math.Ceiling(Math.Max(age.TotalSeconds, 0) / SnapshotBucket) * SnapshotBucket)}");

    /// <summary>The token of the version this node writes for a versioned cache.</summary>
    public static string VersionToken(string cacheId, string version) => $"v:{cacheId}={version}";

    public static string Flag(string group, int stage) => string.Create(CultureInfo.InvariantCulture, $"fl={group}:{stage}");

    public static string Identity(string group, AckedIdentity? acked)
    {
        if (acked is null)
        {
            return $"{group}@0";
        }

        var direction = acked.Direction == "rev" ? 'r' : 'f';
        return string.Create(CultureInfo.InvariantCulture, $"{group}@{acked.Ep}:{acked.Id}:{acked.State}{direction}");
    }

    public static string LastDurable(string group, long ep) => string.Create(CultureInfo.InvariantCulture, $"{LastDurablePrefix}{group}:{ep}");

    /// <summary>The token of a node that has never read a durable state of the group; it reads as no identity, as <c>&lt;g&gt;@0</c> does.</summary>
    public static string NoState(string group) => $"{group}@-";

    /// <summary>The token of a node that has never read a durable state of the group and refuses its writes until <paramref name="pending"/> is one; no acknowledgement.</summary>
    public static string AwaitsCommit(string group, StateRecord pending) => $"{AwaitsCommitPrefix}{group}:{pending.Identity}";

    /// <summary>The token of a node that stopped every use of the source of the group's instance move.</summary>
    public static string SourceRetired(string group) => $"sx={group}:0";

    public static string InPlaceReaders(string group) => ReadersPrefix + group;

    /// <summary>The token of the caches of the group this node registers with no source.</summary>
    public static string Sourceless(string group, IEnumerable<string> cacheIds) => Ids(SourcelessPrefix, group, cacheIds);

    /// <summary>The token of the set caches of the group this node keys on the new side.</summary>
    public static string NewSideSets(string group, IEnumerable<string> cacheIds) => Ids(NewSideSetsPrefix, group, cacheIds);

    public static string FormatSettled(string group) => $"km_format_settled={group}";

    /// <summary>The cache list entry of a set of key prefixes, which names the set by a hash of its compiled prefixes; null for none.</summary>
    public static string? FactoryCachePrefixId(IReadOnlyList<string>? prefixes)
    {
        var compiled = InstanceAllowedKeys.PrefixesOf(prefixes);
        if (compiled.Count == 0)
        {
            return null;
        }

        var text = string.Join(',', compiled.Prefixes.Select(Convert.ToHexString));
        return FactoryCachePrefixMarker + Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(text)))[..16];
    }

    public bool HasInPlaceReaders(string group) => Has(InPlaceReaders(group));

    public bool KnowsNoState(string group) => Has(NoState(group));

    public bool HasSettledFormat(string group) => Has(FormatSettled(group));

    public bool RetiredFromSource(string group) => Has(SourceRetired(group));

    public bool Has(string token) => Tokens.Contains(token, StringComparer.Ordinal);

    public bool CutOver(string group) => Has($"cut={group}");

    public bool Lists(string group) => Has($"kmg={group}");

    /// <summary>Returns null until the node advertises a flag reading.</summary>
    public int? FlagOf(string group) => Int(Value("fl=", group)) is { } view ? Math.Min(view, 5) : null;

    public int? PromotionUnits(string group) => Int(Value("pi=", group));

    public long? Recycled(string group) => long.TryParse(Value("rc=", group), NumberStyles.None, CultureInfo.InvariantCulture, out var ep) ? ep : null;

    /// <summary>The epoch of the last durable state the node acted on, which it advertises apart when its acknowledgement does not tell it; null for none or an older build.</summary>
    public long? LastDurableOf(string group) => long.TryParse(Value(LastDurablePrefix, group), NumberStyles.None, CultureInfo.InvariantCulture, out var ep) ? ep : null;

    /// <summary>The registered cache ids the node advertised for the group, sorted; null when it advertised none.</summary>
    public IReadOnlyList<string>? CachesOf(string group) => IdsOf(CachesPrefix, group) is { } ids ? [.. ids.Where(id => !id.StartsWith(FactoryCachePrefixMarker, StringComparison.Ordinal))] : null;

    /// <summary>The entry the node put in the group's cache list for its factory cache prefixes; null when it put none, as an older build or a node with no factory cache.</summary>
    public string? FactoryCachePrefixIdOf(string group) => IdsOf(CachesPrefix, group)?.FirstOrDefault(id => id.StartsWith(FactoryCachePrefixMarker, StringComparison.Ordinal));

    /// <summary>The caches of the group the node registers with no source; empty for none or an older build.</summary>
    public IReadOnlyList<string> SourcelessOf(string group) => IdsOf(SourcelessPrefix, group) ?? [];

    /// <summary>The set caches of the group the node keys on the new side; empty for none or an older build, which keys the old side.</summary>
    public IReadOnlyList<string> NewSideSetsOf(string group) => IdsOf(NewSideSetsPrefix, group) ?? [];

    /// <summary>The version the node advertised for <paramref name="cacheId"/>; null when it advertised none.</summary>
    public string? VersionOf(string cacheId)
    {
        // v:<cache>=<version>, matched without building the prefix.
        foreach (var token in Tokens)
        {
            var end = 2 + cacheId.Length;
            if (token.Length > end + 1 && token.StartsWith("v:", StringComparison.Ordinal) && token[end] == '=' && token.AsSpan(2, cacheId.Length).SequenceEqual(cacheId))
            {
                return token[(end + 1)..];
            }
        }

        return null;
    }

    /// <summary>The identity the node runs; null for none (<c>&lt;g&gt;@0</c>, <c>&lt;g&gt;@-</c>, or no token).</summary>
    public AdvertIdentity? IdentityOf(string group)
    {
        var prefix = group + "@";
        var token = Tokens.FirstOrDefault(t => t.StartsWith(prefix, StringComparison.Ordinal));
        if (token is null || token.Length == prefix.Length + 1)
        {
            return null;
        }

        var parts = token[prefix.Length..].Split(':');
        if (parts.Length != 3 || !long.TryParse(parts[0], NumberStyles.None, CultureInfo.InvariantCulture, out var ep) || parts[2].Length < 3)
        {
            return null;
        }

        var direction = parts[2][^1] == 'r' ? "rev" : "fwd";
        return new AdvertIdentity(ep, parts[1], parts[2][..^1], direction);
    }

    public bool Acknowledges(string group, StateRecord state) => IdentityOf(group) is { } identity && identity.Matches(state);

    /// <summary>Whether a gate can count the node for the pending state: it acknowledges that state, or awaits it once nothing can abandon it, which the marker of the record tells.</summary>
    public bool Follows(string group, StateRecord? pending) =>
        pending is not null && (Acknowledges(group, pending) || (pending is { Durable: false, HasBegunCommit: true } && Has(AwaitsCommit(group, pending))));

    private static string Ids(string prefix, string group, IEnumerable<string> cacheIds) => $"{prefix}{group}:{string.Join(',', cacheIds.Order(StringComparer.Ordinal))}";

    private static int? Int(string? text) => int.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out var n) ? n : null;

    private IReadOnlyList<string>? IdsOf(string prefix, string group)
    {
        if (Value(prefix, group) is not { } ids)
        {
            return null;
        }

        return ids.Length == 0 ? [] : [.. ids.Split(',').Order(StringComparer.Ordinal)];
    }

    private string? Value(string key, string group)
    {
        var prefix = key + group + ":";
        return Tokens.FirstOrDefault(t => t.StartsWith(prefix, StringComparison.Ordinal))?[prefix.Length..];
    }
}
