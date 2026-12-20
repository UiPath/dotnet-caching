using System.Security.Cryptography;
using System.Text;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>
/// The keys allowed to stay on each side of an instance move: exact physical keys, and literal prefixes of the key name without the connector prefix. The start writes them once to a record of the move on both instances;
/// every node that adopts the move enforces that record, whatever its own configuration says.
/// </summary>
internal sealed class InstanceAllowedKeys
{
    internal const string SourceField = "src";
    internal const string DestinationField = "dst";
    internal const string MoveField = "mv";
    internal const string VersionField = "v";
    internal const string SumField = "sum";

    private const string Version = "v1:";

    // A side with prefixes is written in this version only, so a node that knows only the first one reads no set and touches nothing.
    private const string PrefixVersion = "v2:";
    private const string RecordVersion = "1";

    private readonly HashSet<string> _source;
    private readonly HashSet<string> _destination;
    private readonly KeyPrefixSet _sourcePrefixes;
    private readonly KeyPrefixSet _destinationPrefixes;

    private InstanceAllowedKeys(HashSet<string> source, HashSet<string> destination, KeyPrefixSet sourcePrefixes, KeyPrefixSet destinationPrefixes)
    {
        _source = source;
        _destination = destination;
        _sourcePrefixes = sourcePrefixes;
        _destinationPrefixes = destinationPrefixes;
    }

    /// <summary>The set's content as one string, so a scan made for another set is told apart.</summary>
    public string Signature
    {
        get
        {
            var keys = string.Join(',', _source.Order(StringComparer.Ordinal)) + "|" + string.Join(',', _destination.Order(StringComparer.Ordinal));
            return HasPrefixes ? keys + "|p:" + Hexes(_sourcePrefixes) + "|" + Hexes(_destinationPrefixes) : keys;
        }
    }

    public bool HasPrefixes => _sourcePrefixes.Count > 0 || _destinationPrefixes.Count > 0;

    /// <summary>The checksum the record carries, fixed for the move's life; empty for a set read from the settings, which has no record.</summary>
    public string Sum { get; private init; } = string.Empty;

    /// <summary>The logical name of the record on the destination, which a guarded write binds; empty for a set read from the settings.</summary>
    public RedisKey RecordKey { get; private init; }

    /// <summary>The set the start admits: per side <c>v1:</c> and its sorted upper-case hex keys, or <c>v2:</c>, the keys, <c>|</c> and the prefixes when it has prefixes.</summary>
    public static (string Source, string Destination) Encode(InstanceMoveGateSettings settings, InstanceSide source, InstanceSide destination) =>
        (Encode(settings.AllowedSourceKeys, settings.AllowedKeyPrefixes, source), Encode(settings.AllowedDestinationKeys, settings.AllowedKeyPrefixes, destination));

    /// <summary>The set the settings name now, for a check that runs before any move holds a record.</summary>
    public static InstanceAllowedKeys FromSettings(InstanceMoveGateSettings settings, InstanceSide source, InstanceSide destination)
    {
        var prefixes = PrefixesOf(settings.AllowedKeyPrefixes);
        return new(Hexes(settings.AllowedSourceKeys, source), Hexes(settings.AllowedDestinationKeys, destination), prefixes, prefixes);
    }

    public static KeyPrefixSet PrefixesOf(IReadOnlyList<string>? prefixes) => KeyPrefixSet.Of((prefixes ?? []).Select(Encoding.UTF8.GetBytes));

    /// <summary>The checksum of a record's content: its version, the move that wrote it and both encoded sets.</summary>
    public static string Checksum(long moveId, string source, string destination) =>
        Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes($"{RecordVersion}\n{moveId}\n{source}\n{destination}")));

    /// <summary>The fields of the record the start writes.</summary>
    public static HashEntry[] ToRecord(long moveId, (string Source, string Destination) keys) =>
    [
        new(VersionField, RecordVersion),
        new(MoveField, moveId),
        new(SourceField, keys.Source),
        new(DestinationField, keys.Destination),
        new(SumField, Checksum(moveId, keys.Source, keys.Destination)),
    ];

    /// <summary>The set the record of <paramref name="keys"/> holds, as a reader of that record sees it.</summary>
    public static InstanceAllowedKeys FromEncoded(long moveId, (string Source, string Destination) keys, RedisKey key = default) =>
        FromRecord(ToRecord(moveId, keys), key) ?? throw new FormatException("The allowed keys are not a readable set.");

    /// <summary>The set a record holds; null when the hash is empty, has another version or fields, holds a set that does not parse, or its checksum does not match.</summary>
    public static InstanceAllowedKeys? FromRecord(HashEntry[] entries, RedisKey key = default)
    {
        if (entries.Length != 5)
        {
            return null;
        }

        var fields = entries.ToDictionary(entry => entry.Name.ToString(), entry => entry.Value.ToString(), StringComparer.Ordinal);
        if (!fields.TryGetValue(VersionField, out var version) || version != RecordVersion ||
            !fields.TryGetValue(MoveField, out var move) || !long.TryParse(move, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out var moveId) ||
            !fields.TryGetValue(SourceField, out var source) || !fields.TryGetValue(DestinationField, out var destination) ||
            !fields.TryGetValue(SumField, out var sum) || sum != Checksum(moveId, source, destination))
        {
            return null;
        }

        return Parse(source) is { } parsedSource && Parse(destination) is { } parsedDestination
            ? new InstanceAllowedKeys(parsedSource.Keys, parsedDestination.Keys, parsedSource.Prefixes, parsedDestination.Prefixes) { Sum = sum, RecordKey = key }
            : null;
    }

    /// <summary>Whether the physical key is an allowed key of <paramref name="side"/>, compared by its bytes.</summary>
    public bool Holds(RecordSide side, RedisKey physical) => Holds(side == RecordSide.Src ? _source : _destination, physical);

    /// <summary>Whether the move may neither read nor write the key: it is allowed where it was scanned, or the same logical key is allowed on the other side, where a copy would write it.</summary>
    public bool Covers(InstanceMoverSides sides, RecordSide scanned, RedisKey scannedKey, string logical)
    {
        // The default is no allowed key: nothing is covered, and no opposite key is built or encoded.
        if (_source.Count == 0 && _destination.Count == 0)
        {
            return false;
        }

        var (here, there) = scanned == RecordSide.Src ? (_source, _destination) : (_destination, _source);
        var other = scanned == RecordSide.Src ? RecordSide.Dst : RecordSide.Src;
        return Holds(here, scannedKey) || (there.Count > 0 && Holds(there, sides.View(other).ToPhysical(logical)));
    }

    /// <summary>Whether the key's name without the connector prefix starts with a prefix of <paramref name="side"/>.</summary>
    public bool HoldsByPrefix(RecordSide side, InstanceSide view, RedisKey physical) =>
        (side == RecordSide.Src ? _sourcePrefixes : _destinationPrefixes) is { Count: > 0 } prefixes && view.TryGetScopedName((byte[]?)physical, out var scoped) && prefixes.Matches(scoped);

    /// <summary>Whether a scanned key falls under a prefix of either side, which is a conflict for a registered cache.</summary>
    public bool UnderPrefix(InstanceMoverSides sides, RecordSide scanned, RedisKey scannedKey) =>
        HasPrefixes && sides.View(scanned).TryGetScopedName((byte[]?)scannedKey, out var scoped) && (_sourcePrefixes.Matches(scoped) || _destinationPrefixes.Matches(scoped));

    private static bool Holds(HashSet<string> keys, RedisKey physical) =>
        keys.Count > 0 && (byte[]?)physical is { } bytes && keys.Contains(Convert.ToHexString(bytes));

    private static string Encode(IReadOnlyList<string>? keys, IReadOnlyList<string>? prefixes, InstanceSide side)
    {
        var exact = string.Join(',', Hexes(keys, side).Order(StringComparer.Ordinal));
        var compiled = PrefixesOf(prefixes);
        return compiled.Count == 0 ? Version + exact : PrefixVersion + exact + "|" + Hexes(compiled);
    }

    private static string Hexes(KeyPrefixSet prefixes) => string.Join(',', prefixes.Prefixes.Select(Convert.ToHexString));

    // An allowed key is exempt in the form the connection writes it and, for a prefix with no brace, in the form that wraps the prefix and the key in a hash tag.
    private static HashSet<string> Hexes(IReadOnlyList<string>? keys, InstanceSide side)
    {
        var hexes = new HashSet<string>(StringComparer.Ordinal);
        foreach (var key in keys ?? [])
        {
            foreach (var physical in side.PhysicalForms(key))
            {
                hexes.Add(Convert.ToHexString(physical));
            }
        }

        return hexes;
    }

    private static (HashSet<string> Keys, KeyPrefixSet Prefixes)? Parse(string value)
    {
        if (value.StartsWith(Version, StringComparison.Ordinal))
        {
            return ParseHexes(value[Version.Length..]) is { } keys ? (keys, KeyPrefixSet.Empty) : null;
        }

        // The second version always holds a prefix, so an empty list there is a record no start wrote.
        var parts = value.StartsWith(PrefixVersion, StringComparison.Ordinal) ? value[PrefixVersion.Length..].Split('|') : [];
        if (parts.Length != 2 || ParseHexes(parts[0]) is not { } exact || ParseHexes(parts[1]) is not { Count: > 0 } hexes)
        {
            return null;
        }

        var prefixes = KeyPrefixSet.Of(hexes.Select(Convert.FromHexString));
        return prefixes.Count == hexes.Count ? (exact, prefixes) : null;
    }

    private static HashSet<string>? ParseHexes(string body)
    {
        var hexes = new HashSet<string>(StringComparer.Ordinal);
        foreach (var hex in body.Length == 0 ? [] : body.Split(','))
        {
            if (hex.Length == 0 || hex.Length % 2 != 0 || !hex.All(ClaimGrammar.IsHex) || hex.Any(char.IsLower))
            {
                return null;
            }

            hexes.Add(hex);
        }

        return hexes;
    }
}
