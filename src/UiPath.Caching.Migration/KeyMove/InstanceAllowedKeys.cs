using System.Security.Cryptography;
using System.Text;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>
/// The keys the operator allowed to stay on each side of an instance move, as exact physical keys. The start writes them once to a record of the move on both instances;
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
    private const string RecordVersion = "1";

    private readonly HashSet<string> _source;
    private readonly HashSet<string> _destination;

    private InstanceAllowedKeys(HashSet<string> source, HashSet<string> destination)
    {
        _source = source;
        _destination = destination;
    }

    /// <summary>The set's content as one string, so a scan made for another set is told apart.</summary>
    public string Signature => string.Join(',', _source.Order(StringComparer.Ordinal)) + "|" + string.Join(',', _destination.Order(StringComparer.Ordinal));

    /// <summary>The checksum the record carries, fixed for the move's life; empty for a set read from the settings, which has no record.</summary>
    public string Sum { get; private init; } = string.Empty;

    /// <summary>The logical name of the record on the destination, which a guarded write binds; empty for a set read from the settings.</summary>
    public RedisKey RecordKey { get; private init; }

    /// <summary>The set the start admits, from the settings and the sides' prefixes; each side's value is <c>v1:</c> and its sorted upper-case hex keys, comma separated.</summary>
    public static (string Source, string Destination) Encode(InstanceMoveGateSettings settings, InstanceSide source, InstanceSide destination) =>
        (Encode(settings.AllowedSourceKeys, source), Encode(settings.AllowedDestinationKeys, destination));

    /// <summary>The set the settings name now, for a check that runs before any move holds a record.</summary>
    public static InstanceAllowedKeys FromSettings(InstanceMoveGateSettings settings, InstanceSide source, InstanceSide destination) =>
        new(Hexes(settings.AllowedSourceKeys, source), Hexes(settings.AllowedDestinationKeys, destination));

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
            ? new InstanceAllowedKeys(parsedSource, parsedDestination) { Sum = sum, RecordKey = key }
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

    private static bool Holds(HashSet<string> keys, RedisKey physical) =>
        keys.Count > 0 && (byte[]?)physical is { } bytes && keys.Contains(Convert.ToHexString(bytes));

    private static string Encode(IReadOnlyList<string>? keys, InstanceSide side) =>
        Version + string.Join(',', Hexes(keys, side).Order(StringComparer.Ordinal));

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

    private static HashSet<string>? Parse(string value)
    {
        if (!value.StartsWith(Version, StringComparison.Ordinal))
        {
            return null;
        }

        var hexes = new HashSet<string>(StringComparer.Ordinal);
        var body = value[Version.Length..];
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
