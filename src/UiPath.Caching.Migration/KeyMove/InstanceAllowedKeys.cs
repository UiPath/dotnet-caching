namespace UiPath.Caching.Migration.KeyMove;

/// <summary>
/// The keys the operator allowed to stay on each side of an instance move, as exact physical keys. The start stores them in the move's state record, so every node that
/// adopts the move enforces the set the start approved, whatever its own configuration says.
/// </summary>
internal sealed class InstanceAllowedKeys
{
    private const string Version = "v1:";

    private readonly HashSet<string> _source;
    private readonly HashSet<string> _destination;

    private InstanceAllowedKeys(HashSet<string> source, HashSet<string> destination)
    {
        _source = source;
        _destination = destination;
    }

    /// <summary>The set's content as one string, so a scan made for another set is told apart.</summary>
    public string Signature => string.Join(',', _source.Order(StringComparer.Ordinal)) + "|" + string.Join(',', _destination.Order(StringComparer.Ordinal));

    /// <summary>The set the start admits, from the settings and the sides' prefixes; each side's value is <c>v1:</c> and its sorted upper-case hex keys, comma separated.</summary>
    public static (string Source, string Destination) Encode(InstanceMoveGateSettings settings, InstanceSide source, InstanceSide destination) =>
        (Encode(settings.AllowedSourceKeys, source), Encode(settings.AllowedDestinationKeys, destination));

    /// <summary>The set the settings name now, for a check that runs before any move holds a record.</summary>
    public static InstanceAllowedKeys FromSettings(InstanceMoveGateSettings settings, InstanceSide source, InstanceSide destination) =>
        new(Hexes(settings.AllowedSourceKeys, source), Hexes(settings.AllowedDestinationKeys, destination));

    /// <summary>The set stored with the move; null when the record is missing or unreadable on either side, which every user takes as a reason to touch nothing.</summary>
    public static InstanceAllowedKeys? Persisted(StateRecord? state) =>
        state is not null && Parse(state.Field(StateFields.AllowedKeysSource)) is { } source && Parse(state.Field(StateFields.AllowedKeysDestination)) is { } destination
            ? new InstanceAllowedKeys(source, destination)
            : null;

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
