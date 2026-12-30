using System.Globalization;

namespace UiPath.Caching.Migration;

/// <summary>What one <c>INFO</c> reply says about a node that the mover cares about.</summary>
internal sealed record NodeInfo(string Unit, bool IsReplica, long UsedMemory, long MaxMemory, string Policy, long EvictedKeys, double CpuSeconds, long? ReplOffset, bool? LinkUp, string Node = "")
{
    /// <summary>A replica the topology names that the connection cannot reach: no reading, and its link counts as down.</summary>
    public static NodeInfo Down(string unit, string node) => new(unit, true, 0, 0, string.Empty, 0, 0, null, false, node);

    /// <summary>Reads an <c>INFO</c> reply; a required field that is missing or unparseable throws <see cref="FormatException"/>.</summary>
    public static NodeInfo Parse(string unit, bool isReplica, string text, string node = "")
    {
        var fields = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var line in (text ?? string.Empty).Split('\n'))
        {
            var trimmed = line.Trim();
            var colon = trimmed.IndexOf(':', StringComparison.Ordinal);
            if (trimmed.Length == 0 || trimmed[0] == '#' || colon <= 0)
            {
                continue;
            }

            fields[trimmed[..colon]] = trimmed[(colon + 1)..];
        }

        return FromFields(unit, isReplica, fields, node);
    }

    private static NodeInfo FromFields(string unit, bool isReplica, Dictionary<string, string> fields, string node)
    {
        string Text(string name) => fields.TryGetValue(name, out var v) && v.Length > 0 ? v : throw new FormatException($"INFO of {unit} has no {name}.");
        long Long(string name) => long.TryParse(Text(name), NumberStyles.Integer, CultureInfo.InvariantCulture, out var n) && n >= 0 ? n : throw new FormatException($"INFO of {unit} has an unreadable {name}.");
        long? Reported(string name) => fields.ContainsKey(name) ? Long(name) : null;
        double Double(string name) => double.TryParse(Text(name), NumberStyles.Float, CultureInfo.InvariantCulture, out var n) && double.IsFinite(n) && n >= 0 ? n : throw new FormatException($"INFO of {unit} has an unreadable {name}.");
        var offset = isReplica ? "slave_repl_offset" : "master_repl_offset";
        bool? link = isReplica ? string.Equals(Text("master_link_status"), "up", StringComparison.Ordinal) : null;

        // A managed service can leave out the offset or the limit: the lag is then not judged, and there is no ceiling. One that is there but unreadable still throws, except the offset of a replica whose link is down, which reads red on the link alone.
        long? replOffset = link == false ? OptionalOffset(fields, offset) : Reported(offset);
        return new NodeInfo(
            unit,
            isReplica,
            Long("used_memory"),
            Reported("maxmemory") ?? 0,
            Text("maxmemory_policy"),
            Long("evicted_keys"),
            Double("used_cpu_sys") + Double("used_cpu_user"),
            replOffset,
            link,
            node);
    }

    private static long? OptionalOffset(Dictionary<string, string> fields, string offset) =>
        fields.TryGetValue(offset, out var raw) && long.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed) && parsed >= 0 ? parsed : null;
}
