using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

internal static class InstanceKeyspace
{
    /// <summary>Reads the key counts of every populated database from INFO keyspace.</summary>
    public static IReadOnlyDictionary<int, long> Parse(string? info)
    {
        var lines = info?.Split('\n', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries);
        if (lines is not [("# Keyspace" or "txt:# Keyspace"), ..])
        {
            throw new FormatException("Redis did not report its keyspace.");
        }

        var counts = new Dictionary<int, long>();
        foreach (var line in lines.Skip(1))
        {
            var colon = line.IndexOf(':', StringComparison.Ordinal);
            if (!line.StartsWith("db", StringComparison.Ordinal) || colon <= 2 ||
                !int.TryParse(line.AsSpan(2, colon - 2), NumberStyles.None, CultureInfo.InvariantCulture, out var database) ||
                !TryCount(line.AsSpan(colon + 1), out var keys) || !counts.TryAdd(database, keys))
            {
                throw new FormatException("Redis reported an invalid database in its keyspace.");
            }
        }

        return counts;
    }

    private static bool TryCount(ReadOnlySpan<char> fields, out long keys)
    {
        keys = 0;
        const string prefix = "keys=";
        var comma = fields.IndexOf(',');
        var first = comma < 0 ? fields : fields[..comma];
        return first.StartsWith(prefix, StringComparison.Ordinal) &&
            long.TryParse(first[prefix.Length..], NumberStyles.None, CultureInfo.InvariantCulture, out keys);
    }
}
