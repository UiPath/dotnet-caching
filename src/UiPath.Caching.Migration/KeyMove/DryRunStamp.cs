using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The dry-run report and the off identity it was issued for by the leader. <paramref name="Version"/> is the estimate the leader that wrote it made: from 2 on, the estimate holds the duplicate copies a start that tolerates keys will make; a stamp of an older leader has none.</summary>
internal sealed record DryRunStamp(DateTimeOffset At, long EstimatedBytes, string Summary, string? LeaderStateId = null, int Version = DryRunStamp.CurrentVersion)
{
    public const int CurrentVersion = 2;

    /// <summary>The summary entry of a report whose repeated scan hits were dropped, so its counts are of distinct keys.</summary>
    public const string DistinctSource = "distinct_source";

    /// <summary>Inventory classes that cannot be attributed or safely accounted for.</summary>
    public string Unsettled => string.Join(',', Summary.Split(',').Where(IsUnsettled));

    public static DryRunStamp? TryParse(string text)
    {
        var parts = text.Split('|', 5);
        if (parts.Length < 2
            || !long.TryParse(parts[0], NumberStyles.None, CultureInfo.InvariantCulture, out var ms)
            || !long.TryParse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture, out var bytes))
        {
            return null;
        }

        // A stamp with no version field is one an older leader wrote, whose estimate leaves out the duplicate copies.
        var version = parts.Length == 5 && int.TryParse(parts[4], NumberStyles.None, CultureInfo.InvariantCulture, out var stated) ? stated : 1;
        return new DryRunStamp(DateTimeOffset.FromUnixTimeMilliseconds(ms), bytes, parts.Length >= 3 ? parts[2] : string.Empty, parts.Length >= 4 ? parts[3] : null, version);
    }

    public string Encode()
    {
        var report = string.Create(CultureInfo.InvariantCulture, $"{At.ToUnixTimeMilliseconds()}|{EstimatedBytes}|{Summary}");
        // Only a stamp issued for a leader' state identity gates a start, so only that one carries the version, after the identity an older reader takes whole and so refuses.
        return LeaderStateId is null ? report : string.Create(CultureInfo.InvariantCulture, $"{report}|{LeaderStateId}|{Version}");
    }

    /// <summary>The count the report gives <paramref name="name"/>, such as <c>movable</c>; 0 when it names none.</summary>
    public long Count(string name)
    {
        foreach (var count in Summary.Split(','))
        {
            var separator = count.IndexOf('=');
            if (separator > 0 && count.AsSpan(0, separator).SequenceEqual(name) && long.TryParse(count.AsSpan(separator + 1), NumberStyles.None, CultureInfo.InvariantCulture, out var keys))
            {
                return keys;
            }
        }

        return 0;
    }

    /// <summary>Whether the stamp holds <paramref name="name"/> at all, such as <c>distinct_source</c>.</summary>
    public bool Has(string name) => Summary.Split(',').Any(count => count.StartsWith(name + "=", StringComparison.Ordinal));

    // A forward dry run records a bare hash when it has no bound target to probe.
    private static bool IsUnsettled(string count)
    {
        var separator = count.IndexOf('=');
        return separator > 0 &&
            count.AsSpan(0, separator) is "blocked" or "ambiguous" or "no_target" or "hash" or "unavailable" &&
            long.TryParse(count.AsSpan(separator + 1), NumberStyles.None, CultureInfo.InvariantCulture, out var keys) && keys > 0;
    }
}
