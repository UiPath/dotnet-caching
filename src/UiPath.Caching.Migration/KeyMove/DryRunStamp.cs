using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The dry-run report and the off identity it was issued for by the leader.</summary>
internal sealed record DryRunStamp(DateTimeOffset At, long EstimatedBytes, string Summary, string? LeaderStateId = null)
{
    /// <summary>Inventory classes that cannot be attributed or safely accounted for.</summary>
    public string Unsettled => string.Join(',', Summary.Split(',').Where(IsUnsettled));

    public static DryRunStamp? TryParse(string text)
    {
        var parts = text.Split('|', 4);
        if (parts.Length < 2
            || !long.TryParse(parts[0], NumberStyles.None, CultureInfo.InvariantCulture, out var ms)
            || !long.TryParse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture, out var bytes))
        {
            return null;
        }

        return new DryRunStamp(DateTimeOffset.FromUnixTimeMilliseconds(ms), bytes, parts.Length >= 3 ? parts[2] : string.Empty, parts.Length == 4 ? parts[3] : null);
    }

    public string Encode()
    {
        var report = string.Create(CultureInfo.InvariantCulture, $"{At.ToUnixTimeMilliseconds()}|{EstimatedBytes}|{Summary}");
        return LeaderStateId is null ? report : $"{report}|{LeaderStateId}";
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

    // A forward dry run records a bare hash when it has no bound target to probe.
    private static bool IsUnsettled(string count)
    {
        var separator = count.IndexOf('=');
        return separator > 0 &&
            count.AsSpan(0, separator) is "blocked" or "ambiguous" or "no_target" or "hash" or "unavailable" &&
            long.TryParse(count.AsSpan(separator + 1), NumberStyles.None, CultureInfo.InvariantCulture, out var keys) && keys > 0;
    }
}
