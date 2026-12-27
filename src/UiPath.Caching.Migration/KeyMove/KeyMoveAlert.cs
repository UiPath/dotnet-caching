namespace UiPath.Caching.Migration.KeyMove;

/// <summary>An alert of the key move node or its leader.</summary>
/// <remarks>
/// Codes raised by the registration and the data operations: <c>ambiguous_ownership</c> (a key two caches own, left in place),
/// <c>unmovable_destination</c> (a cache maps a key outside its own namespace),
/// <c>rewire_failed</c>, <c>versions_failed</c> (a step of the durable version sets failed), <c>invalid_version</c> (a version in an advert or a durable set that breaks the standard key part rule, skipped), <c>gate_stuck</c>, <c>gate_reopened</c>, <c>upkeep_failed</c>, <c>cutover_setting_missing</c> (only the key move has kept the group on the library path for 60 seconds), and <c>clock_skew</c> with <c>clock_skew_cleared</c> (a server clock further from the node's than the bound, or unreadable; writes are not refused). The leader also reports blocked transitions, skipped replication waits, and other transition outcomes.
/// </remarks>
public sealed class KeyMoveAlert
{
    private readonly Func<string>? _makeDetail;

    internal KeyMoveAlert(string group, string code, string detail)
    {
        Group = group;
        Code = code;
        Detail = detail;
    }

    internal KeyMoveAlert(string group, string code, string scope, Func<string> detail)
    {
        Group = group;
        Code = code;
        Scope = scope;
        _makeDetail = detail;
    }

    /// <summary>The group it concerns; empty for the node.</summary>
    public string Group { get; }

    /// <summary>What happened.</summary>
    public string Code { get; }

    /// <summary>What the code names, such as a cache, a key or a node.</summary>
    public string Detail { get => field ??= _makeDetail!(); private set; }

    /// <summary>Set for alerts that repeat per key; they are throttled per group, code and scope, with the detail built only when one is sent.</summary>
    internal string? Scope { get; }
}
