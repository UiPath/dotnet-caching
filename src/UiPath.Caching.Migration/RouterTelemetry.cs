using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace UiPath.Caching.Migration;

internal static class RouterTelemetry
{
    public const string MeterName = "UiPath.Caching.Migration";

    private static readonly Meter RouterMeter = new(MeterName);

    private static readonly ConcurrentDictionary<string, Counter<long>> MoveCounters = new(StringComparer.Ordinal);
    private static readonly ConcurrentDictionary<string, Counter<long>> MarkerCounters = new(StringComparer.Ordinal);
    private static readonly Counter<long> MoverSkipped = RouterMeter.CreateCounter<long>("move_skipped");
    private static readonly UpDownCounter<long> MoverUnits = RouterMeter.CreateUpDownCounter<long>("move_units_active");
    private static readonly Counter<long> MoverTakeovers = RouterMeter.CreateCounter<long>("move_lease_takeovers");
    private static readonly Counter<long> MoverPaused = RouterMeter.CreateCounter<long>("move_paused");
    private static readonly Counter<long> MoverRateChange = RouterMeter.CreateCounter<long>("move_rate_changes");
    private static readonly Counter<long> MoverHealth = RouterMeter.CreateCounter<long>("move_health");
    private static readonly Counter<long> MoveWriteReleaseFailed = RouterMeter.CreateCounter<long>("move_write_release_failed");
    private static readonly Counter<long> LocalHit = RouterMeter.CreateCounter<long>("local_hit");
    private static readonly Counter<long> RedisHit = RouterMeter.CreateCounter<long>("redis_hit");
    private static readonly Counter<long> Stale = RouterMeter.CreateCounter<long>("stale_served");
    private static readonly Counter<long> Miss = RouterMeter.CreateCounter<long>("miss");
    private static readonly Counter<long> FactoryRuns = RouterMeter.CreateCounter<long>("factory_runs");
    private static readonly Counter<long> Unavailable = RouterMeter.CreateCounter<long>("unavailable");
    private static readonly Counter<long> Unreadable = RouterMeter.CreateCounter<long>("unreadable");
    private static readonly Counter<long> PublishFailed = RouterMeter.CreateCounter<long>("publish_failed");
    private static readonly Counter<long> Pending = RouterMeter.CreateCounter<long>("pending");
    private static readonly Counter<long> ModeChange = RouterMeter.CreateCounter<long>("mode_change");
    private static readonly Counter<long> LeaveTimedOut = RouterMeter.CreateCounter<long>("leave_timed_out");
    private static readonly Counter<long> CleanupTimedOut = RouterMeter.CreateCounter<long>("cleanup_timed_out");
    private static readonly Counter<long> LibraryStartFailed = RouterMeter.CreateCounter<long>("library_start_failed");
    private static readonly Counter<long> Bridge = RouterMeter.CreateCounter<long>("bridge");
    private static readonly Counter<long> FormatSwitchHeld = RouterMeter.CreateCounter<long>("format_switch_held");

    public static void CountLocalHit(string cache, string group, Route route) => Add(LocalHit, cache, group, route.Path, route.Reason);

    public static void CountRedisHit(string cache, string group, RoutePath path, string reason) => Add(RedisHit, cache, group, path, reason);

    public static void CountStale(string cache, string group, Route route) => Add(Stale, cache, group, route.Path, route.Reason);

    public static void CountMiss(string cache, string group, Route route) => Add(Miss, cache, group, route.Path, route.Reason);

    public static void CountFactoryRun(string cache, string group, Route route) => Add(FactoryRuns, cache, group, route.Path, route.Reason);

    public static void CountUnavailable(string cache, string group, RoutePath path, string reason) => Add(Unavailable, cache, group, path, reason);

    public static void CountUnreadable(string cache, string group, RoutePath path, string reason) => Add(Unreadable, cache, group, path, reason);

    public static void CountPublishFailed(string cache, string group, Route route) => Add(PublishFailed, cache, group, route.Path, route.Reason);

    public static void CountPending(string cache, string group, Route route) => Add(Pending, cache, group, route.Path, route.Reason);

    public static void CountMoveWriteReleaseFailure() => MoveWriteReleaseFailed.Add(1);

    public static void CountModeChange(RouterMode mode, RouterModeReason reason)
    {
        if (ModeChange.Enabled)
        {
            ModeChange.Add(1, new TagList { { "mode", mode == RouterMode.Library ? "library" : "bypass_library" }, { "reason", reason.ToString() } });
        }
    }

    /// <summary>A write that stayed on the group's current format because the group's keys are moving; <paramref name="pending"/> is the format it asked for.</summary>
    public static void CountFormatSwitchHeld(string group, string pending)
    {
        if (FormatSwitchHeld.Enabled)
        {
            FormatSwitchHeld.Add(1, new TagList { { "group", group }, { "pending", pending } });
        }
    }

    /// <summary>A counter of the key move data path: <c>capture_slow</c>, <c>fence_refused</c>, <c>gate_closed</c>, <c>promotion_expiring</c>, <c>identity_rerun</c>, <c>retry_exhausted</c>, <c>unreadable_source</c>.</summary>
    public static void CountMove(string counter, string cache, string group)
    {
        var made = MoveCounters.GetOrAdd(counter, name => RouterMeter.CreateCounter<long>("move_" + name));
        if (made.Enabled)
        {
            made.Add(1, new TagList { { "cache", cache }, { "group", group } });
        }
    }

    /// <summary>A key move counter that also says why, as <c>merge_blocked</c> does: <c>changing</c>, <c>too_large</c>, <c>unreadable</c> or <c>src_residue</c>.</summary>
    public static void CountMove(string counter, string cache, string group, string reason)
    {
        var made = MoveCounters.GetOrAdd(counter, name => RouterMeter.CreateCounter<long>("move_" + name));
        if (made.Enabled)
        {
            made.Add(1, new TagList { { "cache", cache }, { "group", group }, { "reason", reason } });
        }
    }

    /// <summary>A counter of the supersession marker, named <c>cache.keymove.</c> and the counter: <c>unmark_dropped</c>, <c>superseded_helped</c>, <c>pending_write</c>, <c>marker_capacity</c>.</summary>
    public static void CountMarker(string counter, string cache, string group)
    {
        var made = MarkerCounters.GetOrAdd(counter, name => RouterMeter.CreateCounter<long>("cache.keymove." + name));
        if (made.Enabled)
        {
            made.Add(1, new TagList { { "cache", cache }, { "group", group } });
        }
    }

    /// <summary>The mover moved a key: <c>move_moved</c>.</summary>
    public static void CountMoverMoved(string cache, string group) => CountMove("moved", cache, group);

    /// <summary>The mover left a key in an accepted class or for its next pass: <c>move_skipped</c> with a <c>reason</c> tag, which is a bounded set and never a key.</summary>
    public static void CountMoverSkipped(string cache, string group, string reason, long count = 1)
    {
        if (MoverSkipped.Enabled)
        {
            MoverSkipped.Add(count, new TagList { { "cache", cache }, { "group", group }, { "reason", reason } });
        }
    }

    /// <summary>A scan unit of the mover started (+1) or stopped (-1) on this node: <c>move_units_active</c>.</summary>
    public static void AddMoverUnits(int delta, string group) => MoverUnits.Add(delta, new TagList { { "group", group } });

    /// <summary>A runner took over a unit with a cursor a lapsed lease left behind: <c>move_lease_takeovers</c>.</summary>
    public static void CountMoverLeaseTakeover(string group) => MoverTakeovers.Add(1, new TagList { { "group", group } });

    /// <summary>The mover paused: <c>move_paused</c> with a <c>reason</c> tag from the bounded set <c>red</c>, <c>memory_ceiling</c>, <c>memory_growth</c>, <c>evicted</c>, <c>oom_backoff</c>, <c>schedule</c>, <c>noeviction</c>, <c>pacing</c> (a unit waiting out its rate for more than a few polls).</summary>
    public static void CountMoverPaused(string reason)
    {
        if (MoverPaused.Enabled)
        {
            MoverPaused.Add(1, new TagList { { "reason", reason } });
        }
    }

    /// <summary>A unit's rate went <c>up</c> or <c>down</c>: <c>move_rate_changes</c> with a <c>direction</c> tag. (The router has no gauges, so the rate shows as its changes.)</summary>
    public static void CountMoverRateChange(string direction)
    {
        if (MoverRateChange.Enabled)
        {
            MoverRateChange.Add(1, new TagList { { "direction", direction } });
        }
    }

    /// <summary>One reading of the mover's health: <c>move_health</c> with a <c>state</c> tag (<c>green</c>, <c>amber</c> or <c>red</c>).</summary>
    public static void CountMoverHealth(string state)
    {
        if (MoverHealth.Enabled)
        {
            MoverHealth.Add(1, new TagList { { "state", state } });
        }
    }

    public static void CountLibraryStartFailed() => LibraryStartFailed.Add(1);

    public static void CountBridge(string outcome, BridgeMessageKind kind)
    {
        if (Bridge.Enabled)
        {
            var kindTag = kind switch
            {
                BridgeMessageKind.Key => "key",
                BridgeMessageKind.Tag => "tag",
                _ => "clear",
            };
            Bridge.Add(1, new TagList { { "outcome", outcome }, { "kind", kindTag } });
        }
    }

    public static void CountCleanupTimedOut() => CleanupTimedOut.Add(1);

    public static void CountLeaveTimedOut() => LeaveTimedOut.Add(1);

    private static void Add(Counter<long> counter, string cache, string group, RoutePath path, string reason)
    {
        if (!counter.Enabled)
        {
            return;
        }

        counter.Add(
            1,
            new TagList
            {
                { "cache", cache },
                { "group", group },
                { "path", path == RoutePath.Library ? "library" : "source" },
                { "path_reason", reason },
            });
    }
}
