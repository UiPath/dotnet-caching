using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;

namespace UiPath.Caching.Migration;

internal static class RouterTelemetry
{
    public const string MeterName = "UiPath.Caching.Migration";

    // Instrument names. Every name the library gives an instrument starts with uipath.caching.
    internal const string RouterLocalHit = "uipath.caching.router.local_hit";
    internal const string RouterRedisHit = "uipath.caching.router.redis_hit";
    internal const string RouterStaleServed = "uipath.caching.router.stale_served";
    internal const string RouterMiss = "uipath.caching.router.miss";
    internal const string RouterFactoryRuns = "uipath.caching.router.factory_runs";
    internal const string RouterUnavailable = "uipath.caching.router.unavailable";
    internal const string RouterUnreadable = "uipath.caching.router.unreadable";
    internal const string RouterPublishFailed = "uipath.caching.router.publish_failed";
    internal const string RouterPending = "uipath.caching.router.pending";
    internal const string RouterFillDropped = "uipath.caching.router.fill_dropped";
    internal const string RouterFillUndone = "uipath.caching.router.fill_undone";
    internal const string RouterOriginOverCap = "uipath.caching.router.origin_over_cap";
    internal const string RouterClientFault = "uipath.caching.router.client_fault";
    internal const string RouterModeChange = "uipath.caching.router.mode_change";
    internal const string RouterLeaveTimedOut = "uipath.caching.router.leave_timed_out";
    internal const string RouterCleanupTimedOut = "uipath.caching.router.cleanup_timed_out";
    internal const string RouterLibraryStartFailed = "uipath.caching.router.library_start_failed";
    internal const string RouterBridge = "uipath.caching.router.bridge";
    internal const string RouterFormatSwitchHeld = "uipath.caching.router.format_switch_held";
    internal const string KeyMoveKeysSkipped = "uipath.caching.keymove.keys_skipped";
    internal const string KeyMoveMemberRefused = "uipath.caching.keymove.member_refused";
    internal const string RefusedRefresh = "refresh";
    internal const string RefusedSetIfChanged = "set_if_changed";
    internal const string RefusedHashMetadata = "hash_metadata";
    internal const string KeyMoveUnitsActive = "uipath.caching.keymove.units_active";
    internal const string KeyMoveLeaseTakeovers = "uipath.caching.keymove.lease_takeovers";
    internal const string KeyMoveMoverPaused = "uipath.caching.keymove.mover_paused";
    internal const string KeyMoveRateChanges = "uipath.caching.keymove.rate_changes";
    internal const string KeyMoveMoverHealth = "uipath.caching.keymove.mover_health";
    internal const string KeyMoveWriteReleaseFailed = "uipath.caching.keymove.write_release_failed";
    internal const string KeyMoveKeysMoved = "uipath.caching.keymove.keys_moved";
    internal const string KeyMoveMergeBlocked = "uipath.caching.keymove.merge_blocked";
    internal const string KeyMoveVersionDeleteFailed = "uipath.caching.keymove.version_delete_failed";
    internal const string KeyMoveCaptureSlow = "uipath.caching.keymove.capture_slow";
    internal const string KeyMoveFenceRefused = "uipath.caching.keymove.fence_refused";
    internal const string KeyMoveGateClosed = "uipath.caching.keymove.gate_closed";
    internal const string KeyMoveIdentityRerun = "uipath.caching.keymove.identity_rerun";
    internal const string KeyMovePromotionAbandoned = "uipath.caching.keymove.promotion_abandoned";
    internal const string KeyMovePromotionExpiring = "uipath.caching.keymove.promotion_expiring";
    internal const string KeyMoveRetryExhausted = "uipath.caching.keymove.retry_exhausted";
    internal const string KeyMoveRetrySuperseded = "uipath.caching.keymove.retry_superseded";
    internal const string KeyMoveUnreadableSource = "uipath.caching.keymove.unreadable_source";
    internal const string KeyMoveReverseCreateCrossSlot = "uipath.caching.keymove.reverse_create_cross_slot";
    internal const string KeyMoveReverseCreateUndoFailed = "uipath.caching.keymove.reverse_create_undo_failed";
    internal const string KeyMovePendingWrite = "uipath.caching.keymove.pending_write";
    internal const string KeyMoveMarkerKeyTooLong = "uipath.caching.keymove.marker_key_too_long";
    internal const string KeyMoveSupersededHelped = "uipath.caching.keymove.superseded_helped";
    internal const string KeyMoveUnmarkDropped = "uipath.caching.keymove.unmark_dropped";
    internal const string KeyMoveMarkerCapacity = "uipath.caching.keymove.marker_capacity";
    internal const string KeyMoveMarkerLate = "uipath.caching.keymove.marker_late";
    internal const string KeyMoveMarkerNoBinding = "uipath.caching.keymove.marker_no_binding";

    private static readonly Meter RouterMeter = new(MeterName, typeof(RouterTelemetry).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion);

    private static readonly ConcurrentDictionary<string, Counter<long>> MoveCounters = new(StringComparer.Ordinal);
    private static readonly ConcurrentDictionary<string, Counter<long>> MarkerCounters = new(StringComparer.Ordinal);
    private static readonly Counter<long> MoverSkipped = RouterMeter.CreateCounter<long>(KeyMoveKeysSkipped);
    private static readonly UpDownCounter<long> MoverUnits = RouterMeter.CreateUpDownCounter<long>(KeyMoveUnitsActive);
    private static readonly Counter<long> MoverTakeovers = RouterMeter.CreateCounter<long>(KeyMoveLeaseTakeovers);
    private static readonly Counter<long> MoverPaused = RouterMeter.CreateCounter<long>(KeyMoveMoverPaused);
    private static readonly Counter<long> MoverRateChange = RouterMeter.CreateCounter<long>(KeyMoveRateChanges);
    private static readonly Counter<long> MoverHealth = RouterMeter.CreateCounter<long>(KeyMoveMoverHealth);
    private static readonly Counter<long> MoveWriteReleaseFailed = RouterMeter.CreateCounter<long>(KeyMoveWriteReleaseFailed);
    private static readonly Counter<long> LocalHit = RouterMeter.CreateCounter<long>(RouterLocalHit);
    private static readonly Counter<long> RedisHit = RouterMeter.CreateCounter<long>(RouterRedisHit);
    private static readonly Counter<long> Stale = RouterMeter.CreateCounter<long>(RouterStaleServed);
    private static readonly Counter<long> Miss = RouterMeter.CreateCounter<long>(RouterMiss);
    private static readonly Counter<long> FactoryRuns = RouterMeter.CreateCounter<long>(RouterFactoryRuns);
    private static readonly Counter<long> Unavailable = RouterMeter.CreateCounter<long>(RouterUnavailable);
    private static readonly Counter<long> Unreadable = RouterMeter.CreateCounter<long>(RouterUnreadable);
    private static readonly Counter<long> PublishFailed = RouterMeter.CreateCounter<long>(RouterPublishFailed);
    private static readonly Counter<long> Pending = RouterMeter.CreateCounter<long>(RouterPending);
    private static readonly Counter<long> FillDropped = RouterMeter.CreateCounter<long>(RouterFillDropped);
    private static readonly Counter<long> FillUndone = RouterMeter.CreateCounter<long>(RouterFillUndone);
    private static readonly Counter<long> OriginOverCap = RouterMeter.CreateCounter<long>(RouterOriginOverCap);
    private static readonly Counter<long> ClientFault = RouterMeter.CreateCounter<long>(RouterClientFault);
    private static readonly Counter<long> ModeChange = RouterMeter.CreateCounter<long>(RouterModeChange);
    private static readonly Counter<long> LeaveTimedOut = RouterMeter.CreateCounter<long>(RouterLeaveTimedOut);
    private static readonly Counter<long> CleanupTimedOut = RouterMeter.CreateCounter<long>(RouterCleanupTimedOut);
    private static readonly Counter<long> LibraryStartFailed = RouterMeter.CreateCounter<long>(RouterLibraryStartFailed);
    private static readonly Counter<long> Bridge = RouterMeter.CreateCounter<long>(RouterBridge);
    private static readonly Counter<long> FormatSwitchHeld = RouterMeter.CreateCounter<long>(RouterFormatSwitchHeld);

    public static void CountLocalHit(string cache, string group, Route route) => Add(LocalHit, cache, group, route.Path, route.Reason);

    public static void CountRedisHit(string cache, string group, RoutePath path, string reason) => Add(RedisHit, cache, group, path, reason);

    public static void CountStale(string cache, string group, Route route) => Add(Stale, cache, group, route.Path, route.Reason);

    public static void CountMiss(string cache, string group, Route route) => Add(Miss, cache, group, route.Path, route.Reason);

    public static void CountFactoryRun(string cache, string group, Route route) => Add(FactoryRuns, cache, group, route.Path, route.Reason);

    public static void CountUnavailable(string cache, string group, RoutePath path, string reason) => Add(Unavailable, cache, group, path, reason);

    public static void CountUnreadable(string cache, string group, RoutePath path, string reason) => Add(Unreadable, cache, group, path, reason);

    public static void CountPublishFailed(string cache, string group, Route route) => Add(PublishFailed, cache, group, route.Path, route.Reason);

    public static void CountPending(string cache, string group, Route route) => Add(Pending, cache, group, route.Path, route.Reason);

    /// <summary>A factory value that was returned and not stored, because the store is closed to the fill.</summary>
    public static void CountFillDropped(string cache, string group, Route route) => Add(FillDropped, cache, group, route.Path, route.Reason);

    /// <summary>A client step that threw: the read is answered as a miss, the write as not confirmed.</summary>
    public static void CountClientFault(string cache, string group, Route route) => Add(ClientFault, cache, group, route.Path, route.Reason);

    /// <summary>A generated value that was stored after a peer removed its key: the result of taking it back.</summary>
    public static void CountFillUndone(string cache, string group, string result)
    {
        if (FillUndone.Enabled)
        {
            FillUndone.Add(1, new TagList { { "cache", cache }, { "group", group }, { "result", result } });
        }
    }

    /// <summary>An origin load that ran over the cap, after it waited for a slot and none came free.</summary>
    public static void CountOriginOverCap(string cache, string group)
    {
        if (OriginOverCap.Enabled)
        {
            OriginOverCap.Add(1, new TagList { { "cache", cache }, { "group", group } });
        }
    }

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

    /// <summary>A counter of the key move data path, by one of the <c>KeyMove</c> name constants above.</summary>
    public static void CountMove(string instrument, string cache, string group)
    {
        var made = MoveCounters.GetOrAdd(instrument, name => RouterMeter.CreateCounter<long>(name));
        if (made.Enabled)
        {
            made.Add(1, new TagList { { "cache", cache }, { "group", group } });
        }
    }

    /// <summary>A key move counter that also says why, as <c>uipath.caching.keymove.merge_blocked</c> does: <c>changing</c>, <c>too_large</c>, <c>unreadable</c> or <c>src_residue</c>.</summary>
    public static void CountMove(string instrument, string cache, string group, string reason)
    {
        var made = MoveCounters.GetOrAdd(instrument, name => RouterMeter.CreateCounter<long>(name));
        if (made.Enabled)
        {
            made.Add(1, new TagList { { "cache", cache }, { "group", group }, { "reason", reason } });
        }
    }

    /// <summary>A counter of the supersession marker, by one of the <c>KeyMove</c> name constants above.</summary>
    public static void CountMarker(string instrument, string cache, string group)
    {
        var made = MarkerCounters.GetOrAdd(instrument, name => RouterMeter.CreateCounter<long>(name));
        if (made.Enabled)
        {
            made.Add(1, new TagList { { "cache", cache }, { "group", group } });
        }
    }

    /// <summary>The mover moved a key: <c>uipath.caching.keymove.keys_moved</c>.</summary>
    public static void CountMoverMoved(string cache, string group) => CountMove(KeyMoveKeysMoved, cache, group);

    /// <summary>The mover left a key in an accepted class or for its next pass: <c>uipath.caching.keymove.keys_skipped</c> with a <c>reason</c> tag, which is a bounded set and never a key.</summary>
    public static void CountMoverSkipped(string cache, string group, string reason, long count = 1)
    {
        if (MoverSkipped.Enabled)
        {
            MoverSkipped.Add(count, new TagList { { "cache", cache }, { "group", group }, { "reason", reason } });
        }
    }

    /// <summary>A scan unit of the mover started (+1) or stopped (-1) on this node: <c>uipath.caching.keymove.units_active</c>.</summary>
    public static void AddMoverUnits(int delta, string group) => MoverUnits.Add(delta, new TagList { { "group", group } });

    /// <summary>A runner took over a unit with a cursor a lapsed lease left behind: <c>uipath.caching.keymove.lease_takeovers</c>.</summary>
    public static void CountMoverLeaseTakeover(string group) => MoverTakeovers.Add(1, new TagList { { "group", group } });

    /// <summary>The mover paused: <c>uipath.caching.keymove.mover_paused</c> with a <c>reason</c> tag from the bounded set <c>red</c>, <c>memory_ceiling</c>, <c>memory_growth</c>, <c>evicted</c>, <c>oom_backoff</c>, <c>schedule</c>, <c>noeviction</c>, <c>pacing</c> (a unit waiting out its rate for more than a few polls).</summary>
    public static void CountMoverPaused(string reason)
    {
        if (MoverPaused.Enabled)
        {
            MoverPaused.Add(1, new TagList { { "reason", reason } });
        }
    }

    /// <summary>A unit's rate went <c>up</c> or <c>down</c>: <c>uipath.caching.keymove.rate_changes</c> with a <c>direction</c> tag. (The router has no gauges, so the rate shows as its changes.)</summary>
    public static void CountMoverRateChange(string direction)
    {
        if (MoverRateChange.Enabled)
        {
            MoverRateChange.Add(1, new TagList { { "direction", direction } });
        }
    }

    /// <summary>One reading of the mover's health: <c>uipath.caching.keymove.mover_health</c> with a <c>state</c> tag (<c>green</c>, <c>amber</c> or <c>red</c>).</summary>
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
