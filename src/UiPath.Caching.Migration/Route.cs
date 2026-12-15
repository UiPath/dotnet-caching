namespace UiPath.Caching.Migration;

internal readonly record struct Route(RoutePath Path, string Reason, bool Bypass = false, bool Tier = true, bool NoFallback = false, bool Hold = false)
{
    public const string Flag = "flag";
    public const string PredicateError = "predicate_error";
    public const string Bypassed = "bypass";
    public const string BypassFlagError = "bypass_flag_error";
    public const string LibraryUnavailable = "library_unavailable";
    public const string OtherClientRead = "other_client_read";
    public const string OtherClientUnreadable = "other_client_unreadable";
    public const string CutOver = "cutover";
    public const string CutoverStateUnknown = "cutover_state_unknown";
    public const string RouterStopped = "router_stopped";

    /// <summary>The call came after the router stopped: it counts nowhere, so it takes no lock and sends nothing.</summary>
    public bool Stopped => ReferenceEquals(Reason, RouterStopped);

    public RoutePath Other => Path == RoutePath.Library ? RoutePath.Source : RoutePath.Library;
}
