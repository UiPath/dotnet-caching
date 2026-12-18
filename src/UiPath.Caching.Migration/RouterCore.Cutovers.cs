namespace UiPath.Caching.Migration;

internal sealed partial class RouterCore
{
    /// <summary>Set before the caches are built and null when the router has no cutover setting, in which case no call does any cutover work.</summary>
    public CutoverCoordinator? Cutovers { get; set; }

    /// <summary>Set with the cutover when the router has a write format setting; null leaves every library write on the stack default.</summary>
    public WriteFormatSelector? WriteFormats { get; set; }

    /// <summary>Whether the cutover of any group is applied, so the library must run whatever the bypass flag says.</summary>
    public bool AnyCutoverApplied => Cutovers?.AnyApplied == true;

    /// <summary>Told when the cutover of a group is applied or withdrawn, as it happens. Under the bypass flag the start loop reacts at once instead of at its timer: with nothing applied any more the stored start failure is dropped and the retry schedule starts again, and with a cutover applied the loop tries a start now, or once the first retry delay has passed since a start that just failed. With the flag off it changes nothing, so a setting that flaps cannot shorten the backoff.</summary>
    public void CutoverAppliedChanged()
    {
        if (Volatile.Read(ref _flagSeen) != 1 || LibraryStarted)
        {
            return;
        }

        if (!AnyCutoverApplied)
        {
            // No start is tried now, so a failure from before must not come back when a cutover applies again before the loop wakes. A failure written by an attempt that was already running is dropped by that attempt, which reads the same state after it writes.
            Volatile.Write(ref _lastStartFailure, null);
        }

        // One signal for the wake-up and the new retry schedule: the loop takes both when it swaps the nudge.
        Volatile.Read(ref _startNudge).TrySetResult();
    }

    public GroupCutover? CutoverFor(string group) => Cutovers?.GroupFor(group);

    /// <summary>Asked again at the point a call would take the source as its fallback: the cutover must still be unapplied and its state read recently enough.</summary>
    public bool MaySourceFallback(GroupCutover? cutover) => cutover is null || (!cutover.Applied && cutover.StateKnown(Clock, Cutovers!.StateValidity));

    /// <summary>The route a captured source write may still take, asked again right before it is sent, as a factory or a lock can hold it past the cutover and the state it was admitted under. A cutover that applied since sends it to the library, and a state too old to tell leaves it unanswered.</summary>
    public Route Revalidate(GroupCutover? cutover, Route route)
    {
        if (cutover is null || route.Path != RoutePath.Source)
        {
            return route;
        }

        if (cutover.Applied)
        {
            return RoutePrecedence.CutOver(route.Tier);
        }

        return cutover.StateKnown(Clock, Cutovers!.StateValidity) ? route : RoutePrecedence.Unknown;
    }

    /// <summary>Admits a call of a group that can cut over: a group the cutover applies to goes to the library and never the source; one that is not known to be unswitched is answered unavailable; any other keeps its usual path and is counted until it ends, so the cutover can tell when the old path has drained.</summary>
    public Admission Admit(GroupCutover cutover, string group, out Route route)
    {
        if (!TryAdmit(out var admission))
        {
            route = RoutePrecedence.Stopped;
            return default;
        }

        var flag = ReadFlag();
        var inBypass = admission.Mode == BypassIndex || !LibraryStarted;
        var tierOpen = Volatile.Read(ref _tierClosed) == 0;
        if (!cutover.TryBeginSource())
        {
            route = RoutePrecedence.CutOver(tierOpen && !inBypass && flag == FlagState.Off);
            return admission;
        }

        admission = admission.WithCutover(cutover);
        if (!cutover.StateKnown(Clock, Cutovers!.StateValidity))
        {
            route = RoutePrecedence.Unknown;
            return admission;
        }

        route = RoutePrecedence.Resolve(inBypass, !LibraryStarted, flag, tierOpen, LibrarySetting, group);
        return admission;
    }
}
