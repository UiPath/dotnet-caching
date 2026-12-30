namespace UiPath.Caching.Migration.KeyMove;

internal static partial class StepPlanner
{
    // Only transitions the flag can call off; the way back that has begun (returning on to the abandon) and a repair run to the end.
    internal static string? Classify(StateRecord state)
    {
        var prev = state.Prev.Split(':');
        if (prev.Length != 5)
        {
            return null;
        }

        return (prev[0], prev[1], state.State, state.Direction) switch
        {
            (KeyMoveStates.Off, _, KeyMoveStates.Preparing, "fwd") => "X1",
            (KeyMoveStates.Preparing, "fwd", KeyMoveStates.Switching, "fwd") => "X2",
            (KeyMoveStates.Preparing or KeyMoveStates.Switching, "fwd", KeyMoveStates.Copying, "fwd") => "X3",
            (KeyMoveStates.Copying, "fwd", KeyMoveStates.Copied, "fwd") => "X4",
            (KeyMoveStates.Copied, "fwd", KeyMoveStates.Done, _) => "X5",
            (KeyMoveStates.Preparing or KeyMoveStates.Switching, "fwd", KeyMoveStates.Off, _) => "X6",
            (KeyMoveStates.Copying or KeyMoveStates.Copied, "fwd", KeyMoveStates.Preparing, "rev") => "X7",
            (KeyMoveStates.Copied, "fwd", KeyMoveStates.Copying, "fwd") => "X13",
            _ => null,
        };
    }

    internal static string? BarrierDetail(StateRecord state)
    {
        const string prefix = StagePending + ":";
        var blocked = state.Field(StateFields.Blocked);
        return blocked.StartsWith(prefix + KeyMoveGateIds.TransitionBarrier + ":", StringComparison.Ordinal) ? blocked[prefix.Length..] : null;
    }

    // A transition at dur=0: completed when it is still asked for or already a reverse, abandoned before the commit when the flag no longer asks for it.
    private static StepPlan InFlight(StepInput i, StageDriverOptions options)
    {
        var state = i.State;
        var kind = Classify(state);

        // From the commit on nothing is called off: the transition completes whatever the flag shows.
        if (kind is not null && state.Field(StateFields.CommitBegun) != state.Id)
        {
            if (!StillAsked(i, kind))
            {
                return new StepPlan(StepKind.Abandon);
            }

            // A forward step before the commit needs evidence: a pod that has not read the flag, or no fresh advert at all, is no view at or above the stage.
            if (ForwardLevel(kind) is not null && (i.Fresh.Count == 0 || i.Fresh.Any(a => a.FlagOf(i.Group) is null)))
            {
                var nodes = string.Join(',', i.Fresh.Where(a => a.FlagOf(i.Group) is null).Select(a => a.Node));
                return StepPlan.Wait(StagePending, $"flag_view:{nodes}");
            }
        }

        if (i.DurZeroFor >= options.DurRetry)
        {
            return new StepPlan(StepKind.Resume, Alerts: [new StageAlert("transition_resumed", kind ?? "X12")]);
        }

        // The retry time lets the attempt of another leader end. The attempt of this one is over, and the writes of the group wait.
        if (i.RetriesOwnTransition)
        {
            return new StepPlan(StepKind.Resume);
        }

        return BarrierDetail(state) is { } detail ? StepPlan.Wait(StagePending, detail) : StepPlan.Nothing;
    }

    private static bool StillAsked(StepInput i, string kind)
    {
        var views = i.Fresh.Select(a => a.FlagOf(i.Group)).Where(v => v is not null).Select(v => v!.Value).ToArray();
        return kind switch
        {
            "X1" or "X2" or "X3" => !views.Any(v => v < 3),
            "X4" => !views.Any(v => v < 4),
            "X5" => !views.Any(v => v < 5),
            "X6" or "X7" => views.Any(v => v <= 2),
            "X13" => views.Any(v => v == 3) && !views.Any(v => v <= 2),
            _ => true,
        };
    }

    private static int? ForwardLevel(string kind) => kind switch
    {
        "X1" or "X2" or "X3" => 3,
        "X4" => 4,
        "X5" => 5,
        _ => null,
    };
}
