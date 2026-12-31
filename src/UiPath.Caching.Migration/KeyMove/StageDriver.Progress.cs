using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class StageDriver
{
    private const string HeldNone = "none";
    private const string HeldOperator = "operator";
    private const string HeldAutomatic = "automatic";

    private static string HeldOf(StateRecord state)
    {
        if (state.HoldOp.Length > 0)
        {
            return HeldOperator;
        }

        return state.HoldAuto.Length > 0 ? HeldAutomatic : HeldNone;
    }

    private static DateTimeOffset? EnteredAt(StateRecord state) =>
        long.TryParse(state.Field(StateFields.Updated), NumberStyles.None, CultureInfo.InvariantCulture, out var ms) ? DateTimeOffset.FromUnixTimeMilliseconds(ms) : null;

    private static void ForgetProgress(string group, GroupMemory memory)
    {
        KeyMoveTelemetry.ForgetGroup(group);
        memory.Stage = null;
        memory.TotalsDirection = null;
    }

    // The leader's view of the group for the progress gauges: the stage it read and its age, the time spent in a stage it saw the group leave, and the dry-run totals once per lease.
    private async Task RecordProgressAsync(string group, StateRecord state, GroupMemory memory)
    {
        if (state.State == KeyMoveStates.Done && state.Swept == state.Id)
        {
            ForgetProgress(group, memory);
            return;
        }

        var entered = EnteredAt(state);
        if (memory.Stage is { } seen && (seen.State != state.State || seen.Direction != state.Direction) && seen.Entered is { } from && entered is { } to && to >= from)
        {
            KeyMoveTelemetry.RecordStageDuration(group, KeyMoveStates.NameOf(seen.State, seen.Direction), seen.Direction, to - from);
        }

        memory.Stage = (state.State, state.Direction, entered);
        KeyMoveTelemetry.RecordStage(group, KeyMoveStates.NameOf(state.State, state.Direction), state.Direction, HeldOf(state), state.Durable, entered is { } at ? time.GetUtcNow() - at : null);
        var dryRun = state.Direction == MoverPasses.Reverse ? MoverPasses.Reverse : MoverPasses.Forward;
        if (memory.TotalsDirection != dryRun)
        {
            memory.TotalsDirection = await ReadTotalsAsync(group, dryRun).ConfigureAwait(false) ? dryRun : null;
        }
    }

    // A new leader, or one that saw the direction change, has not run that dry run, so it reads the stored report's totals; false asks the next step to read again.
    private async Task<bool> ReadTotalsAsync(string group, string direction)
    {
        try
        {
            KeyMoveTelemetry.RecordKeysTotal(group, await services.Store.ReadDryRunTotalsAsync(group, direction).ConfigureAwait(false));

            return true;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return false;
        }
    }

    private void ForgetLeadership(string group)
    {
        KeyMoveTelemetry.ForgetLeader(group);
        if (_memory.TryGetValue(group, out var memory))
        {
            memory.Stage = null;
            memory.TotalsDirection = null;
            memory.LacksEvidence = null;
            memory.ReplicaWait = null;
        }
    }
}
