namespace UiPath.Caching.KeyMove;

internal sealed partial class InstanceWitness
{
    internal const string EntryCheckpoint = "wr:entry";

    internal static bool IsTwoCopyStage(string state, string direction) =>
        state is KeyMoveStates.Copying or KeyMoveStates.Copied ||
        direction == "rev" && state is KeyMoveStates.Preparing or KeyMoveStates.Switching;

    internal static bool IsCheckpointEntry(string state, string direction, string previous) =>
        previous.Split(':') is [var prior, var priorDirection, ..] && IsCheckpointEntry(state, direction, prior, priorDirection);

    internal static bool IsCheckpointEntry(string state, string direction, string prior, string priorDirection) =>
        priorDirection != "rev" &&
        ((state, direction) is (KeyMoveStates.Copying, "fwd") && prior is KeyMoveStates.Preparing or KeyMoveStates.Switching ||
         (state, direction) is (KeyMoveStates.Preparing, "rev") && prior is KeyMoveStates.Copying or KeyMoveStates.Copied);

    internal static bool NeedsCheckpoint(StateRecord state) => HasEntryObligation(state);

    private static bool HasEntryObligation(StateRecord state) =>
        IsTwoCopyStage(state.State, state.Direction) && state.Field(EntryCheckpoint) != "none:" + state.Id;
}
