namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Which holds stop the steps of an instance move. Forward, each hold does. On the way back an operator's hold stops nothing, except the two the library sets itself to protect data; an automatic hold still stops.</summary>
internal static class InstanceHold
{
    // The operator's part of the same rule, for the exit scripts.
    internal const string OperatorHoldStops = $$"""
        local function operator_hold_stops(hold, reverse)
          if not hold or hold == '' then return false end
          return not reverse or hold == '{{StateRecovery.QuarantineHold}}' or hold == '{{RouterMoveClaim.ConflictReason}}'
        end
        """ + "\n";

    public static bool Stops(StateRecord state) => Stops(state.HoldOp, state.HoldAuto, state.Direction == MoverPasses.Reverse);

    public static bool Stops(string operatorHold, string automaticHold, bool reverse) =>
        automaticHold.Length > 0 || (reverse ? operatorHold is StateRecovery.QuarantineHold or RouterMoveClaim.ConflictReason : operatorHold.Length > 0);
}
