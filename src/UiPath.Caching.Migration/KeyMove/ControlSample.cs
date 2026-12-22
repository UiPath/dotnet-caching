using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The identity and state one control record holds, and, for a sample, its slot, whether any record at its epoch is committed (<see cref="Durable"/>), and whether the records at that epoch disagree (<see cref="Conflicting"/>).</summary>
internal sealed record ControlSample(long Ep, string Id, string State, string Direction, bool Durable, int Slot = -1, bool Conflicting = false, int NPop = -1, bool SrcHome = false, bool SrcDurable = false, bool HasWitnessRepairIdentity = false, (long Ep, string Id)? Destination = null, bool DestinationConflicting = false)
{
    public static RedisValue[] Fields { get; } = [StateFields.Ep, StateFields.Id, StateFields.State, StateFields.Direction, StateFields.Durable, StateFields.RecordNPop, InstanceWitness.RepairIdentity];

    /// <summary>Null when the record does not exist; <paramref name="values"/> are the <see cref="Fields"/> in order, with the last two optional.</summary>
    public static ControlSample? Parse(RedisValue[] values)
    {
        if (values[0].IsNull || !long.TryParse(values[0].ToString(), NumberStyles.Integer, CultureInfo.CurrentCulture, out var ep))
        {
            return null;
        }

        var nPop = values.Length > 5 && int.TryParse(values[5].ToString(), NumberStyles.None, CultureInfo.InvariantCulture, out var stored) ? stored : -1;
        var repairPending = values.Length > 6 && !values[1].IsNull && values[6] == values[1];
        return new ControlSample(ep, values[1].ToString(), values[2].ToString(), values[3].ToString(), values[4] == "1", NPop: nPop, HasWitnessRepairIdentity: repairPending);
    }

    /// <summary>True when the destination's own record, which the merge kept as <see cref="Destination"/> whether it ranked below or level with the source's, shows a newer or conflicting identity than <paramref name="state"/>, or whose slots disagree among themselves (<see cref="DestinationConflicting"/>): the destination does not support a diagnosis that the state is older than the source's move.</summary>
    public bool DestinationContradicts(StateRecord state) =>
        Destination is { } held && (DestinationConflicting || held.Ep > state.Ep || (held.Ep == state.Ep && held.Id != state.Id));
}
