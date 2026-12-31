using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class MoveScripts
{
    internal const long ExitPublicationRefused = -13;

    // The two exit arguments come last and are removed, so the gate and the mutation that follow see the usual arguments.
    private const string ExitPublicationCheck = InstanceHold.OperatorHoldStops + $$"""
        -- exit publication
        if #KEYS > 2 then
          local fenced, source_ep = ARGV[#ARGV - 1], ARGV[#ARGV]
          ARGV[#ARGV] = nil
          ARGV[#ARGV] = nil
          if state[4] ~= ARGV[9] or state[5] ~= ARGV[10] then
            local ctl = redis.call('HMGET', KEYS[3], 'id', 'ep', 'dur', '{{ExitFenceEpochField}}', '{{ExitFenceGenerationField}}')
            local from = (ARGV[6] == '{{KeyMoveStates.Done}}' and 'fwd') or (ARGV[6] == '{{KeyMoveStates.Off}}' and 'rev') or ''
            local ep = tonumber(ARGV[3])
            local holds = redis.call('HMGET', KEYS[1], '{{StateFields.HoldOp}}', '{{StateFields.HoldAuto}}')
            if operator_hold_stops(holds[1], from == 'rev') or (holds[2] and holds[2] ~= '') then return -13 end
            if state[1] ~= '{{KeyMoveStates.Copied}}' or state[2] ~= from or state[6] ~= '1' or state[5] ~= ARGV[4] or
              tonumber(state[4]) ~= ep or tonumber(ARGV[9]) ~= ep + 1 or ctl[1] ~= ARGV[4] or tonumber(ctl[2]) ~= ep or
              ctl[3] ~= '1' or tonumber(ctl[4]) ~= ep + 1 or ctl[5] ~= fenced or tonumber(source_ep) ~= ep then return -13 end
          end
        end
        """ + "\n";

    /// <summary>The exit TRANSIT: it publishes the target with its settle record only over the fenced Dst control and both receipts.</summary>
    internal static RecordOp ExitTransitOp(RedisKey state, RedisKey control, StateExpectation expected, StateTarget target, LeaseFence fence, ExitPublication exit, InstanceGateWrite? gate = null)
    {
        var (args, _, _) = TransitArguments(expected, target, fence);
        RedisKey[] keys = [state, fence.Key, control];
        RedisValue[] arguments = [.. GateArguments(args, gate, keys.Length), exit.Destination.FencedGeneration, exit.Source.Ep];
        var script = gate is null ? BoundTransitScript : GatedTransitScript;
        return new RecordOp(
            state,
            new ScriptCall(script, GateKeys(keys, gate), arguments),
            _ => new ConditionPlan(ExitPublicationRefused, [], null),
            held => Field(held, StateFields.Ep) == target.Ep.ToString(CultureInfo.InvariantCulture) && Field(held, StateFields.Id) == target.Id &&
                (Field(held, StateFields.Durable) == "1" || Field(held, StateFields.Prev) == target.Prev),
            fence,
            Deadline: gate?.Deadline ?? 0);
    }

    private static ConditionPlan RefuseWhileSettling(ConditionPlan plan, RedisKey state, HashEntry[] held, string id)
    {
        if (plan.Writes is null)
        {
            return plan;
        }

        var confirmed = Field(held, StateFields.ExitSettleConfirmed);
        if (Field(held, StateFields.ExitSettle) == id ||
            IsUnprovenExit(Field(held, StateFields.State), Field(held, StateFields.Direction), Field(held, StateFields.Prev), confirmed, Field(held, StateFields.ExitSettleKept), id))
        {
            return new ConditionPlan(ExpectationFailed, [], null);
        }

        var bound = confirmed.Length == 0 ? Condition.HashNotExists(state, StateFields.ExitSettleConfirmed) : Condition.HashEqual(state, StateFields.ExitSettleConfirmed, confirmed);
        return plan with { Conditions = [.. plan.Conditions, Condition.HashNotEqual(state, StateFields.ExitSettle, id), bound] };
    }
}
