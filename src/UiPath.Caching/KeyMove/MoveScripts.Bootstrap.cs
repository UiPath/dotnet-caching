using System.Globalization;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class MoveScripts
{
    internal const int DurableGenerationArgument = 4;

    private const string BootstrapDurableScript = """
        -- bootstrap publication
        local pending = redis.call('HMGET', KEYS[1], 'id', 'ep', 'st', 'dir', 'nPop', 'cmt', 'wr:fresh')
        if pending[1] ~= ARGV[1] or pending[2] ~= ARGV[8] or pending[3] ~= 'S0' or pending[4] ~= 'none' or pending[5] ~= '0' or
            pending[6] ~= ARGV[1] or pending[7] ~= ARGV[1] then return 0 end
        local control = redis.call('HMGET', KEYS[3], 'id', 'ep', 'dur', 'st', 'dir', 'np')
        if control[1] ~= ARGV[1] or control[2] ~= ARGV[8] or control[3] ~= '1' or
            control[4] ~= 'S0' or control[5] ~= 'none' or control[6] ~= '0' then return 0 end
        """ + "\n" + DurableScript;

    internal static RecordOp BootstrapDurableOp(BootstrapPublication publication) => new(
        publication.State,
        transaction => transaction.ScriptEvaluateAsync(
            BootstrapDurableScript,
            [publication.State, publication.Fence.Key, publication.Control],
            [.. DurableArguments(publication.Id, string.Empty, publication.Fence, stage: false, publication.Generation.RunId, publication.Generation.ReplicationId, deadline: 0), publication.Epoch],
            Master),
        _ => new ConditionPlan(DurableGenerationUnverified, [], null),
        held => Field(held, StateFields.Id) == publication.Id && Field(held, StateFields.Durable) == "1",
        publication.Fence);

    internal static bool MatchesBootstrapControl(BootstrapPublication publication, HashEntry[] held) =>
        Field(held, StateFields.Id) == publication.Id && Field(held, StateFields.Ep) == publication.Epoch.ToString(CultureInfo.InvariantCulture) &&
        Field(held, StateFields.Durable) == "1" && Field(held, StateFields.State) == KeyMoveStates.Off &&
        Field(held, StateFields.Direction) == "none" && Field(held, StateFields.RecordNPop) == "0";

    internal static bool MatchesBootstrapState(BootstrapPublication publication, HashEntry[] held) =>
        Field(held, StateFields.Id) == publication.Id && Field(held, StateFields.Ep) == publication.Epoch.ToString(CultureInfo.InvariantCulture) &&
        Field(held, StateFields.State) == KeyMoveStates.Off && Field(held, StateFields.Direction) == "none" && Field(held, StateFields.NPop) == "0" &&
        Field(held, StateFields.CommitBegun) == publication.Id && Field(held, StateFields.FreshInstance) == publication.Id &&
        Field(held, StateFields.WitnessQuarantine) != publication.Id;

    internal static (HashEntry[] Set, RedisValue[] Clear) BootstrapDurableChanges(BootstrapPublication publication, HashEntry[] held)
    {
        var entries = new List<HashEntry> { new(StateFields.Durable, "1"), new(StateFields.Prev, StateRecord.FormatPrev(KeyMoveStates.Off, "none", 0, publication.Epoch, publication.Id)) };
        var clear = new List<RedisValue>(6) { StateFields.RecoveryAdmission, StateFields.RecoveryAdmissionId, StateFields.RecoverySourceAdmission, StateFields.RecoveryDestinationAdmission };
        foreach (var (field, previous) in new[] { (StateFields.Fg, StateFields.PrevFg), (StateFields.Rg, StateFields.PrevRg) })
        {
            if (Has(held, field))
            {
                entries.Add(new HashEntry(previous, Field(held, field)));
            }
            else
            {
                clear.Add(previous);
            }
        }

        return ([.. entries], [.. clear]);
    }
}
