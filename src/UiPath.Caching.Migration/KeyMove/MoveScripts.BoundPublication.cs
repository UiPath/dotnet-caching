using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class MoveScripts
{
    internal const int DurableGenerationArgument = 4;

    private const string BoundDurableScript = BoundPublicationCheck + BoundGeneration + BoundLease + DurableMutation;

    private const string BoundPublicationCheck = """
        -- bound publication
        local pending = redis.call('HMGET', KEYS[1], 'id', 'ep', 'st', 'dir', 'nPop', 'cmt', 'wr:fresh')
        if pending[1] ~= ARGV[1] or pending[2] ~= ARGV[8] or pending[3] ~= ARGV[9] or pending[4] ~= ARGV[10] or pending[5] ~= ARGV[11] or
            pending[6] ~= ARGV[1] or (ARGV[12] == '1' and pending[7] ~= ARGV[1]) then return 0 end
        local control = redis.call('HMGET', KEYS[2], 'id', 'ep', 'dur', 'st', 'dir', 'np')
        if control[1] ~= ARGV[1] or control[2] ~= ARGV[8] or control[3] ~= '1' or
            control[4] ~= ARGV[9] or control[5] ~= ARGV[10] or control[6] ~= ARGV[11] then return 0 end
        """ + "\n";

    // A Dst with several masters reports one generation per master, so the primary that runs the script must be one of them.
    private const string BoundGeneration = """
        local info = redis.call('INFO')
        local run = string.match(info, '[\r\n]run_id:([^\r\n]+)')
        local repl = string.match(info, '[\r\n]master_replid:([^\r\n]+)')
        if string.match(info, '[\r\n]role:([^\r\n]+)') ~= 'master' or not run or not repl or
            not string.find(ARGV[5], '|' .. run .. ':' .. repl .. '|', 1, true) then return -10 end
        """ + "\n";

    // The control key comes last and is removed, so the lease check that follows sees the usual keys.
    private const string BoundControlCheck = """
        -- bound control
        local bound = KEYS[#KEYS]
        KEYS[#KEYS] = nil
        local held = redis.call('HMGET', KEYS[1], 'id', 'ep', 'st', 'dir', 'nPop', 'cmt')
        if held[1] ~= ARGV[1] or held[2] ~= ARGV[8] or held[3] ~= ARGV[9] or held[4] ~= ARGV[10] or held[5] ~= ARGV[11] or
            held[6] ~= ARGV[1] then return 0 end
        local live = redis.call('HMGET', bound, 'id', 'ep', 'dur', 'st', 'dir', 'np')
        if live[1] ~= ARGV[1] or live[2] ~= ARGV[8] or live[3] ~= '1' or
            live[4] ~= ARGV[9] or live[5] ~= ARGV[10] or live[6] ~= ARGV[11] then return 0 end
        """ + "\n";

    private const string BoundDurableControlScript = BoundControlCheck + DurableScript;

    private const string BoundGatedDurableControlScript = GatePrologue + BoundControlCheck + GatedDurableBody;

    private const string BoundLease = """
        if #KEYS > 2 and redis.call('GET', KEYS[3]) ~= ARGV[3] then return -7 end
        """ + "\n";

    internal static RecordOp BoundDurableOp(BoundPublication publication) => new(
        publication.State,
        new ScriptCall(
            BoundDurableScript,
            publication.Fence is { } fence ? [publication.State, publication.Control, fence.Key] : [publication.State, publication.Control],
            [
                .. DurableArguments(publication.Id, publication.Release, publication.Fence, stage: false, publication.Generation.ControlProof(), string.Empty, deadline: 0),
                publication.Epoch, publication.Stage, publication.Direction, publication.NPop, publication.Fresh ? "1" : "0",
            ],
            MarkedBoundDurable),
        _ => new ConditionPlan(DurableGenerationUnverified, [], null),
        held => Field(held, StateFields.Id) == publication.Id && Field(held, StateFields.Durable) == "1" &&
            (publication.Release.Length == 0 || Field(held, StateFields.Release) == publication.Release),
        publication.Fence);

    internal static bool MatchesBoundControl(BoundPublication publication, HashEntry[] held) =>
        Field(held, StateFields.Id) == publication.Id && Field(held, StateFields.Ep) == publication.Epoch.ToString(CultureInfo.InvariantCulture) &&
        Field(held, StateFields.Durable) == "1" && Field(held, StateFields.State) == publication.Stage &&
        Field(held, StateFields.Direction) == publication.Direction &&
        Field(held, StateFields.RecordNPop) == publication.NPop.ToString(CultureInfo.InvariantCulture);

    internal static RedisValue[] BoundControlArguments(BoundControl control) =>
        [control.Epoch, control.Stage, control.Direction, control.NPop];

    internal static Condition[]? BoundControlConditions(RedisKey state, HashEntry[] held, string id, BoundControl control)
    {
        var epoch = control.Epoch.ToString(CultureInfo.InvariantCulture);
        var population = control.NPop.ToString(CultureInfo.InvariantCulture);
        if (Field(held, StateFields.Ep) != epoch || Field(held, StateFields.State) != control.Stage || Field(held, StateFields.Direction) != control.Direction ||
            Field(held, StateFields.NPop) != population || Field(held, StateFields.CommitBegun) != id)
        {
            return null;
        }

        return
        [
            Condition.HashEqual(state, StateFields.CommitBegun, id),
            Condition.HashEqual(control.Key, StateFields.Id, id),
            Condition.HashEqual(control.Key, StateFields.Ep, epoch),
            Condition.HashEqual(control.Key, StateFields.Durable, "1"),
            Condition.HashEqual(control.Key, StateFields.State, control.Stage),
            Condition.HashEqual(control.Key, StateFields.Direction, control.Direction),
            Condition.HashEqual(control.Key, StateFields.RecordNPop, population),
        ];
    }

    internal static bool MatchesBoundState(BoundPublication publication, HashEntry[] held) =>
        Field(held, StateFields.Id) == publication.Id && Field(held, StateFields.Ep) == publication.Epoch.ToString(CultureInfo.InvariantCulture) &&
        Field(held, StateFields.State) == publication.Stage && Field(held, StateFields.Direction) == publication.Direction &&
        Field(held, StateFields.NPop) == publication.NPop.ToString(CultureInfo.InvariantCulture) &&
        Field(held, StateFields.CommitBegun) == publication.Id && (!publication.Fresh || Field(held, StateFields.FreshInstance) == publication.Id) &&
        Field(held, StateFields.WitnessQuarantine) != publication.Id && Field(held, StateFields.ExitSettle) != publication.Id;

    internal static (HashEntry[] Set, RedisValue[] Clear) BoundDurableChanges(BoundPublication publication, HashEntry[] held)
    {
        var entries = new List<HashEntry>
        {
            new(StateFields.Durable, "1"),
            new(StateFields.Prev, StateRecord.FormatPrev(publication.Stage, publication.Direction, publication.NPop, publication.Epoch, publication.Id)),
        };
        if (publication.Release.Length > 0)
        {
            entries.Add(new HashEntry(StateFields.Release, publication.Release));
        }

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
