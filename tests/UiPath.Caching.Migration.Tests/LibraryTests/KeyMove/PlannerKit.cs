using System.Net;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// States, adverts and inputs for the step logic, with every gate green unless a test changes it.
internal static class PlannerKit
{
    public const string Group = "g1";

    public static readonly StageDriverOptions Defaults = new();

    public static readonly PrimaryMemory UnlimitedPrimary = new(new DnsEndPoint("primary", 6379), 10_000, 0);

    extension(StateRecord state)
    {
        public StateRecord Approved(string kind, string confirm = "ok")
        {
            var approval = new Approval(kind, state.Identity, string.Empty, "op", confirm);
            return state.With((StateFields.ApprovalPrefix + kind, approval.Encode()));
        }

        public StateRecord ApprovedDiscard(SetResidue residue)
        {
            var approval = new Approval(ApprovalKinds.DrainDiscard, state.Identity, residue.Digest, "op", "ok");
            return state.With((StateFields.ApprovalPrefix + ApprovalKinds.DrainDiscard, approval.Encode()));
        }

        public StateRecord With(params (string Field, string Value)[] fields)
        {
            var values = new Dictionary<string, string>(state.Values ?? new Dictionary<string, string>(), StringComparer.Ordinal);
            foreach (var (field, value) in fields)
            {
                values[field] = value;
            }

            return state with { Values = values, FieldNames = [.. values.Keys] };
        }
    }

    public static StateRecord State(
        string state = "S0",
        string direction = "fwd",
        long ep = 10,
        bool durable = true,
        int nPop = 0,
        string caches = "a",
        string prev = "S0:none:0:9:id9",
        string holdOp = "",
        string holdAuto = "",
        string claim = "",
        string swept = "",
        IReadOnlyDictionary<string, long>? residue = null,
        params (string Field, string Value)[] fields)
    {
        var values = fields.ToDictionary(f => f.Field, f => f.Value, StringComparer.Ordinal);
        return new StateRecord(state, direction, ep, "id" + ep, durable, nPop, prev, null, caches, StateRecord.HashOfCaches(caches), string.Empty, swept, claim, string.Empty, string.Empty, holdOp, holdAuto, residue, [.. values.Keys], values);
    }

    /// <summary>The advert as a build that knows no accepted refill and gives a hash no durable tier writes it.</summary>
    public static NodeAdvert Earlier(NodeAdvert advert) => advert with { Tokens = [.. advert.Tokens.Where(token => token != NodeAdvert.SendsRefillAndKeptHashWrites)] };

    public static NodeAdvert Advert(string node, int? fl = 3, bool km = true, bool cutover = true, bool kmg = true, string? ca = "a", StateRecord? acks = null, string? scope = null, int? snap = 0, int? pi = 0, long? rc = null, bool byp = false, string? group = null, bool binding = true, bool floor = true, bool readers = true, bool formatSettled = true, bool instanceClaim = true, bool listensBoth = true)
    {
        group ??= Group;
        var tokens = new List<string>();
        if (km)
        {
            tokens.Add(NodeAdvert.Km);
        }

        if (binding)
        {
            tokens.Add(NodeAdvert.Binding);
        }

        if (floor)
        {
            tokens.Add(NodeAdvert.ReleaseFloor);
        }

        if (instanceClaim)
        {
            tokens.Add(NodeAdvert.InstanceClaim);
        }

        if (listensBoth)
        {
            tokens.Add(NodeAdvert.InstanceListensBoth);
        }

        tokens.Add(NodeAdvert.SendsRefillAndKeptHashWrites);

        if (readers)
        {
            tokens.Add(NodeAdvert.InPlaceReaders(group));
        }

        if (formatSettled)
        {
            tokens.Add(NodeAdvert.FormatSettled(group));
        }

        if (cutover)
        {
            tokens.Add($"cut={group}");
        }

        if (kmg)
        {
            tokens.Add($"kmg={group}");
        }

        if (ca is not null)
        {
            tokens.Add($"ca={group}:{ca}");
        }

        if (fl is { } view)
        {
            tokens.Add(NodeAdvert.Flag(group, view));
        }

        tokens.Add(NodeAdvert.Identity(group, acks is null ? null : new AckedIdentity(acks.Ep, acks.Id, acks.State, acks.Direction)));
        AddStatusTokens(tokens, group, pi, rc, byp, scope, snap);
        return new NodeAdvert(node, TimeSpan.Zero, tokens);
    }

    public static IReadOnlyList<NodeAdvert> Fleet(StateRecord? acks = null, int? fl = 3, int count = 2) =>
        [.. Enumerable.Range(1, count).Select(n => Advert("n" + n, fl: fl, ca: acks is null ? "a" : string.Join(',', acks.CacheIds), acks: acks))];

    /// <summary>The input with <paramref name="token"/> added to the advert of <paramref name="node"/>.</summary>
    public static StepInput Advertising(StepInput input, string node, string token)
    {
        IReadOnlyList<NodeAdvert> nodes = [.. input.Fresh.Select(a => a.Node == node ? a with { Tokens = [.. a.Tokens, token] } : a)];
        return input with { Fresh = nodes, Advertised = nodes };
    }

    public static FlagVerdict Verdict(int? min = 3, int? lowered = null, int fresh = 2, bool missing = false, TimeSpan? confirmed = null) =>
        new(fresh, missing, min, lowered, confirmed ?? TimeSpan.Zero);

    public static StepInput Input(
        StateRecord state,
        IReadOnlyList<NodeAdvert>? fresh = null,
        FlagVerdict? flag = null,
        IGroupFacts? facts = null,
        TimeSpan? stable = null,
        TimeSpan? durZero = null,
        FakeGroupData? data = null,
        FakeMoverStatus? mover = null,
        PreflightResult? preflight = null,
        string? conflict = null,
        RetireVerdict? retire = null,
        Func<string, Task<SetResidue?>>? sets = null)
    {
        facts ??= new FakeGroupFacts();
        data ??= new FakeGroupData();
        mover ??= new FakeMoverStatus();
        var nodes = fresh ?? Fleet(state);
        return new StepInput(
            Group,
            state,
            nodes,
            nodes,
            flag ?? Verdict(),
            stable ?? TimeSpan.FromHours(3),
            DateTimeOffset.UnixEpoch.AddDays(30),
            durZero,
            conflict,
            null,
            TimeSpan.FromSeconds(60),
            facts,
            _ => Task.FromResult(preflight ?? new PreflightResult([], [UnlimitedPrimary])),
            async () =>
            {
                var found = await data.InspectStandardAsync(Group, CancellationToken.None);
                return (StandardCount?)new StandardCount(found.Owned, found.Blocked, found.Stopped, false, found.NoTtl, found.Names, found.TrackingExceeded);
            },
            () => mover.DrainAsync(Group, state, CancellationToken.None),
            () => mover.ResidueInventoryAsync(Group, state, CancellationToken.None),
            () => Task.FromResult(retire ?? RetireVerdict.Done),
            sets)
        {
            SourceAdvertised = nodes,
        };
    }

    // The off state with a recent dry run, so every start gate holds.
    public static StateRecord ReadyOff(params string[] approvals)
    {
        var state = State(fields: (StateFields.DryRun, new DryRunStamp(DateTimeOffset.UnixEpoch.AddDays(29), 1_000, "ok", "id10").Encode()));
        foreach (var kind in approvals)
        {
            state = state.Approved(kind);
        }

        return state;
    }

    private static void AddStatusTokens(List<string> tokens, string group, int? pi, long? rc, bool byp, string? scope, int? snap)
    {
        if (pi is { } units)
        {
            tokens.Add($"pi={group}:{units}");
        }

        if (rc is { } recycled)
        {
            tokens.Add($"rc={group}:{recycled}");
        }

        if (byp)
        {
            tokens.Add(NodeAdvert.Bypass);
        }

        if (scope is not null)
        {
            tokens.Add("ap=" + scope);
        }

        if (snap is { } seconds)
        {
            tokens.Add($"snap={seconds}");
        }
    }
}
