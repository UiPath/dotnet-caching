using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// What a fill that crossed a stage makes of the in-place value it finds: the answer of a read on the primary.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveFillWinnerTests(RedisFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    // With no origin a write stored N and its marker, the delete of L did not happen, and N has ended since.
    [Theory]
    [InlineData(true, "S3", "id", true, false)]
    [InlineData(true, "S3", "id", false, false)]
    [InlineData(true, "S3", "fg", true, false)]
    [InlineData(true, "S4", "id", true, false)]
    [InlineData(true, "S5", "id", true, false)]
    [InlineData(false, "S3", "id", true, false)]
    [InlineData(false, "S3", "id", false, false)]
    [InlineData(false, "S3", "fg", true, false)]
    [InlineData(false, "S4", "id", true, false)]
    [InlineData(false, "S5", "id", true, false)]
    [InlineData(true, "S3", "id", true, true)]
    [InlineData(false, "S3", "id", true, true)]
    public async Task A_fill_beside_an_L_that_a_marker_makes_obsolete_deletes_it_and_publishes(bool hash, string state, string binding, bool scripts, bool cluster)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin: true, cluster: cluster);
        await StartAsync(kit, hash, state, binding);
        await MarkAsync(kit, binding == "fg" ? "gen" : kit.Kit.Id);

        (await FillAsync(kit, hash)).Should().Be((WriteOutcome.Committed, false, null));

        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.Kit.MarkerAsync("k")).Should().BeNull();
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeTrue();
    }

    [Theory]
    [InlineData(true, "id")]
    [InlineData(true, "fg")]
    [InlineData(false, "id")]
    [InlineData(false, "fg")]
    public async Task A_fill_beside_an_L_whose_marker_is_of_an_earlier_move_returns_that_L(bool hash, string binding)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true);
        await StartAsync(kit, hash, "S3", binding);
        await MarkAsync(kit, "earlier");

        (await FillAsync(kit, hash)).Should().Be((WriteOutcome.NotSent, true, "older"));

        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeTrue();
    }

    // The obsolete L stays, so N must not be written before it, and nobody may hear its value.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_fill_that_cannot_delete_an_obsolete_L_names_no_winner(bool hash)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true);
        await StartAsync(kit, hash, "S3", "fg");
        await MarkAsync(kit, "gen");
        await kit.Db.HashSetAsync(kit.Kit.Control("k"), "id", "ahead");

        (await FillAsync(kit, hash)).Should().Be((WriteOutcome.NotSent, true, null));

        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeTrue();
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_fill_that_gets_no_answer_about_the_marker_names_no_winner(bool hash)
    {
        var failed = false;
        RedisKey control = default;
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true, interceptDb: db => InterceptingProxy.Wrap(db, (method, args) =>
        {
            if (method.Name != nameof(IDatabase.HashGetAsync) || !args.Contains(control))
            {
                return InterceptingProxy.Proceed;
            }

            failed = true;
            throw DatabaseHooks.Down();
        }));
        await StartAsync(kit, hash, "S3", "id");
        control = kit.Kit.Control("k");

        (await FillAsync(kit, hash)).Should().Be((WriteOutcome.NotSent, true, null));

        failed.Should().BeTrue();
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeTrue();
    }

    // The move turns back while the fill looks for its winner, before the marker is read or right after it: the marker is of the retiring generation then.
    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task A_fill_beside_an_L_that_a_marker_of_the_retiring_generation_makes_obsolete_names_no_winner(bool hash, bool before)
    {
        KeyMoveHashKit? started = null;
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true, interceptDb: db => InterceptingProxy.Wrap(db, (method, args) =>
        {
            if (before || started is not { } at || method.Name != nameof(IDatabase.HashGetAsync) || !args.Contains(at.Kit.Control("k")))
            {
                return InterceptingProxy.Proceed;
            }

            started = null;
            var answer = method.Invoke(db, args);
            ((Task)answer!).Wait(Ct);
            TurnBack(at);
            return answer;
        }));
        await StartAsync(kit, hash, "S4", "fg");
        await MarkAsync(kit, "gen");
        started = kit;
        kit.Kit.Schedule.Hook = (step, _) =>
        {
            if (before && step == SchedulePointStep.ReadDestinationOnMaster)
            {
                started = null;
                TurnBack(kit);
            }

            return Task.CompletedTask;
        };

        (await FillAsync(kit, hash)).Should().Be((WriteOutcome.NotSent, true, null));

        started.Should().BeNull();
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    // A record with no binding field binds to its identity, and a record may name any other field.
    [Theory]
    [InlineData("now", null, null, null, true)]
    [InlineData("gen", null, "gen", null, false)]
    [InlineData("gen", "fg", "gen", null, true)]
    [InlineData("now", "fg", "gen", null, false)]
    [InlineData("old", "fg", null, "old", true)]
    [InlineData("other", "zz", "gen", null, true)]
    [InlineData("gen", "zz", "gen", null, false)]
    public async Task A_marker_is_live_for_the_binding_and_for_the_retiring_generation_of_its_record(string marker, string? bindingField, string? forward, string? retiring, bool live)
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture);
        var control = kit.Control("k");
        (string Name, string? Value)[] record = [("id", "now"), ("bf", bindingField), ("fg", forward), ("rg", retiring), ("zz", "other"), (kit.Field("k"), $"{marker}|n0")];
        await kit.Db.HashSetAsync(control, [.. record.Where(f => f.Value is not null).Select(f => new HashEntry(f.Name, f.Value))]);

        ((string?)await kit.Scripts.LiveMarkerAsync(control, kit.Field("k"))).Should().Be(live ? $"{marker}|n0" : null);
    }

    // The waiting delete of the write runs, and its marker goes, right before the fill looks for the marker.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_fill_looks_for_the_marker_before_it_looks_at_L_again(bool hash)
    {
        KeyMoveHashKit? started = null;
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true, interceptDb: db => InterceptingProxy.Wrap(db, (method, args) =>
        {
            if (started is { } at && method.Name == nameof(IDatabase.HashGetAsync) && args.Contains(at.Kit.Control("k")))
            {
                started = null;
                at.Db.KeyDelete(at.L("k"));
                at.Db.HashDelete(at.Kit.Control("k"), at.Kit.Field("k"));
            }

            return InterceptingProxy.Proceed;
        }));
        await StartAsync(kit, hash, "S4");
        await MarkAsync(kit, kit.Kit.Id);
        started = kit;

        (await FillAsync(kit, hash)).Should().Be((WriteOutcome.Committed, false, null));

        started.Should().BeNull();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_fill_reads_the_marker_on_the_primary(bool hash)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true, interceptDb: db => InterceptingProxy.Wrap(db, (method, args) =>
            method.Name == nameof(IDatabase.HashGetAsync) && args.Contains(CommandFlags.PreferReplica) && args.OfType<RedisValue[]>().FirstOrDefault() is { } fields
                ? Task.FromResult(new RedisValue[fields.Length])
                : InterceptingProxy.Proceed));
        await StartAsync(kit, hash, "S4");
        await MarkAsync(kit, kit.Kit.Id);

        (await FillAsync(kit, hash)).Should().Be((WriteOutcome.Committed, false, null));

        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    // L gives no answer to the one look at it: the fill is refused, and N still says who won.
    [Theory]
    [InlineData(true, "newer")]
    [InlineData(true, null)]
    [InlineData(false, "newer")]
    [InlineData(false, null)]
    public async Task A_fill_that_gets_no_answer_about_L_returns_what_a_read_stops_at_in_N(bool hash, string? standard)
    {
        FreezableDatabase? connection = null;
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, interceptDb: db => FreezableDatabase.Over(db, out connection));
        await StartAsync(kit, hash, "S3");
        if (standard is not null)
        {
            await PutAsync(kit, hash, kit.N("k"), standard);
        }

        var looks = 0;
        kit.Kit.Schedule.Hook = (step, _) =>
        {
            connection!.Frozen = step == SchedulePointStep.ReadSource && ++looks == 1;
            return Task.CompletedTask;
        };

        (await FillAsync(kit, hash)).Should().Be((WriteOutcome.NotSent, true, standard));

        looks.Should().Be(1);
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().Be(standard is not null);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeTrue();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_fill_never_hides_an_L_that_gives_no_answer_at_the_second_look(bool hash)
    {
        FreezableDatabase? connection = null;
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, interceptDb: db => FreezableDatabase.Over(db, out connection));
        await StartAsync(kit, hash, "S4");
        var looks = 0;
        kit.Kit.Schedule.Hook = (step, _) =>
        {
            connection!.Frozen = step == SchedulePointStep.ReadSource && ++looks == 2;
            return Task.CompletedTask;
        };

        (await FillAsync(kit, hash)).Should().Be((WriteOutcome.NotSent, true, null));

        looks.Should().Be(2);
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    // The remove deletes L and then N, between the reads of the fill.
    [Theory]
    [InlineData(true, "S3", true)]
    [InlineData(true, "S4", true)]
    [InlineData(true, "S3", false)]
    [InlineData(false, "S3", true)]
    [InlineData(false, "S4", true)]
    [InlineData(false, "S3", false)]
    public async Task A_fill_never_returns_an_L_that_was_removed_between_its_reads(bool hash, string state, bool noOrigin)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: noOrigin);
        await StartAsync(kit, hash, state);
        await PutAsync(kit, hash, kit.N("k"), "newer");
        var removed = false;
        kit.Kit.Schedule.Hook = async (step, _) =>
        {
            if (step == SchedulePointStep.ReadDestinationOnMaster && !removed)
            {
                removed = true;
                (hash ? await kit.Client.RemoveAsync("k", Ct) : await kit.Kit.Client.RemoveAsync("k", Ct)).Outcome.Should().Be(WriteOutcome.Committed);
            }
        };

        (await FillAsync(kit, hash)).Should().Be((WriteOutcome.Committed, false, null));

        removed.Should().BeTrue();
    }

    // A read in copying stops at an N that is there, past its own expiry or not, and in done it reads N only, as in copied once no L is left for the cache.
    // A read of both sides goes on to L, and so does a node that has only the control record of done.
    [Theory]
    [InlineData(true, "S3", "fwd", "passed", "state", null)]
    [InlineData(true, "S4", "fwd", "passed", "state", "older")]
    [InlineData(true, "S4", "fwd", "passed", "no fallback", null)]
    [InlineData(true, "S4", "fwd", "nothing", "no fallback", null)]
    [InlineData(true, "S1", "rev", "passed", "state", "older")]
    [InlineData(true, "S5", "fwd", "passed", "state", null)]
    [InlineData(true, "S5", "fwd", "nothing", "state", null)]
    [InlineData(true, "S5", "fwd", "passed", "record", "older")]
    [InlineData(true, "S5", "fwd", "nothing", "record", "older")]
    [InlineData(false, "S3", "fwd", "passed", "state", null)]
    [InlineData(false, "S4", "fwd", "passed", "state", "older")]
    [InlineData(false, "S4", "fwd", "passed", "no fallback", null)]
    [InlineData(false, "S4", "fwd", "nothing", "no fallback", null)]
    [InlineData(false, "S1", "rev", "passed", "state", "older")]
    [InlineData(false, "S5", "fwd", "passed", "state", null)]
    [InlineData(false, "S5", "fwd", "nothing", "state", null)]
    [InlineData(false, "S5", "fwd", "passed", "record", "older")]
    [InlineData(false, "S5", "fwd", "nothing", "record", "older")]
    public async Task A_fill_returns_L_only_where_a_read_goes_on_to_it(bool hash, string state, string direction, string standard, string rules, string? winner)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await StartAsync(kit, hash, state, direction: direction);
        kit.Kit.Plane.Residue = rules != "no fallback";
        if (rules == "record")
        {
            kit.Kit.Plane.Rules = kit.Kit.Plane.Rules with { Reads = ReadRule.UnionStandardFirst };
        }

        if (standard == "passed")
        {
            await (hash ? kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["_version_"] = "5" }) : kit.Db.StringSetAsync(kit.N("k"), "exp:x"));
        }

        (await FillAsync(kit, hash)).Should().Be((WriteOutcome.NotSent, true, winner));

        var read = hash ? (await kit.Client.ReadAsync("k", null, Ct)).Fields?["a"]?.Name : (await kit.Kit.Client.ReadAsync("k", Ct)).Value?.Name;
        read.Should().Be(winner);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeTrue();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_fill_reads_the_winner_on_the_primary_and_not_on_a_replica_that_is_behind(bool hash)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, interceptDb: db => InterceptingProxy.Wrap(db, (method, args) =>
        {
            if (!args.Contains(CommandFlags.PreferReplica))
            {
                return InterceptingProxy.Proceed;
            }

            return method.Name switch
            {
                nameof(IDatabase.HashGetAllAsync) => Task.FromResult<HashEntry[]>([]),
                nameof(IDatabase.StringGetWithExpiryAsync) => Task.FromResult(new RedisValueWithExpiry(RedisValue.Null, null)),
                _ => InterceptingProxy.Proceed,
            };
        }));
        await StartAsync(kit, hash, "S3");
        await PutAsync(kit, hash, kit.N("k"), "newer");

        (await FillAsync(kit, hash)).Should().Be((WriteOutcome.NotSent, true, "newer"));
    }

    // The older value in L and N absent, with the binding that the records name.
    private static async Task StartAsync(KeyMoveHashKit kit, bool hash, string state, string binding = "id", string direction = "fwd")
    {
        kit.Kit.Fg = binding == "fg" ? "gen" : null;
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state, direction: direction);
        await PutAsync(kit, hash, kit.L("k"), "older");
    }

    // The record of N as the way back leaves it.
    private static void TurnBack(KeyMoveHashKit kit)
    {
        kit.Db.HashSet(kit.Kit.Control("k"), [new("id", "ahead"), new("rg", "gen")]);
        kit.Db.HashDelete(kit.Kit.Control("k"), "fg");
    }

    private static Task<bool> MarkAsync(KeyMoveHashKit kit, string binding) => kit.Db.HashSetAsync(kit.Kit.Control("k"), kit.Kit.Field("k"), $"{binding}|n0");

    private static Task PutAsync(KeyMoveHashKit kit, bool hash, string redisKey, string value) =>
        hash ? kit.SetAsync(redisKey, new Dictionary<string, string> { ["a"] = value }) : kit.Db.StringSetAsync(redisKey, value);

    private static async Task<(WriteOutcome Outcome, bool Lost, string? Winner)> FillAsync(KeyMoveHashKit kit, bool hash)
    {
        var deadline = kit.Kit.Clock.GetUtcNow().AddMinutes(5);
        if (hash)
        {
            var fields = new HashFillBox<Item>();
            var stored = await kit.Client.FillAsync("k", KeyMoveHashKit.Items(("a", "made")), new HashWriteOptions(HashCacheSetOption.KeyReplace, deadline), fields, Ct);
            return (stored.Outcome, fields.Lost, fields.Stored?["a"]?.Name);
        }

        var text = new FillBox<Item>();
        var filled = await kit.Kit.Client.FillAsync("k", new Item("made"), deadline, text, Ct);
        return (filled.Outcome, text.Lost, text.Stored?.Name);
    }
}
