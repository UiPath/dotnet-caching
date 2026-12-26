using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.Support.SurfaceRules;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// A routed hash cache over the key move client: in each state of a short walk the router reads what the state before wrote, and every write lands where the state puts it.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveHashRouterTests(RedisFixture fixture)
{
    private const string Reverse = "rev";

    private static readonly TimeSpan Life = TimeSpan.FromMinutes(10);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_walk_through_S1_S3_and_S5_loses_no_field_and_every_write_lands_on_the_side_of_its_state()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        var clock = kit.Kit.Time.Manual;
        await using var node = HashTestNode.Create(clock, "kmh" + kit.Kit.Unique, library: kit.Client);
        var cache = node.Surface;
        await kit.Kit.PrepareAsync("k");

        await kit.Kit.SetStateAsync("S1", nPop: 0);
        (await cache.SetAsync("k", Items(("a", "1"), ("b", "2")), Life, Ct)).Should().BeTrue();
        (await cache.SetAsync("k", Items(("c", "3")), new HashCacheEntryOptions(TimeToLive: Life, SetOption: HashCacheSetOption.HashReplace), Ct)).Should().BeTrue();
        (await kit.FieldsAsync(kit.L("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["a"] = "1", ["b"] = "2", ["c"] = "3" });
        (await cache.GetAsync("k", Ct)).Keys.Should().BeEquivalentTo("a", "b", "c");
        (await cache.RefreshAsync("k", TimeSpan.FromHours(2), Ct)).Should().BeTrue();
        (await kit.Db.KeyTimeToLiveAsync(kit.L("k")))!.Value.Should().BeGreaterThan(TimeSpan.FromHours(1));

        await kit.Kit.SetStateAsync("S3");
        (await cache.GetAsync("k", Ct)).Keys.Should().BeEquivalentTo(["a", "b", "c"], "the read promotes the hash it finds in L");
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeTrue();
        (await cache.SetAsync("k", Items(("d", "4")), new HashCacheEntryOptions(TimeToLive: Life, SetOption: HashCacheSetOption.HashReplace), Ct)).Should().BeTrue();
        (await cache.RemoveFieldsAsync("k", ["a"], Ct)).Should().BeTrue();
        (await kit.FieldsAsync(kit.N("k"))).Keys.Should().BeEquivalentTo("b", "c", "d");
        (await cache.GetItemAsync("k", "d", Ct))!.Name.Should().Be("4");

        await kit.Kit.SetStateAsync("S5", swept: true);
        (await cache.GetAsync("k", Ct)).Keys.Should().BeEquivalentTo("b", "c", "d");
        (await cache.SetAsync("k", Items(("e", "5")), new HashCacheEntryOptions(TimeToLive: Life, SetOption: HashCacheSetOption.HashReplace), Ct)).Should().BeTrue();
        (await kit.FieldsAsync(kit.N("k"))).Keys.Should().BeEquivalentTo("b", "c", "d", "e");
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await cache.RemoveAsync("k", Ct)).Should().BeTrue();
        (await cache.GetAsync("k", Ct)).Should().BeEmpty();
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    [Fact]
    public async Task A_miss_fill_in_S3_stores_what_the_generator_made_in_N_and_a_fill_that_lost_returns_the_winner()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        var clock = kit.Kit.Time.Manual;
        await using var node = HashTestNode.Create(clock, "kmh" + kit.Kit.Unique, library: kit.Client);
        await kit.Kit.PrepareAsync("made", "raced");
        await kit.Kit.SetStateAsync("S3");

        var made = await node.Surface.GetOrAddAsync("made", _ => Task.FromResult<IDictionary<string, Item?>>(Items(("a", "1"))), Life, Ct);
        var raced = await node.Surface.GetOrAddAsync(
            "raced",
            async _ =>
            {
                await kit.SetAsync(kit.N("raced"), new Dictionary<string, string> { ["w"] = "win" });
                return (IDictionary<string, Item?>)Items(("mine", "x"));
            },
            Life,
            Ct);

        made.Keys.Should().BeEquivalentTo("a");
        (await kit.FieldsAsync(kit.N("made"))).Keys.Should().BeEquivalentTo("a");
        raced.Keys.Should().BeEquivalentTo("w");
        (await kit.FieldsAsync(kit.N("raced"))).Keys.Should().BeEquivalentTo("w");
    }

    // The whole read of a hash with one field that does not decode is a miss, but a read of its other fields is not, so the fill must not leave it behind N.
    [Theory]
    [InlineData("S3", "fwd", false, true)]
    [InlineData("S3", "fwd", false, false)]
    [InlineData("S4", "fwd", false, true)]
    [InlineData("S4", "fwd", false, false)]
    [InlineData("S1", Reverse, false, true)]
    [InlineData("S1", Reverse, false, false)]
    [InlineData("S3", "fwd", true, true)]
    [InlineData("S3", "fwd", true, false)]
    [InlineData("S4", "fwd", true, true)]
    public async Task A_fill_over_a_hash_that_can_be_read_only_in_part_leaves_no_older_field(string state, string direction, bool noOrigin, bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin);
        await using var node = HashTestNode.Create(kit.Kit.Time.Manual, "kmh" + kit.Kit.Unique, library: kit.Client);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state, direction: direction);
        await kit.SetAsync(kit.L("k"), new Dictionary<string, string> { ["a"] = "1", ["b"] = "junk:x" });

        var made = await node.Surface.GetOrAddAsync("k", _ => Task.FromResult<IDictionary<string, Item?>>(Items(("a", "2"))), Life, Ct);

        made["a"]!.Name.Should().Be("2");
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["a"] = "2" });
        await kit.Db.KeyDeleteAsync(kit.N("k"));
        (await kit.Client.ReadAsync("k", ["a"], Ct)).Kind.Should().Be(ReadOutcome.Absent);
    }

    [Theory]
    [InlineData("S3", "fwd", false, false)]
    [InlineData("S4", "fwd", false, false)]
    [InlineData("S1", Reverse, false, false)]
    [InlineData("S3", "fwd", true, false)]
    [InlineData("S4", "fwd", true, false)]
    [InlineData("S3", "fwd", false, true)]
    [InlineData("S4", "fwd", false, true)]
    [InlineData("S1", Reverse, false, true)]
    [InlineData("S3", "fwd", true, true)]
    [InlineData("S4", "fwd", true, true)]
    public async Task A_fill_after_a_miss_or_beside_an_L_of_another_type_sends_no_delete(string state, string direction, bool noOrigin, bool otherType)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: noOrigin);
        await using var node = HashTestNode.Create(kit.Kit.Time.Manual, "kmh" + kit.Kit.Unique, library: kit.Client);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state, direction: direction);
        if (otherType)
        {
            await kit.Db.StringSetAsync(kit.L("k"), "text");
        }

        await node.Surface.GetOrAddAsync("k", _ => Task.FromResult<IDictionary<string, Item?>>(Items(("a", "2"))), Life, Ct);

        kit.Kit.Schedule.Steps.SkipWhile(static step => step != SchedulePointStep.StageHash).Should().Equal(SchedulePointStep.StageHash, SchedulePointStep.Fill);
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["a"] = "2" });
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().Be(otherType);
    }

    // The fill loses to such an N, so it has nothing to put in the place of L.
    [Theory]
    [InlineData("S3", "fwd")]
    [InlineData("S4", "fwd")]
    [InlineData("S1", Reverse)]
    public async Task A_fill_after_a_hash_of_N_that_does_not_decode_keeps_L(string state, string direction)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await using var node = HashTestNode.Create(kit.Kit.Time.Manual, "kmh" + kit.Kit.Unique, library: kit.Client);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state, direction: direction);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["a"] = "junk:x" });
        await kit.SetAsync(kit.L("k"), new Dictionary<string, string> { ["a"] = "1" });

        await node.Surface.GetOrAddAsync("k", _ => Task.FromResult<IDictionary<string, Item?>>(Items(("a", "2"))), Life, Ct);

        kit.Kit.Schedule.Steps.Should().Contain(SchedulePointStep.Fill).And.NotContain(SchedulePointStep.SourceDelete).And.NotContain(SchedulePointStep.Bump);
        (await kit.FieldsAsync(kit.L("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["a"] = "1" });
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["a"] = "junk:x" });
    }

    [Fact]
    public async Task A_write_with_metadata_is_refused_where_the_in_place_format_has_no_field_for_it_and_the_hash_is_not_touched()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        var clock = kit.Kit.Time.Manual;
        await using var node = HashTestNode.Create(clock, "kmh" + kit.Kit.Unique, library: kit.Client);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S1", nPop: 0);

        using var meters = new MeterCollector(kit.Kit.Cid);

        var written = await node.Surface.SetAsync("k", Items(("a", "1")), new HashCacheEntryOptions(Metadata: new Dictionary<string, string?> { ["m"] = "x" }), Ct);

        written.Should().BeFalse();
        meters.Count(RouterTelemetry.KeyMoveMemberRefused, "reason", RouterTelemetry.RefusedHashMetadata).Should().Be(1);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        node.Source.Writes.Should().Be(0);
    }

    // A refresh that names no life takes the default of the registration, and with none it removes the life; the key move client takes a life only as a date, so the router never hands it neither.
    [Theory]
    [InlineData("S1", true)]
    [InlineData("S1", false)]
    [InlineData("S2", true)]
    [InlineData("S3", true)]
    [InlineData("S3", false)]
    [InlineData("S4", true)]
    [InlineData("S4", false)]
    [InlineData("S5", true)]
    [InlineData("S5", false)]
    public async Task A_refresh_in_every_state_takes_the_default_life_the_explicit_one_or_none(string state, bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts);
        var clock = kit.Kit.Time.Manual;
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state, nPop: state is "S1" or "S2" ? 0 : 1, swept: state == "S5");
        var side = state is "S1" or "S2" ? kit.L("k") : kit.N("k");
        await using var none = HashTestNode.Create(clock, "kmh" + kit.Kit.Unique, library: kit.Client);
        await using var configured = HashTestNode.Create(clock, "kmc" + kit.Kit.Unique, library: kit.Client, defaultExpiry: TimeSpan.FromHours(2));
        await kit.SetAsync(side, new Dictionary<string, string> { ["a"] = "1" }, TimeSpan.FromMinutes(1));

        (await none.Surface.RefreshAsync("k", Ct)).Should().BeTrue("no default life and no life given");
        var endless = await kit.Db.KeyTimeToLiveAsync(side);
        (endless is null || endless > TimeSpan.FromDays(365)).Should().BeTrue("no life is a life of no end, not the minute it had");
        (await none.Surface.RefreshAsync("k", new HashCacheEntryOptions(), Ct)).Should().BeTrue("an options refresh that names neither life nor metadata");
        (await configured.Surface.RefreshAsync("k", Ct)).Should().BeTrue();
        (await kit.Db.KeyTimeToLiveAsync(side))!.Value.Should().BeCloseTo(TimeSpan.FromHours(2), TimeSpan.FromMinutes(1));
        (await none.Surface.RefreshAsync("k", TimeSpan.FromHours(3), Ct)).Should().BeTrue();
        (await kit.Db.KeyTimeToLiveAsync(side))!.Value.Should().BeCloseTo(TimeSpan.FromHours(3), TimeSpan.FromMinutes(1));
        (await configured.Surface.RefreshAsync("k", clock.ToDateTimeOffset(TimeSpan.FromHours(4)), Ct)).Should().BeTrue();
        (await kit.Db.KeyTimeToLiveAsync(side))!.Value.Should().BeCloseTo(TimeSpan.FromHours(4), TimeSpan.FromMinutes(1));
    }

    [Theory]
    [MemberData(nameof(KeyMoveRouterTests.SurfaceStages), MemberType = typeof(KeyMoveRouterTests))]
    public async Task Every_IHashCache_member_answers_without_an_exception_in_every_stage_of_a_move(string state, string direction, bool swept, bool noOrigin)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: noOrigin);
        var clock = kit.Kit.Time.Manual;
        await using var node = HashTestNode.Create(clock, "kmh" + kit.Kit.Unique, library: kit.Client);
        await kit.Kit.PrepareAsync(SurfaceRun.Keys(HashMemberCalls.Table.Count));
        await kit.Kit.SetStateAsync(state, nPop: state is KeyMoveStates.Copying or KeyMoveStates.Copied or KeyMoveStates.Done ? 1 : 0, swept, direction);

        var answers = await SurfaceRun.AnswersAsync(HashMemberCalls.Table, node.Surface, clock.GetUtcNow(), Ct);

        answers.Split(' ').Should().Equal(SurfaceAnswers(state, direction, noOrigin).Split(' '));
    }

    private static Dictionary<string, Item?> Items(params (string Field, string? Value)[] fields) => KeyMoveHashKit.Items(fields);

    // What every member answers on a hash nothing holds. Off and Done hand a refresh without options to the plain client, a stub here that takes every write.
    // Writes are closed in the switch and in the returning of a cache with no origin, and in a reverse switch of any cache.
    private static string SurfaceAnswers(string state, string direction, bool noOrigin)
    {
        var closed = state == KeyMoveStates.Switching ? direction == Reverse || noOrigin : direction == Reverse && noOrigin && state == KeyMoveStates.Preparing;
        var write = SurfaceResults.Of(!closed);
        var refresh = state switch
        {
            KeyMoveStates.Off => SurfaceResults.True,
            KeyMoveStates.Done => $"{SurfaceResults.False}|{SurfaceResults.True}",
            _ => SurfaceResults.False,
        };
        return string.Join(
            ' ',
            "ContainsAsync=false",
            "ExpireTimeAsync=miss",
            "GetAsync=miss",
            "GetCacheEntryAsync=miss",
            "GetItemAsync=miss",
            "GetMetadataAsync=miss",
            "GetOrAddAsync=made",
            "Name=name",
            $"RefreshAsync={refresh}",
            $"RemoveAsync={write}",
            $"SetAsync={write}",
            "SetMetadataAsync=refused",
            "TimeToLiveAsync=miss");
    }
}
