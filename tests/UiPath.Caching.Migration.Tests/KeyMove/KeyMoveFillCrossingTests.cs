using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The origin can answer slowly: the read that missed was in a stage that still wrote L, and the fill lands in a later one, beside a newer L.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveFillCrossingTests(RedisFixture fixture)
{
    private static readonly Dictionary<string, string> Newer = new() { ["a"] = "3" };

    public static TheoryData<string, string, string, bool, bool> Crossings
    {
        get
        {
            var rows = new TheoryData<string, string, string, bool, bool>();
            foreach (var read in new[] { KeyMoveStates.Off, KeyMoveStates.Preparing, KeyMoveStates.Switching })
            {
                foreach (var scripts in new[] { true, false })
                {
                    rows.Add(read, KeyMoveStates.Copying, "fwd", false, scripts);
                    rows.Add(read, KeyMoveStates.Copied, "fwd", false, scripts);
                    rows.Add(read, KeyMoveStates.Done, "fwd", false, scripts);
                    rows.Add(read, KeyMoveStates.Preparing, "rev", false, scripts);
                }

                rows.Add(read, KeyMoveStates.Copying, "fwd", true, true);
                rows.Add(read, KeyMoveStates.Copied, "fwd", true, true);
            }

            return rows;
        }
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [MemberData(nameof(Crossings))]
    public async Task A_string_fill_loses_to_an_L_written_after_its_read(string read, string land, string direction, bool noOrigin, bool scripts)
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture, scripts, noOrigin);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(read);
        var box = new FillBox<Item> { ReadIn = kit.Client.QuietRun };
        await kit.Db.StringSetAsync(kit.L("k"), "newer");
        await kit.SetStateAsync(land, direction: direction);

        (await FillAsync(kit, box)).Outcome.Should().Be(WriteOutcome.NotSent);

        box.Lost.Should().BeTrue();
        (box.Stored?.Name).Should().Be(land == KeyMoveStates.Done ? null : "newer", "a read in done does not go on to L");
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.GetAsync(kit.L("k"))).Should().Be("newer");
    }

    [Theory]
    [MemberData(nameof(Crossings))]
    public async Task A_hash_fill_loses_to_an_L_written_after_its_read(string read, string land, string direction, bool noOrigin, bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(read);
        var box = new HashFillBox<Item> { ReadIn = kit.Client.QuietRun, ObservedUnreadable = true };
        await kit.SetAsync(kit.L("k"), Newer);
        await kit.Kit.SetStateAsync(land, direction: direction);

        (await FillAsync(kit, box)).Outcome.Should().Be(WriteOutcome.NotSent);

        box.Lost.Should().BeTrue();
        (box.Stored?["a"]?.Name).Should().Be(land == KeyMoveStates.Done ? null : "3", "a read in done does not go on to L");
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.FieldsAsync(kit.L("k"))).Should().BeEquivalentTo(Newer);
        kit.Kit.Schedule.Steps.Should().Equal(SchedulePointStep.ReadSource, SchedulePointStep.ReadDestinationOnMaster, SchedulePointStep.ReadSource);
    }

    // With no origin N is written before L is deleted, so L can hold the older value of the two.
    [Theory]
    [InlineData("fill", "S3", false)]
    [InlineData("fill", "S3", true)]
    [InlineData("fill", "S4", true)]
    [InlineData("try", "S3", false)]
    [InlineData("try", "S3", true)]
    [InlineData("try", "S4", true)]
    [InlineData("hash", "S3", false)]
    [InlineData("hash", "S3", true)]
    [InlineData("hash", "S4", true)]
    public async Task A_fill_beside_an_L_that_a_write_has_still_to_delete_returns_the_value_of_that_write(string way, string state, bool refused)
    {
        FreezableDatabase? connection = null;
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true, interceptDb: db => FreezableDatabase.Over(db, out connection));
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state);
        await PutAsync(kit, way == "hash", kit.L("k"), "older");
        var asked = false;
        var told = default((WriteOutcome Outcome, string? Value));
        kit.Kit.Schedule.Hook = async (step, _) =>
        {
            if (step != SchedulePointStep.SourceDelete || asked)
            {
                return;
            }

            asked = true;
            connection!.Frozen = refused;
            if (!refused)
            {
                told = await LoseAsync(kit, way);
            }
        };

        await WriteAsync(kit, way == "hash");
        if (refused)
        {
            connection!.Frozen = false;
            told = await LoseAsync(kit, way);
        }

        asked.Should().BeTrue();
        told.Should().Be((WriteOutcome.NotSent, "newer"));
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().Be(refused);
    }

    // The fill names what a read of both sides returns.
    [Theory]
    [InlineData("nothing", "older", false, false)]
    [InlineData("exp:x", null, false, false)]
    [InlineData("newer", "newer", false, false)]
    [InlineData("null:", null, true, false)]
    [InlineData("junk:x", null, false, true)]
    public async Task A_string_fill_that_finds_L_loses_to_what_a_read_stops_at(string standard, string? stored, bool cachedNull, bool unreadable)
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture, standard: new ItemCodec("null:"u8.ToArray()));
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3");
        await kit.Db.StringSetAsync(kit.L("k"), "older");
        if (standard != "nothing")
        {
            await kit.Db.StringSetAsync(kit.N("k"), standard);
        }

        var box = new FillBox<Item>();
        (await FillAsync(kit, box)).Outcome.Should().Be(WriteOutcome.NotSent);

        (box.Lost, box.Stored?.Name, box.CachedNull, box.Unreadable).Should().Be((true, stored, cachedNull, unreadable));
        SchedulePointStep[] steps = [SchedulePointStep.ReadSource, SchedulePointStep.ReadDestinationOnMaster];
        kit.Schedule.Steps.Should().Equal(standard is "nothing" or "exp:x" ? [.. steps, SchedulePointStep.ReadSource] : steps);
    }

    [Theory]
    [InlineData("nothing", "older", false, false)]
    [InlineData("system", "older", false, false)]
    [InlineData("newer", "newer", false, false)]
    [InlineData("empty", null, true, false)]
    [InlineData("junk:x", null, false, true)]
    public async Task A_hash_fill_that_finds_L_loses_to_what_a_read_stops_at(string standard, string? stored, bool cachedEmpty, bool unreadable)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, standardNulls: standard == "empty");
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S4");
        await PutAsync(kit, hash: true, kit.L("k"), "older");
        if (standard != "nothing")
        {
            await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { [standard is "system" or "empty" ? "_version_" : "a"] = standard is "system" or "empty" ? "5" : standard });
        }

        var expected = await kit.Client.ReadAsync("k", null, Ct);
        kit.Kit.Schedule.Reset();
        var box = new HashFillBox<Item>();
        (await FillAsync(kit, box)).Outcome.Should().Be(WriteOutcome.NotSent);

        (box.Lost, box.Stored?["a"]?.Name, box.CachedEmpty, box.Unreadable).Should().Be((true, stored, cachedEmpty, unreadable));
        (expected.Fields?["a"]?.Name).Should().Be(stored);
    }

    // Nobody hears who won, so nothing is read for it.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_fill_that_returns_no_winner_does_not_ask_for_N(bool hash)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        await PutAsync(kit, hash, kit.L("k"), "older");

        var filled = hash ? await FillAsync(kit, null) : await FillAsync(kit.Kit, null);

        filled.Outcome.Should().Be(WriteOutcome.NotSent);
        kit.Kit.Schedule.Steps.Should().Equal(SchedulePointStep.ReadSource);
    }

    // N is written before L goes, so a fill that found L finds N after it.
    [Theory]
    [InlineData(true, nameof(SchedulePointStep.ReadSource), true)]
    [InlineData(false, nameof(SchedulePointStep.ReadSource), true)]
    [InlineData(true, nameof(SchedulePointStep.ReadSource), false)]
    [InlineData(false, nameof(SchedulePointStep.ReadSource), false)]
    [InlineData(true, nameof(SchedulePointStep.ReadDestinationOnMaster), true)]
    [InlineData(false, nameof(SchedulePointStep.ReadDestinationOnMaster), true)]
    public async Task A_fill_finds_the_value_that_is_written_to_N_between_its_reads(bool hash, string at, bool deleted)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        await PutAsync(kit, hash, kit.L("k"), "older");
        kit.Kit.Schedule.Hook = async (step, nth) =>
        {
            if (step.ToString() == at && nth == 1)
            {
                await PutAsync(kit, hash, kit.N("k"), "newer");
                if (deleted)
                {
                    await kit.Db.KeyDeleteAsync(kit.L("k"));
                }
            }
        };

        (await LoseAsync(kit, hash ? "hash" : "fill")).Should().Be((WriteOutcome.NotSent, "newer"));
    }

    // An L beside an unknown N may be the older one, and the made value may be too.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_fill_that_finds_L_names_no_winner_when_N_gives_no_answer(bool hash)
    {
        FreezableDatabase? connection = null;
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, interceptDb: db => FreezableDatabase.Over(db, out connection));
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        await PutAsync(kit, hash, kit.L("k"), "older");
        kit.Kit.Schedule.Hook = (step, _) =>
        {
            connection!.Frozen = step == SchedulePointStep.ReadDestinationOnMaster;
            return Task.CompletedTask;
        };
        var text = new FillBox<Item>();
        var fields = new HashFillBox<Item>();

        var filled = hash ? await FillAsync(kit, fields) : await FillAsync(kit.Kit, text);

        filled.Outcome.Should().Be(WriteOutcome.NotSent);
        connection!.Frozen.Should().BeTrue();
        (hash ? fields.Lost : text.Lost).Should().BeTrue();
        (hash ? (object?)fields.Stored : text.Stored).Should().BeNull();
    }

    // The run of the read has ended, so L was written since, although the stage has the same name.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_fill_whose_read_was_in_an_earlier_move_loses_to_L(bool hash)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        var readIn = hash ? kit.Client.QuietRun : kit.Kit.Client.QuietRun;
        readIn.Should().NotBeNull();
        await kit.Kit.SetStateAsync("S3", direction: "rev");
        await kit.Kit.SetStateAsync("S1");
        if (hash)
        {
            await kit.SetAsync(kit.L("k"), Newer);
        }
        else
        {
            await kit.Db.StringSetAsync(kit.L("k"), "newer");
        }

        await kit.Kit.SetStateAsync("S3");

        var filled = hash
            ? await FillAsync(kit, new HashFillBox<Item> { ReadIn = readIn })
            : await FillAsync(kit.Kit, new FillBox<Item> { ReadIn = readIn });

        filled.Outcome.Should().Be(WriteOutcome.NotSent);
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    // A fill that nobody told where its read was asks for L too.
    [Theory]
    [InlineData("S3", "fwd")]
    [InlineData("S4", "fwd")]
    [InlineData("S5", "fwd")]
    [InlineData("S1", "rev")]
    public async Task A_fill_that_does_not_know_the_stage_of_its_read_loses_to_L(string state, string direction)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k", "h");
        await kit.Kit.SetStateAsync(state, direction: direction);
        await kit.Db.StringSetAsync(kit.L("k"), "newer");
        await kit.SetAsync(kit.L("h"), Newer);

        (await FillAsync(kit.Kit, null)).Outcome.Should().Be(WriteOutcome.NotSent);
        (await FillAsync(kit, null, "h")).Outcome.Should().Be(WriteOutcome.NotSent);
        var tried = await kit.Kit.Client.TryFillAsync("k", new Item("made"), null, Ct);

        (tried.Outcome, tried.Existing?.Name).Should().Be(state == "S5" ? (FillOutcome.Failed, null) : (FillOutcome.Existed, "newer"));
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.Kit.ExistsAsync(kit.N("h"))).Should().BeFalse();
    }

    // The stage moves on after the plan of the fill, before its command.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_fill_refused_in_the_stage_of_its_read_loses_to_L_in_the_next_one(bool hash)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S2");
        var moved = false;
        kit.Kit.Schedule.Hook = async (step, _) =>
        {
            if (step is SchedulePointStep.SourceSet or SchedulePointStep.Fill && !moved)
            {
                moved = true;
                if (hash)
                {
                    await kit.SetAsync(kit.L("k"), Newer);
                }
                else
                {
                    await kit.Db.StringSetAsync(kit.L("k"), "newer");
                }

                await kit.Kit.SetStateAsync("S3");
            }
        };

        var filled = hash ? await FillAsync(kit, new HashFillBox<Item>()) : await FillAsync(kit.Kit, new FillBox<Item>());

        filled.Outcome.Should().Be(WriteOutcome.NotSent);
        moved.Should().BeTrue();
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    [Theory]
    [InlineData("nothing", true)]
    [InlineData("list", true)]
    [InlineData("junk:x", false)]
    [InlineData("null:", false)]
    [InlineData("exp:x", false)]
    public async Task A_string_fill_that_crossed_a_stage_publishes_only_where_L_holds_no_string(string held, bool published)
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3");
        await PutAsync(kit, held);
        var box = new FillBox<Item>();

        (await FillAsync(kit, box)).Outcome.Should().Be(published ? WriteOutcome.Committed : WriteOutcome.NotSent);

        kit.Schedule.Steps.Should().Equal(published ? [SchedulePointStep.ReadSource, SchedulePointStep.Fill] : [SchedulePointStep.ReadSource, SchedulePointStep.ReadDestinationOnMaster, SchedulePointStep.ReadSource]);
        (await kit.ExistsAsync(kit.N("k"))).Should().Be(published);
        (await kit.ExistsAsync(kit.L("k"))).Should().Be(held != "nothing");
        box.Lost.Should().Be(!published);
        box.Stored.Should().BeNull();
    }

    // An L that this node cannot decode in full may be newer too, although the read before did not decode one either.
    [Theory]
    [InlineData("nothing", false, true)]
    [InlineData("list", false, true)]
    [InlineData("junk:x", false, false)]
    [InlineData("junk:x", true, false)]
    public async Task A_hash_fill_that_crossed_a_stage_publishes_only_where_L_holds_no_newer_hash(string held, bool observed, bool published)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        if (held == "junk:x")
        {
            await kit.SetAsync(kit.L("k"), new Dictionary<string, string> { ["a"] = "1", ["b"] = held });
        }
        else
        {
            await PutAsync(kit.Kit, held);
        }

        var box = new HashFillBox<Item> { ObservedUnreadable = observed };
        (await FillAsync(kit, box)).Outcome.Should().Be(published ? WriteOutcome.Committed : WriteOutcome.NotSent);

        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().Be(published);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().Be(held != "nothing");
        box.Lost.Should().Be(!published);
    }

    // No answer about L is no proof that it is gone, and the made value may be the older one.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_fill_that_crossed_a_stage_is_not_sent_when_L_gives_no_answer(bool hash)
    {
        FreezableDatabase? connection = null;
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, interceptDb: db => FreezableDatabase.Over(db, out connection));
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        kit.Kit.Schedule.Hook = (step, _) =>
        {
            connection!.Frozen |= step == SchedulePointStep.ReadSource;
            return Task.CompletedTask;
        };
        var text = new FillBox<Item>();
        var fields = new HashFillBox<Item>();

        var filled = hash ? await FillAsync(kit, fields) : await FillAsync(kit.Kit, text);

        filled.Outcome.Should().Be(WriteOutcome.NotSent);
        (hash ? fields.Lost : text.Lost).Should().BeTrue();
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        kit.Kit.Schedule.Steps.Should().Equal(SchedulePointStep.ReadSource, SchedulePointStep.ReadDestinationOnMaster);
    }

    // The look at L takes time, and the life of the made value goes on.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_fill_whose_deadline_passes_while_it_looks_at_L_is_not_sent(bool hash)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        var deadline = kit.Kit.Clock.GetUtcNow().AddMinutes(5);
        kit.Kit.Schedule.Hook = (step, _) =>
        {
            if (step == SchedulePointStep.ReadSource)
            {
                kit.Kit.Time.Manual.Advance(TimeSpan.FromMinutes(5));
            }

            return Task.CompletedTask;
        };

        var filled = hash
            ? await kit.Client.FillAsync("k", KeyMoveHashKit.Items(("a", "2")), new HashWriteOptions(HashCacheSetOption.KeyReplace, deadline), null, Ct)
            : await kit.Kit.Client.FillAsync("k", new Item("made"), deadline, null, Ct);

        filled.Outcome.Should().Be(WriteOutcome.NotSent);
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    // No write lands in L from copying on, so what L holds was there at the read, which passed it over.
    [Theory]
    [InlineData("S3", "S3", "fwd")]
    [InlineData("S3", "S4", "fwd")]
    [InlineData("S4", "S5", "fwd")]
    [InlineData("S4", "S1", "rev")]
    [InlineData("S5", "S5", "fwd")]
    public async Task A_fill_in_the_run_of_its_read_does_not_ask_for_L(string read, string land, string direction)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k", "h");
        await kit.Kit.SetStateAsync(read);
        var text = new FillBox<Item> { ReadIn = kit.Kit.Client.QuietRun };
        var fields = new HashFillBox<Item> { ReadIn = kit.Client.QuietRun };
        await kit.Kit.SetStateAsync(land, direction: direction);
        await kit.Db.StringSetAsync(kit.L("k"), "exp:x");
        await kit.Db.StringSetAsync(kit.L("h"), "text");

        (await FillAsync(kit.Kit, text)).Outcome.Should().Be(WriteOutcome.Committed);
        (await FillAsync(kit, fields, "h")).Outcome.Should().Be(WriteOutcome.Committed);

        kit.Kit.Schedule.Steps.Should().Equal(land == "S5" ? SchedulePointStep.StandardWrite : SchedulePointStep.Fill, SchedulePointStep.StageHash, SchedulePointStep.Fill);
    }

    // The sweep has deleted every L.
    [Fact]
    public async Task A_fill_after_the_sweep_does_not_ask_for_L()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k", "h");
        await kit.Kit.SetStateAsync("S5", swept: true);

        (await FillAsync(kit.Kit, null)).Outcome.Should().Be(WriteOutcome.Committed);
        (await FillAsync(kit, null, "h")).Outcome.Should().Be(WriteOutcome.Committed);

        kit.Kit.Schedule.Steps.Should().Equal(SchedulePointStep.StandardWrite, SchedulePointStep.StageHash, SchedulePointStep.Fill);
    }

    [Theory]
    [InlineData("S1", "S3", "fwd")]
    [InlineData("S2", "S3", "fwd")]
    [InlineData("S2", "S4", "fwd")]
    [InlineData("S1", "S1", "rev")]
    public async Task A_slow_factory_of_the_router_returns_the_value_that_was_written_meanwhile(string read, string land, string direction)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        var clock = kit.Kit.Time.Manual;
        await using var strings = TestNode.Create(new FakeBus(), clock, [], "kmr" + kit.Kit.Unique, library: kit.Kit.Client, localCap: TimeSpan.FromMinutes(1));
        await using var hashes = HashTestNode.Create(clock, "kmh" + kit.Kit.Unique, library: kit.Client);
        await kit.Kit.PrepareAsync("k", "h");
        await kit.Kit.SetStateAsync(read);

        var text = await strings.Cache.GetOrAddAsync(
            "k",
            async _ =>
            {
                await kit.Db.StringSetAsync(kit.L("k"), "newer");
                await kit.Kit.SetStateAsync(land, direction: direction);
                return new Item("made");
            },
            cancellationToken: Ct);
        await kit.Kit.SetStateAsync(read);
        var fields = await hashes.Surface.GetOrAddAsync(
            "h",
            async _ =>
            {
                await kit.SetAsync(kit.L("h"), Newer);
                await kit.Kit.SetStateAsync(land, direction: direction);
                return KeyMoveHashKit.Items(("a", "2"));
            },
            TimeSpan.FromMinutes(5),
            Ct);

        text!.Name.Should().Be("newer");
        fields["a"]!.Name.Should().Be("3");
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.Kit.ExistsAsync(kit.N("h"))).Should().BeFalse();
    }

    // The router tells the fill where its read was, so a fill in the same run sends its own commands only.
    [Theory]
    [InlineData("S3", "fwd")]
    [InlineData("S4", "fwd")]
    [InlineData("S5", "fwd")]
    [InlineData("S1", "rev")]
    public async Task A_fill_of_the_router_in_the_stage_of_its_read_does_not_ask_for_L_again(string state, string direction)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        var clock = kit.Kit.Time.Manual;
        await using var strings = TestNode.Create(new FakeBus(), clock, [], "kmr" + kit.Kit.Unique, library: kit.Kit.Client);
        await using var hashes = HashTestNode.Create(clock, "kmh" + kit.Kit.Unique, library: kit.Client);
        await kit.Kit.PrepareAsync("k", "h");
        await kit.Kit.SetStateAsync(state, direction: direction);

        await strings.Cache.GetOrAddAsync("k", _ => MadeAsync<Item?>(kit, new Item("made")), cancellationToken: Ct);
        kit.Kit.Schedule.Steps.Should().Equal(state == "S5" ? SchedulePointStep.StandardWrite : SchedulePointStep.Fill);
        await hashes.Surface.GetOrAddAsync("h", _ => MadeAsync<IDictionary<string, Item?>>(kit, KeyMoveHashKit.Items(("a", "2"))), TimeSpan.FromMinutes(5), Ct);

        kit.Kit.Schedule.Steps.Should().Equal(SchedulePointStep.StageHash, SchedulePointStep.Fill);
        (await kit.Kit.GetAsync(kit.N("k"))).Should().Be("made");
        (await kit.FieldsAsync(kit.N("h"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["a"] = "2" });
    }

    // The call that crossed the stage keeps the hash that it cannot decode in full, and the next one replaces it.
    [Fact]
    public async Task A_hash_that_does_not_decode_goes_with_the_first_load_that_starts_in_the_new_stage()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await using var hashes = HashTestNode.Create(kit.Kit.Time.Manual, "kmh" + kit.Kit.Unique, library: kit.Client);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S2");
        await kit.SetAsync(kit.L("k"), new Dictionary<string, string> { ["a"] = "1", ["b"] = "junk:x" });
        var loads = 0;
        async Task<IDictionary<string, Item?>> LoadAsync(CancellationToken token)
        {
            if (++loads == 1)
            {
                await kit.SetAsync(kit.L("k"), new Dictionary<string, string> { ["a"] = "3", ["b"] = "junk:y" });
                await kit.Kit.SetStateAsync("S3");
            }

            return KeyMoveHashKit.Items(("a", "2"));
        }

        await hashes.Surface.GetOrAddAsync("k", LoadAsync, TimeSpan.FromMinutes(5), Ct);
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.Client.ReadAsync("k", ["a"], Ct)).Fields!["a"]!.Name.Should().Be("3");

        await hashes.Surface.GetOrAddAsync("k", LoadAsync, TimeSpan.FromMinutes(5), Ct);
        loads.Should().Be(2);
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["a"] = "2" });
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    // The stage moves on after the last command of the read, so only a run taken before that read shows that the fill crossed it.
    [Theory]
    [InlineData(true, "S1")]
    [InlineData(false, "S1")]
    [InlineData(true, "S2")]
    [InlineData(false, "S2")]
    public async Task A_stage_that_moves_on_behind_the_read_of_the_router_counts_as_crossed(bool hash, string state)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        async Task MoveOnAsync()
        {
            await PutAsync(kit, hash, kit.L("k"), "newer");
            await kit.Kit.SetStateAsync("S3");
        }

        var clock = kit.Kit.Time.Manual;
        await using var strings = TestNode.Create(new FakeBus(), clock, [], "kmr" + kit.Kit.Unique, library: BehindRead<IPathClient<Item>, PathRead<Item>>.Over(kit.Kit.Client, MoveOnAsync));
        await using var hashes = HashTestNode.Create(clock, "kmh" + kit.Kit.Unique, library: BehindRead<IHashPathClient<Item>, HashRead<Item>>.Over(kit.Client, MoveOnAsync));
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state);

        var answer = hash
            ? (await hashes.Surface.GetOrAddAsync("k", _ => Task.FromResult<IDictionary<string, Item?>>(KeyMoveHashKit.Items(("a", "2"))), TimeSpan.FromMinutes(5), Ct))["a"]
            : await strings.Cache.GetOrAddAsync("k", _ => Task.FromResult<Item?>(new Item("made")), cancellationToken: Ct);

        answer!.Name.Should().Be("newer");
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    private static Task<T> MadeAsync<T>(KeyMoveHashKit kit, T made)
    {
        kit.Kit.Schedule.Reset();
        return Task.FromResult(made);
    }

    private static async Task PutAsync(KeyMoveKit kit, string held)
    {
        if (held == "list")
        {
            await kit.Db.ListRightPushAsync(kit.L("k"), "x");
        }
        else if (held != "nothing")
        {
            await kit.Db.StringSetAsync(kit.L("k"), held);
        }
    }

    private static Task PutAsync(KeyMoveHashKit kit, bool hash, string redisKey, string value) =>
        hash ? kit.SetAsync(redisKey, new Dictionary<string, string> { ["a"] = value }) : kit.Db.StringSetAsync(redisKey, value);

    private static async Task WriteAsync(KeyMoveHashKit kit, bool hash)
    {
        var deadline = kit.Kit.Clock.GetUtcNow().AddMinutes(5);
        _ = hash
            ? await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("a", "newer")), new HashWriteOptions(HashCacheSetOption.KeyReplace, deadline), Ct)
            : await kit.Kit.Client.SetAsync("k", new Item("newer"), deadline, Ct);
    }

    private static async Task<(WriteOutcome Outcome, string? Value)> LoseAsync(KeyMoveHashKit kit, string way)
    {
        switch (way)
        {
            case "try":
                var tried = await kit.Kit.Client.TryFillAsync("k", new Item("made"), null, Ct);
                return (tried.Outcome == FillOutcome.Existed ? WriteOutcome.NotSent : WriteOutcome.Unknown, tried.Existing?.Name);
            case "hash":
                var fields = new HashFillBox<Item>();
                return ((await FillAsync(kit, fields)).Outcome, fields.Stored?["a"]?.Name);
            default:
                var text = new FillBox<Item>();
                return ((await FillAsync(kit.Kit, text)).Outcome, text.Stored?.Name);
        }
    }

    private static ValueTask<WriteResult> FillAsync(KeyMoveKit kit, FillBox<Item>? box) => kit.Client.FillAsync("k", new Item("made"), kit.Clock.GetUtcNow().AddMinutes(5), box, Ct);

    private static ValueTask<WriteResult> FillAsync(KeyMoveHashKit kit, HashFillBox<Item>? box, string key = "k") =>
        kit.Client.FillAsync(key, KeyMoveHashKit.Items(("a", "2")), new HashWriteOptions(HashCacheSetOption.KeyReplace, kit.Kit.Clock.GetUtcNow().AddMinutes(5)), box, Ct);
}
