using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The reverse read-through, the reverse fills and the reverse creates of a string cache.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveReversePromotionTests(RedisFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task An_S3_rev_read_serves_N_and_promotes_it_to_L_in_its_own_format(bool scripts, bool noOrigin)
    {
        await using var kit = await CreateAsync(scripts, noOrigin);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3", direction: "rev");
        await kit.Db.StringSetAsync(kit.N("k"), "n:v1", TimeSpan.FromMinutes(10));

        var read = await kit.Client.ReadAsync("k", Ct);

        read.Kind.Should().Be(ReadOutcome.Found);
        read.Value!.Name.Should().Be("v1");
        (await kit.GetAsync(kit.L("k"))).Should().Be("l:v1");
        (await kit.Db.KeyTimeToLiveAsync(kit.L("k")))!.Value.Should().BeGreaterThan(TimeSpan.FromMinutes(9));
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse("the promoter deletes N once L holds the value");
        (await kit.ExistsAsync(ReverseFence(kit, "k"))).Should().BeTrue();
        (await kit.FenceAsync("k")).Should().BeNull();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_S3_rev_read_preserves_the_absence_of_a_TTL(bool scripts)
    {
        await using var kit = await CreateAsync(scripts);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3", direction: "rev");
        await kit.Db.StringSetAsync(kit.N("k"), "n:v1");

        var read = await kit.Client.ReadAsync("k", Ct);

        read.Value!.Name.Should().Be("v1");
        read.Expiration.Should().BeNull();
        (await kit.GetAsync(kit.L("k"))).Should().Be("l:v1");
        (await kit.Db.KeyTimeToLiveAsync(kit.L("k"))).Should().BeNull();
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_S3_rev_read_of_a_cached_null_on_N_returns_absent_and_promotes_nothing(bool duringPromotion)
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture, standard: new ItemCodec("null:"u8.ToArray()));
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3", direction: "rev");
        await kit.Db.StringSetAsync(kit.L("k"), "older");
        if (duringPromotion)
        {
            await kit.Db.StringSetAsync(kit.N("k"), "current");
            kit.Schedule.Hook = async (step, _) =>
            {
                if (step == SchedulePointStep.ReadSource)
                {
                    await kit.Db.StringSetAsync(kit.N("k"), "null:");
                }
            };

            (await kit.Client.ReadAsync("k", Ct)).Value!.Name.Should().Be("current");
            kit.Schedule.Reset();
        }
        else
        {
            await kit.Db.StringSetAsync(kit.N("k"), "null:");
        }

        (await kit.Client.ReadAsync("k", Ct)).Kind.Should().Be(ReadOutcome.Absent);

        (await kit.GetAsync(kit.N("k"))).Should().Be("null:");
        (await kit.GetAsync(kit.L("k"))).Should().Be("older");
        kit.Schedule.Steps.Should().Equal(SchedulePointStep.ReadDestinationOnMaster);
    }

    // N turns into a null between the read and its promotion. Reads go past it unless the standard format stores nulls.
    [Theory]
    [InlineData(false, true)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public async Task An_S3_rev_promotion_that_meets_a_null_replaces_L_only_when_reads_stop_at_that_null(bool standardNulls, bool scripts)
    {
        var nulls = "null:"u8.ToArray();
        await using var kit = await KeyMoveKit.CreateAsync(fixture, scripts, noOrigin: true, inPlace: new ItemCodec(nulls), standard: new ItemCodec(standardNulls ? nulls : null));
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3", direction: "rev");
        await kit.Db.StringSetAsync(kit.N("k"), "current");
        await kit.Db.StringSetAsync(kit.L("k"), "beside");
        kit.Schedule.Hook = (step, _) => step == SchedulePointStep.ReadSource ? kit.Db.StringSetAsync(kit.N("k"), "null:") : Task.CompletedTask;

        (await kit.Client.ReadAsync("k", Ct)).Value!.Name.Should().Be("current");
        kit.Schedule.Reset();

        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.GetAsync(kit.L("k"))).Should().Be(standardNulls ? "null:" : "beside");
        (await kit.Client.ReadAsync("k", Ct)).Value?.Name.Should().Be(standardNulls ? null : "beside");
    }

    [Fact]
    public async Task A_probe_of_a_standard_null_that_reads_go_past_deletes_nothing()
    {
        var inPlace = new ItemCodec("null:"u8.ToArray());
        await using var kit = await KeyMoveKit.CreateAsync(fixture, noOrigin: true, inPlace: inPlace);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3", direction: "rev");
        await kit.Db.StringSetAsync(kit.N("k"), "null:");
        await kit.Db.StringSetAsync(kit.L("k"), "beside");
        var standard = new InPlaceMoveSide<Item>(kit.Plane, kit.Group, kit.N, ItemCodec.Instance, null, kit.Clock);
        var target = new InPlaceMoveSide<Item>(kit.Plane, kit.Group, kit.L, inPlace, null, kit.Clock);
        var promotion = new KeyPromotion<Item>(kit.Client.Parts, standard, reverse: true, reverseTarget: target);

        var probe = await promotion.ProbeAsync("k", new MoverFlavor(TimeSpan.Zero, SkipSupersession.Instance), decode: true, Ct);

        probe.Class.Should().Be(DryRunClasses.NullNotCached);
        (await kit.GetAsync(kit.N("k"))).Should().Be("null:");
        (await kit.GetAsync(kit.L("k"))).Should().Be("beside");
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task An_S3_rev_batch_read_promotes_N_hits_and_reads_L_for_misses(bool includeMisses, bool noOrigin)
    {
        await using var kit = await CreateAsync(scripts: true, noOrigin);
        string[] hits = ["a", "b", "c"];
        string[] keys = includeMisses ? [.. hits, "in-place", "missing"] : hits;
        await kit.PrepareAsync(keys);
        await kit.SetStateAsync("S3", direction: "rev");
        foreach (var key in hits)
        {
            await kit.Db.StringSetAsync(kit.N(key), "n:" + key);
        }

        if (includeMisses)
        {
            await kit.Db.StringSetAsync(kit.L("in-place"), "l:older");
        }

        var reads = await kit.Client.ReadManyAsync(keys, Ct);

        foreach (var key in hits)
        {
            reads[key].Value!.Name.Should().Be(key);
            (await kit.GetAsync(kit.L(key))).Should().Be("l:" + key);
            (await kit.ExistsAsync(kit.N(key))).Should().BeFalse();
        }

        if (includeMisses)
        {
            reads["in-place"].Value!.Name.Should().Be("older");
            reads["missing"].Kind.Should().Be(ReadOutcome.Absent);
        }

        kit.Schedule.Steps.Should().NotContain(SchedulePointStep.ReadDestination);
        kit.Hints().Count.Should().Be(0);
    }

    // The direction leaves the forward run as it was: L to N in the standard format under G, an nx publish, then the delete of L.
    [Fact]
    public async Task A_forward_promotion_is_unchanged_by_the_reverse_direction()
    {
        await using var kit = await CreateAsync(scripts: true);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3");
        await kit.Db.StringSetAsync(kit.L("k"), "l:v1");

        (await kit.Client.ReadAsync("k", Ct)).Value!.Name.Should().Be("v1");

        kit.Schedule.Steps.Should().Equal(
            SchedulePointStep.ReadDestination,
            SchedulePointStep.ReadDestinationOnMaster,
            SchedulePointStep.ProbeSource,
            SchedulePointStep.Capture,
            SchedulePointStep.ReadSource,
            SchedulePointStep.Publish,
            SchedulePointStep.ConfirmDestination,
            SchedulePointStep.CompareDelete);
        (await kit.GetAsync(kit.N("k"))).Should().Be("n:v1");
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.FenceAsync("k")).Should().NotBeNull();
        (await kit.ExistsAsync(ReverseFence(kit, "k"))).Should().BeFalse();
    }

    [Fact]
    public async Task A_forward_promotion_still_publishes_only_if_N_is_absent()
    {
        await using var kit = await CreateAsync(scripts: true);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3");
        await kit.Db.StringSetAsync(kit.L("k"), "l:v1");
        kit.Schedule.Hook = async (step, _) =>
        {
            if (step == SchedulePointStep.Publish)
            {
                await kit.Db.StringSetAsync(kit.N("k"), "n:v9");
            }
        };

        (await kit.Client.ReadAsync("k", Ct)).Value!.Name.Should().Be("v9");

        (await kit.GetAsync(kit.N("k"))).Should().Be("n:v9");
    }

    [Fact]
    public async Task An_S3_rev_promotion_replaces_an_older_copy_in_L_because_N_is_the_authority()
    {
        await using var kit = await CreateAsync(scripts: true);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3", direction: "rev");
        await kit.Db.StringSetAsync(kit.N("k"), "n:v2");
        await kit.Db.StringSetAsync(kit.L("k"), "l:v1");

        (await kit.Client.ReadAsync("k", Ct)).Value!.Name.Should().Be("v2");

        (await kit.GetAsync(kit.L("k"))).Should().Be("l:v2");
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_S3_rev_read_that_misses_N_reads_L_and_changes_nothing(bool present)
    {
        await using var kit = await CreateAsync(scripts: true);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3", direction: "rev");
        if (present)
        {
            await kit.Db.StringSetAsync(kit.L("k"), "l:v1");
        }

        var read = await kit.Client.ReadAsync("k", Ct);

        read.Kind.Should().Be(present ? ReadOutcome.Found : ReadOutcome.Absent);
        kit.Schedule.Steps.Should().Equal(SchedulePointStep.ReadDestinationOnMaster, SchedulePointStep.ReadSource);
        (await kit.ExistsAsync(ReverseFence(kit, "k"))).Should().BeFalse("a miss captures no fence");
        kit.Hints().Count.Should().Be(0);
    }

    [Theory]
    [InlineData("S1", "follow")]
    [InlineData("S4", "follow")]
    [InlineData("S3", "blind")]
    public async Task A_reverse_read_promotes_nothing_outside_S3_rev_and_under_the_blind_rule(string state, string reads)
    {
        await using var kit = await CreateAsync(scripts: true);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(state, direction: "rev");
        if (reads == "blind")
        {
            kit.Plane.Rules = kit.Plane.Rules with { Reads = ReadRule.UnionStandardFirst };
        }

        await kit.Db.StringSetAsync(kit.N("k"), "n:v1");

        (await kit.Client.ReadAsync("k", Ct)).Value!.Name.Should().Be("v1");

        (await kit.GetAsync(kit.N("k"))).Should().Be("n:v1");
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    [Fact]
    public async Task A_reverse_promotion_whose_fence_moves_before_the_publish_starts_again_and_finishes()
    {
        await using var kit = await CreateAsync(scripts: true);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3", direction: "rev");
        await kit.Db.StringSetAsync(kit.N("k"), "n:v1");
        var moved = false;
        kit.Schedule.Hook = async (step, _) =>
        {
            if (step == SchedulePointStep.Publish && !moved)
            {
                moved = true;
                await kit.Db.StringSetAsync(ReverseFence(kit, "k"), "other");
            }
        };

        (await kit.Client.ReadAsync("k", Ct)).Value!.Name.Should().Be("v1");

        kit.Schedule.Steps.Count(s => s == SchedulePointStep.Capture).Should().Be(2);
        (await kit.GetAsync(kit.L("k"))).Should().Be("l:v1");
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    [Fact]
    public async Task A_value_the_in_place_format_cannot_hold_is_served_from_N_and_left_there()
    {
        await using var kit = await CreateAsync(scripts: true);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3", direction: "rev");
        await kit.Db.StringSetAsync(kit.N("k"), "n:" + TaggedItemCodec.Unencodable);

        (await kit.Client.ReadAsync("k", Ct)).Value!.Name.Should().Be(TaggedItemCodec.Unencodable);

        (await kit.ExistsAsync(kit.N("k"))).Should().BeTrue();
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    [Fact]
    public async Task An_oversized_readable_N_value_remains_authoritative_after_a_reverse_read()
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3", direction: "rev");
        await kit.Db.StringSetAsync(kit.N("k"), "big:current");
        await kit.Db.StringSetAsync(kit.L("k"), "older");

        (await kit.Client.ReadAsync("k", Ct)).Value!.Name.Should().Be("big:current");
        (await kit.Client.ReadAsync("k", Ct)).Value!.Name.Should().Be("big:current");
        (await kit.GetAsync(kit.N("k"))).Should().Be("big:current");
        (await kit.GetAsync(kit.L("k"))).Should().Be("older");
    }

    [Fact]
    public async Task Reverse_promotion_preserves_an_unreadable_N_value_above_the_size_cap()
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture, options: new KeyMoveOptions { MaxValueBytes = 8 });
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3", direction: "rev");
        await kit.Db.StringSetAsync(kit.N("k"), "current");
        await kit.Db.StringSetAsync(kit.L("k"), "older");
        kit.Schedule.Hook = async (step, _) =>
        {
            if (step == SchedulePointStep.ReadSource)
            {
                await kit.Db.StringSetAsync(kit.N("k"), "junk:oversized");
            }
        };

        (await kit.Client.ReadAsync("k", Ct)).Value!.Name.Should().Be("current");

        (await kit.GetAsync(kit.N("k"))).Should().Be("junk:oversized");
        (await kit.GetAsync(kit.L("k"))).Should().Be("older");
    }

    [Fact]
    public async Task An_N_value_with_an_L_tag_is_unreadable_and_does_not_promote()
    {
        await using var kit = await CreateAsync(scripts: true);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3", direction: "rev");
        await kit.Db.StringSetAsync(kit.N("k"), "l:v1");

        (await kit.Client.ReadAsync("k", Ct)).Kind.Should().Be(ReadOutcome.Unreadable);

        (await kit.GetAsync(kit.N("k"))).Should().Be("l:v1");
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_S1_rev_fill_creates_N_under_the_forward_fence(bool fenceBefore)
    {
        await using var kit = await CreateAsync(scripts: true);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S1", direction: "rev");
        if (fenceBefore)
        {
            await kit.Db.StringSetAsync(kit.Names.ForwardFence(kit.N("k")), "before");
        }

        (await kit.Client.FillAsync("k", new Item("v1"), kit.Clock.ToDateTimeOffset(TimeSpan.FromMinutes(10)), null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.GetAsync(kit.N("k"))).Should().Be("n:v1");
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.FenceAsync("k")).Should().NotBeNull().And.NotBe("before", "a forward promoter on a lagging node is refused");
    }

    [Theory]
    [InlineData("S3", false)]
    [InlineData("S4", false)]
    [InlineData("S3", true)]
    [InlineData("S4", true)]
    public async Task An_S3_and_S4_rev_fill_creates_L_in_its_own_format_under_the_reverse_fence(string state, bool noOrigin)
    {
        await using var kit = await CreateAsync(scripts: true, noOrigin);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(state, direction: "rev");

        (await kit.Client.FillAsync("k", new Item("v1"), null, null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.GetAsync(kit.L("k"))).Should().Be("l:v1");
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.ExistsAsync(ReverseFence(kit, "k"))).Should().BeTrue();
    }

    [Theory]
    [InlineData("S1", "n:", true, false)]
    [InlineData("S3", "l:", false, false)]
    [InlineData("S3", "l:", false, true)]
    [InlineData("S3", "n:", true, false)]
    [InlineData("S3", "n:", true, true)]
    [InlineData("S4", "n:", true, false)]
    [InlineData("S4", "n:", true, true)]
    public async Task A_reverse_fill_that_loses_writes_nothing_and_returns_the_stored_value(string state, string tag, bool onN, bool noOrigin)
    {
        await using var kit = await CreateAsync(scripts: true, noOrigin);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(state, direction: "rev");
        var holder = onN ? kit.N("k") : kit.L("k");
        await kit.Db.StringSetAsync(holder, tag + "v0");
        var box = new FillBox<Item>();

        (await kit.Client.FillAsync("k", new Item("v1"), null, box, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);

        box.Lost.Should().BeTrue();
        box.Stored!.Name.Should().Be("v0");
        (await kit.GetAsync(holder)).Should().Be(tag + "v0");
        (await kit.ExistsAsync(onN ? kit.L("k") : kit.N("k"))).Should().BeFalse();
    }

    // The standard key outranks the in-place one, so a value beside it would be read by nobody and lost with the move.
    [Theory]
    [InlineData("S3", false, "n:v0", "Existed")]
    [InlineData("S3", true, "n:v0", "Existed")]
    [InlineData("S4", false, "n:v0", "Existed")]
    [InlineData("S4", true, "n:v0", "Existed")]
    [InlineData("S3", true, "x:v0", "Unreadable")]
    [InlineData("S4", true, "x:v0", "Unreadable")]
    public async Task A_reverse_try_fill_beside_a_standard_value_adds_nothing(string state, bool noOrigin, string stored, string outcome)
    {
        await using var kit = await CreateAsync(scripts: true, noOrigin);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(state, direction: "rev");
        await kit.Db.StringSetAsync(kit.N("k"), stored);

        var filled = await kit.Client.TryFillAsync("k", new Item("v1"), null, Ct);

        filled.Outcome.ToString().Should().Be(outcome);
        filled.Existing?.Name.Should().Be("v0");
        (await kit.GetAsync(kit.N("k"))).Should().Be(stored);
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Returning_closes_fill_and_create_for_a_NoOrigin_cache(bool fill)
    {
        await using var kit = await CreateAsync(scripts: true, noOrigin: true);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S1", direction: "rev");

        Func<Task> write = fill
            ? async () => await kit.Client.FillAsync("k", new Item("v1"), null, null, Ct)
            : async () => await kit.Client.TryAddAsync("k", new Item("v1"), null, Ct);

        await write.Should().ThrowAsync<CacheUnavailableException>();
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        kit.Schedule.Steps.Should().BeEmpty();
    }

    [Fact]
    public async Task An_S1_rev_create_fills_N_and_then_deletes_L_under_the_reverse_fence()
    {
        await using var kit = await CreateAsync(scripts: true);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S1", direction: "rev");
        kit.Schedule.Hook = async (step, _) =>
        {
            if (step == SchedulePointStep.Fill)
            {
                await kit.Db.StringSetAsync(kit.L("k"), "l:late");
            }
        };

        (await kit.Client.TryAddAsync("k", new Item("v1"), TimeSpan.FromMinutes(10), Ct)).Kind.Should().Be(TryAddKind.Created);

        (await kit.GetAsync(kit.N("k"))).Should().Be("n:v1");
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.FenceAsync("k")).Should().NotBeNull();
        (await kit.ExistsAsync(ReverseFence(kit, "k"))).Should().BeTrue();
        kit.Schedule.Steps.Should().EndWith([SchedulePointStep.Fill, SchedulePointStep.Bump]);
    }

    [Fact]
    public async Task An_S1_rev_create_whose_trailing_step_is_refused_still_holds_its_claim()
    {
        await using var kit = await CreateAsync(scripts: true);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S1", direction: "rev");
        kit.Schedule.Hook = async (step, _) =>
        {
            if (step == SchedulePointStep.Bump)
            {
                await kit.AdvanceRecordsAsync("k", 99, "newer");
            }
        };

        (await kit.Client.TryAddAsync("k", new Item("v1"), null, Ct)).Kind.Should().Be(TryAddKind.Created);

        (await kit.GetAsync(kit.N("k"))).Should().Be("n:v1");
        kit.Schedule.Steps.Count(s => s == SchedulePointStep.Fill).Should().Be(1, "a rerun would find its own claim and answer false");
    }

    [Theory]
    [InlineData("S3", false)]
    [InlineData("S4", false)]
    [InlineData("S3", true)]
    [InlineData("S4", true)]
    public async Task An_S3_and_S4_rev_create_writes_L_in_its_own_format(string state, bool noOrigin)
    {
        await using var kit = await CreateAsync(scripts: true, noOrigin);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(state, direction: "rev");

        (await kit.Client.TryAddAsync("k", new Item("v1"), TimeSpan.FromMinutes(10), Ct)).Kind.Should().Be(TryAddKind.Created);

        (await kit.GetAsync(kit.L("k"))).Should().Be("l:v1");
        (await kit.Db.KeyTimeToLiveAsync(kit.L("k")))!.Value.Should().BeGreaterThan(TimeSpan.FromMinutes(9));
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.ExistsAsync(ReverseFence(kit, "k"))).Should().BeTrue();
    }

    // Reads stop at the cached null, so a value created beside it would be read by nobody.
    [Theory]
    [InlineData("S1", false)]
    [InlineData("S3", false)]
    [InlineData("S4", false)]
    [InlineData("S3", true)]
    [InlineData("S4", true)]
    public async Task A_reverse_create_beside_a_cached_null_on_N_reports_that_the_key_exists(string state, bool noOrigin)
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture, noOrigin: noOrigin, standard: new ItemCodec("null:"u8.ToArray()));
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(state, direction: "rev");
        await kit.Db.StringSetAsync(kit.N("k"), "null:");

        (await kit.Client.TryAddAsync("k", new Item("v1"), null, Ct)).Kind.Should().Be(TryAddKind.Exists);

        (await kit.GetAsync(kit.N("k"))).Should().Be("null:");
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.Client.ReadAsync("k", Ct)).Stops.Should().BeTrue();
    }

    [Theory]
    [InlineData("S1", "N", false)]
    [InlineData("S1", "L", false)]
    [InlineData("S3", "N", false)]
    [InlineData("S3", "L", false)]
    [InlineData("S4", "N", false)]
    [InlineData("S3", "N", true)]
    [InlineData("S3", "L", true)]
    [InlineData("S4", "L", true)]
    public async Task A_reverse_create_finds_a_value_on_either_side_and_answers_false(string state, string side, bool noOrigin)
    {
        await using var kit = await CreateAsync(scripts: true, noOrigin);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(state, direction: "rev");
        await kit.Db.StringSetAsync(side == "N" ? kit.N("k") : kit.L("k"), (side == "N" ? "n:" : "l:") + "v0");

        var result = await kit.Client.TryAddAsync("k", new Item("v1"), null, Ct);

        result.Kind.Should().Be(TryAddKind.Exists);
        result.Existing!.Name.Should().Be("v0");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_S3_rev_create_that_finds_a_key_made_after_its_capture_answers_false_and_writes_nothing(bool noOrigin)
    {
        await using var kit = await CreateAsync(scripts: true, noOrigin);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3", direction: "rev");
        kit.Schedule.Hook = async (step, _) =>
        {
            if (step == SchedulePointStep.ProbeSource)
            {
                await kit.Db.StringSetAsync(kit.N("k"), "n:v0");
            }
        };

        (await kit.Client.TryAddAsync("k", new Item("v1"), null, Ct)).Kind.Should().Be(TryAddKind.Exists);

        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.GetAsync(kit.N("k"))).Should().Be("n:v0");
    }

    private static string ReverseFence(KeyMoveKit kit, string key) => kit.Names.ReverseFence(kit.L(key)).ToString();

    private Task<KeyMoveKit> CreateAsync(bool scripts, bool noOrigin = false) =>
        KeyMoveKit.CreateAsync(fixture, scripts, noOrigin, inPlace: new TaggedItemCodec("l:"), standard: new TaggedItemCodec("n:"));
}
