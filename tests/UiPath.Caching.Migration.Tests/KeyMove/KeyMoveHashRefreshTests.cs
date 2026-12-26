using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// Refresh of a hash: a hash is refreshed where it lives, by a checked script, in each forward state.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveHashRefreshTests(RedisFixture fixture)
{
    private static readonly Dictionary<string, string> Original = new() { ["a"] = "1", ["b"] = "2" };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("S1")]
    [InlineData("S2")]
    public async Task In_S1_and_S2_a_refresh_extends_L_and_a_hash_that_is_not_there_is_not_refreshed(string state)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k", "none");
        await kit.Kit.SetStateAsync(state, nPop: 0);
        await kit.SetAsync(kit.L("k"), Original, TimeSpan.FromMinutes(1));

        (await kit.Client.RefreshAsync("k", Hours(2), Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await kit.Client.RefreshAsync("none", Hours(2), Ct)).Outcome.Should().Be(WriteOutcome.NotSent);

        (await kit.Db.KeyTimeToLiveAsync(kit.L("k")))!.Value.Should().BeGreaterThan(TimeSpan.FromHours(1));
        (await kit.Kit.FenceAsync("k")).Should().BeNull();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task In_S3_a_refresh_extends_N_when_it_holds_the_key_and_replaces_the_fence(bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        await kit.SetAsync(kit.N("k"), Original, TimeSpan.FromMinutes(1));
        var before = await kit.Kit.FenceAsync("k");

        (await kit.Client.RefreshAsync("k", CacheExpiry.At(kit.Kit.Clock.ToDateTimeOffset(TimeSpan.FromHours(3))), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.Db.KeyTimeToLiveAsync(kit.N("k")))!.Value.Should().BeGreaterThan(TimeSpan.FromHours(2));
        (await kit.Kit.FenceAsync("k")).Should().NotBe(before);
        kit.Kit.Schedule.Steps.Should().NotContain(SchedulePointStep.Capture);
    }

    [Fact]
    public async Task In_S3_a_hash_only_L_holds_is_promoted_and_then_refreshed_in_N()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        await kit.SetAsync(kit.L("k"), Original, TimeSpan.FromMinutes(1));

        (await kit.Client.RefreshAsync("k", Hours(2), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(Original);
        (await kit.Db.KeyTimeToLiveAsync(kit.N("k")))!.Value.Should().BeGreaterThan(TimeSpan.FromHours(1));
    }

    // A refresh is acknowledged only where it lands on N. A hash that can only be refreshed in L is not sent and L is left as it is, because a field delete can make it promotable and a promoter would publish the earlier expiry.
    [Theory]
    [InlineData("too large", true)]
    [InlineData("too large", false)]
    [InlineData("unreadable", true)]
    [InlineData("unreadable", false)]
    public async Task In_S3_a_hash_that_cannot_be_promoted_is_not_sent_and_L_is_left_untouched(string reason, bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin: true, maxFields: 2);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        var stuck = reason == "too large"
            ? new Dictionary<string, string> { ["a"] = "1", ["b"] = "2", ["c"] = "3" }
            : new Dictionary<string, string> { ["a"] = "junk:1", ["b"] = "2" };
        await kit.SetAsync(kit.L("k"), stuck, TimeSpan.FromMinutes(1));

        (await kit.Client.RefreshAsync("k", Hours(2), Ct)).Outcome.Should().Be(WriteOutcome.NotSent);

        (await kit.Db.KeyTimeToLiveAsync(kit.L("k")))!.Value.Should().BeLessThanOrEqualTo(TimeSpan.FromMinutes(1));
        (await kit.FieldsAsync(kit.L("k"))).Should().BeEquivalentTo(stuck);
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    // The field delete while copying makes a hash that could not be promoted promotable: whatever the refresh answered, an extension it acknowledged must be on the hash that the promoter publishes.
    [Theory]
    [InlineData("too large", true)]
    [InlineData("too large", false)]
    [InlineData("unreadable", true)]
    [InlineData("unreadable", false)]
    public async Task A_field_delete_that_makes_a_stuck_hash_promotable_never_loses_an_acknowledged_refresh(string reason, bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin: true, maxFields: 2);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        var stuck = reason == "too large"
            ? new Dictionary<string, string> { ["a"] = "1", ["b"] = "2", ["c"] = "3" }
            : new Dictionary<string, string> { ["a"] = "junk:1", ["b"] = "2" };
        await kit.SetAsync(kit.L("k"), stuck, TimeSpan.FromMinutes(1));

        var refreshed = await kit.Client.RefreshAsync("k", Hours(3), Ct);
        (await kit.Client.RemoveFieldsAsync("k", [reason == "too large" ? "c" : "a"], Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        var promoted = await kit.Client.ReadAsync("k", null, Ct);
        var left = await kit.Db.KeyTimeToLiveAsync(kit.N("k"));

        promoted.Kind.Should().Be(ReadOutcome.Found, "the hash is promotable now");
        left.Should().NotBeNull();
        if (refreshed.Outcome == WriteOutcome.Committed)
        {
            left.Value.Should().BeGreaterThan(TimeSpan.FromHours(2), "an acknowledged refresh is on the hash that stays");
        }

        refreshed.Outcome.Should().Be(WriteOutcome.NotSent);
    }

    // The promotions of the first two tries are refused (the fence moves), and only the third succeeds: the refresh asks N again after it, so the extension still lands.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_refresh_whose_third_promotion_is_the_first_to_succeed_still_extends_N(bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin: true, options: new KeyMoveOptions { MaxFenceRetries = 0 });
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        await kit.SetAsync(kit.L("k"), Original, TimeSpan.FromMinutes(1));
        var fence = kit.Kit.Names.ForwardFence(kit.N("k"));
        kit.Kit.Schedule.Hook = async (step, nth) =>
        {
            if (step == SchedulePointStep.Publish && nth <= 2)
            {
                await kit.Db.StringSetAsync(fence, Guid.NewGuid().ToString("N"));
            }
        };

        var refreshed = await kit.Client.RefreshAsync("k", Hours(3), Ct);

        kit.Kit.Schedule.Steps.Count(s => s == SchedulePointStep.Publish).Should().Be(3);
        refreshed.Outcome.Should().Be(WriteOutcome.Committed);
        (await kit.Db.KeyTimeToLiveAsync(kit.N("k")))!.Value.Should().BeGreaterThan(TimeSpan.FromHours(2));
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    // The refresh misses N, another promoter then publishes N from L and has not yet deleted L. Extending only L would be lost when that promoter's compare deletes L, so the refresh asks N again and extends the copy that stays.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_refresh_that_misses_N_and_meets_a_promoter_that_published_N_extends_N_and_not_only_L(bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin: true);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        await kit.SetAsync(kit.L("k"), Original, TimeSpan.FromMinutes(1));
        kit.Kit.Schedule.Hook = async (step, nth) =>
        {
            if (step == SchedulePointStep.ProbeSource && nth == 1)
            {
                // The other promoter's publish, with the life it read from L; its delete of L has not run.
                await kit.SetAsync(kit.N("k"), Original, TimeSpan.FromMinutes(1));
            }
        };

        var refreshed = await kit.Client.RefreshAsync("k", Hours(3), Ct);
        kit.Kit.Schedule.Hook = null;
        await kit.Db.KeyDeleteAsync(kit.L("k"));

        refreshed.Outcome.Should().Be(WriteOutcome.Committed);
        (await kit.Db.KeyTimeToLiveAsync(kit.N("k")))!.Value.Should().BeGreaterThan(TimeSpan.FromHours(2), "the acknowledged life is on the copy that survives");
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(Original);
    }

    // A promotion that keeps being refused leaves the hash where it is: the refresh is not acknowledged, and L is not extended with a deadline that a later publication could drop.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_refresh_whose_promotion_never_finishes_is_not_sent_and_does_not_extend_L(bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin: true);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        await kit.SetAsync(kit.L("k"), Original, TimeSpan.FromMinutes(1));
        var fence = kit.Kit.Names.ForwardFence(kit.N("k"));
        kit.Kit.Schedule.Hook = async (step, _) =>
        {
            if (step == SchedulePointStep.Publish)
            {
                await kit.Db.StringSetAsync(fence, Guid.NewGuid().ToString("N"));
            }
        };

        var refreshed = await kit.Client.RefreshAsync("k", Hours(3), Ct);

        refreshed.Outcome.Should().Be(WriteOutcome.NotSent);
        (await kit.Db.KeyTimeToLiveAsync(kit.L("k")))!.Value.Should().BeLessThanOrEqualTo(TimeSpan.FromMinutes(1));
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    [Theory]
    [InlineData(KeyMoveStates.Preparing)]
    [InlineData(KeyMoveStates.Switching)]
    [InlineData(KeyMoveStates.Copying)]
    [InlineData(KeyMoveStates.Copied)]
    public async Task A_refresh_that_carries_metadata_is_refused_before_the_keys_have_moved_and_one_without_it_works(string state)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state, nPop: state is KeyMoveStates.Preparing or KeyMoveStates.Switching ? 0 : 1);
        await kit.SetAsync(state is KeyMoveStates.Preparing or KeyMoveStates.Switching ? kit.L("k") : kit.N("k"), Original, TimeSpan.FromMinutes(1));

        using var meters = new MeterCollector(kit.Kit.Cid);
        var emptyMetadata = new Dictionary<string, string?>();
        var ownerMetadata = new Dictionary<string, string?> { ["owner"] = "me" };
        foreach (var metadata in new[] { emptyMetadata, ownerMetadata })
        {
            (await kit.Client.RefreshAsync("k", Hours(2), metadata, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
        }

        meters.Count(RouterTelemetry.KeyMoveMemberRefused, "reason", RouterTelemetry.RefusedHashMetadata).Should().Be(2);

        (await kit.Client.RefreshAsync("k", Hours(2), Ct)).Outcome.Should().Be(WriteOutcome.Committed);
    }

    // An expiry that has passed deletes the key, so a metadata field written after it would make a key of its own that never expires: the metadata is changed first, and nothing is left behind.
    [Theory]
    [InlineData(true, "Keep", true)]
    [InlineData(true, "Remove", true)]
    [InlineData(true, "Mark", true)]
    [InlineData(true, "Keep", false)]
    [InlineData(true, "Remove", false)]
    [InlineData(true, "Mark", false)]
    [InlineData(false, "Keep", true)]
    [InlineData(false, "Remove", true)]
    [InlineData(false, "Mark", true)]
    [InlineData(false, "Keep", false)]
    [InlineData(false, "Remove", false)]
    [InlineData(false, "Mark", false)]
    public async Task A_refresh_script_or_transaction_whose_deadline_has_passed_leaves_no_key_and_no_marker_whatever_it_does_to_the_metadata(bool scripts, string mode, bool present)
    {
        var clear = Enum.Parse<HashMetadataClear>(mode);
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        if (present)
        {
            await kit.Db.HashSetAsync(kit.N("k"), [new HashEntry("a", "1"), new HashEntry("_metadata_", "{\"owner\":\"me\"}")]);
            await kit.Db.KeyExpireAsync(kit.N("k"), TimeSpan.FromMinutes(5));
        }

        var control = kit.Kit.Names.ControlFor(kit.Kit.Group, kit.N("k"));
        var past = kit.Kit.Clock.ToDateTimeOffset(TimeSpan.FromSeconds(-1)).ToUnixTimeMilliseconds();
        var fence = new FenceBump(kit.Kit.Names.ForwardFence(kit.N("k")), "nonce", 60_000);

        var code = await kit.Kit.Scripts.HashExpireAsync(kit.N("k"), control, kit.Kit.Id, past, fence, clear);

        code.Should().Be(present ? 1 : 0);
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse("the key was deleted by the expiry that had passed, and nothing recreated it");
        (await kit.Db.KeyTimeToLiveAsync(kit.N("k"))).Should().BeNull();
    }

    // The same with a deadline in the future: each of the three does what it says to the metadata, and the key keeps its life.
    [Theory]
    [InlineData(true, "Keep")]
    [InlineData(true, "Remove")]
    [InlineData(true, "Mark")]
    [InlineData(false, "Keep")]
    [InlineData(false, "Remove")]
    [InlineData(false, "Mark")]
    public async Task A_refresh_in_time_keeps_removes_or_marks_the_metadata_and_sets_the_life(bool scripts, string mode)
    {
        var clear = Enum.Parse<HashMetadataClear>(mode);
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        await kit.Db.HashSetAsync(kit.N("k"), [new HashEntry("a", "1"), new HashEntry("_metadata_", "{\"owner\":\"me\"}")]);
        await kit.Db.KeyExpireAsync(kit.N("k"), TimeSpan.FromMinutes(5));
        var control = kit.Kit.Names.ControlFor(kit.Kit.Group, kit.N("k"));

        var code = await kit.Kit.Scripts.HashExpireAsync(kit.N("k"), control, kit.Kit.Id, kit.Kit.Clock.ToDateTimeOffset(TimeSpan.FromHours(2)).ToUnixTimeMilliseconds(), new FenceBump(kit.Kit.Names.ForwardFence(kit.N("k")), "nonce", 60_000), clear);

        code.Should().Be(1);
        var fields = await kit.AllFieldsAsync(kit.N("k"));
        fields.Should().ContainKey("a");
        switch (clear)
        {
            case HashMetadataClear.Keep:
                fields["_metadata_"].Should().Contain("owner");
                break;
            case HashMetadataClear.Remove:
                fields.Should().NotContainKey("_metadata_");
                break;
            default:
                fields["_metadata_"].Should().BeEmpty();
                break;
        }

        (await kit.Db.KeyTimeToLiveAsync(kit.N("k")))!.Value.Should().BeGreaterThan(TimeSpan.FromHours(1));
    }

    // The deadline is already past on Redis when the command runs, while the client clock still sees it ahead.
    [Theory]
    [InlineData(true, true)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(false, false)]
    public async Task A_refresh_whose_deadline_passes_before_its_command_runs_leaves_no_persistent_hash_and_no_marker(bool scripts, bool cacheNulls)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, standardNulls: cacheNulls);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        await kit.SetAsync(kit.N("k"), Original, TimeSpan.FromMinutes(5));
        kit.Kit.Time.UtcOffset = TimeSpan.FromSeconds(-2);

        var beforeRefresh = kit.Kit.Clock.GetUtcNow();
        var refreshed = await kit.Client.RefreshAsync("k", CacheExpiry.At(kit.Kit.Clock.ToDateTimeOffset(TimeSpan.FromSeconds(1))), (IDictionary<string, string?>?)null, Ct);

        kit.Kit.Clock.GetUtcNow().Should().Be(beforeRefresh);
        refreshed.Outcome.Should().Be(WriteOutcome.Committed, "the hash was there when the refresh ran");
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse("it expired, and nothing made a key of the marker");
        (await kit.Db.KeyTimeToLiveAsync(kit.N("k"))).Should().BeNull();
    }

    [Fact]
    public async Task In_S3_a_hash_that_is_nowhere_is_not_refreshed()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");

        (await kit.Client.RefreshAsync("k", Hours(2), Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
    }

    [Fact]
    public async Task In_S4_a_refresh_extends_N_and_a_hash_only_L_holds_is_not_sent_and_L_is_left_untouched()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k", "m");
        await kit.Kit.SetStateAsync("S4");
        await kit.SetAsync(kit.N("k"), Original, TimeSpan.FromMinutes(1));
        await kit.SetAsync(kit.L("m"), Original, TimeSpan.FromMinutes(1));

        (await kit.Client.RefreshAsync("k", Hours(2), Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await kit.Client.RefreshAsync("m", Hours(2), Ct)).Outcome.Should().Be(WriteOutcome.NotSent);

        (await kit.Db.KeyTimeToLiveAsync(kit.N("k")))!.Value.Should().BeGreaterThan(TimeSpan.FromHours(1));
        (await kit.Db.KeyTimeToLiveAsync(kit.L("m")))!.Value.Should().BeLessThanOrEqualTo(TimeSpan.FromMinutes(1));
        (await kit.Kit.ExistsAsync(kit.N("m"))).Should().BeFalse("S4 promotes nothing");
    }

    [Fact]
    public async Task In_S5_a_refresh_is_a_standard_extension_of_N_with_no_fence()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);
        await kit.SetAsync(kit.N("k"), Original, TimeSpan.FromMinutes(1));

        (await kit.Client.RefreshAsync("k", Hours(2), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.Db.KeyTimeToLiveAsync(kit.N("k")))!.Value.Should().BeGreaterThan(TimeSpan.FromHours(1));
        (await kit.Kit.FenceAsync("k")).Should().BeNull();
    }

    [Fact]
    public async Task A_refresh_to_a_life_that_has_passed_is_a_delete_and_one_with_no_resolved_life_is_refused()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S1", nPop: 0);
        await kit.SetAsync(kit.L("k"), Original);

        var unresolved = async () => await kit.Client.RefreshAsync("k", CacheExpiry.Default, Ct);
        await unresolved.Should().ThrowAsync<ArgumentException>();
        (await kit.Client.RefreshAsync("k", CacheExpiry.At(kit.Kit.Clock.ToDateTimeOffset(TimeSpan.FromSeconds(-1))), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    [Fact]
    public async Task A_reverse_state_with_no_write_form_closes_the_refresh()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S2", direction: "rev");
        await kit.SetAsync(kit.L("k"), Original, TimeSpan.FromMinutes(1));

        var refresh = async () => await kit.Client.RefreshAsync("k", Hours(2), Ct);

        await refresh.Should().ThrowAsync<CacheUnavailableException>();
    }

    // Reads go on to L once N ends, so an L that holds older fields must be gone by then.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task In_returning_a_refresh_of_N_leaves_no_older_L_behind_it(bool scripts)
    {
        await using var kit = await ReturningAsync(scripts);

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.Db.KeyTimeToLiveAsync(kit.N("k")))!.Value.Should().BeCloseTo(TimeSpan.FromHours(1), TimeSpan.FromMinutes(1));
        await ExpectAfterStandardEndsAsync(kit);
    }

    [Theory]
    [InlineData("ends", true)]
    [InlineData("ends", false)]
    [InlineData("fails", true)]
    [InlineData("fails", false)]
    public async Task A_refresh_in_returning_that_does_not_reach_N_leaves_a_miss_and_never_the_older_L(string between, bool scripts)
    {
        await using var kit = await ReturningAsync(scripts);
        kit.Kit.Schedule.Hook = async (step, _) =>
        {
            if (step != SchedulePointStep.HashExpire)
            {
                return;
            }

            if (between == "fails")
            {
                throw new TimeoutException("The command was not sent.");
            }

            await kit.Db.KeyDeleteAsync(kit.N("k"));
        };

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(WriteOutcome.Unknown);

        kit.Kit.Schedule.Hook = null;
        await ExpectAfterStandardEndsAsync(kit);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_refresh_in_returning_that_meets_the_next_stage_between_its_steps_keeps_the_hash_of_N(bool scripts)
    {
        await using var kit = await ReturningAsync(scripts);
        var moved = false;
        kit.Kit.Schedule.Hook = async (step, _) =>
        {
            if (step == SchedulePointStep.HashExpire && !moved)
            {
                moved = true;
                await kit.Kit.SetStateAsync("S3", direction: "rev");
            }
        };

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.FieldsAsync(kit.L("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["a"] = "2" });
        (await kit.Db.KeyTimeToLiveAsync(kit.L("k")))!.Value.Should().BeCloseTo(TimeSpan.FromHours(1), TimeSpan.FromMinutes(1));
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    // Reads go past a hash of system fields alone, so L is the hash of the key there too.
    [Theory]
    [InlineData(false, true)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public async Task In_returning_a_refresh_lands_on_the_L_that_reads_serve(bool passedOver, bool scripts)
    {
        await using var kit = await ReturningAsync(scripts);
        await kit.Db.KeyDeleteAsync(kit.N("k"));
        if (passedOver)
        {
            await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["_version_"] = "5" });
        }

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.Db.KeyTimeToLiveAsync(kit.L("k")))!.Value.Should().BeCloseTo(TimeSpan.FromHours(1), TimeSpan.FromMinutes(1));
        (await kit.Client.ReadAsync("k", null, Ct)).Fields!["a"]!.Name.Should().Be("1");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task In_returning_a_refresh_of_N_alone_replaces_no_fence_of_L(bool scripts)
    {
        await using var kit = await ReturningAsync(scripts);
        await kit.Db.KeyDeleteAsync(kit.L("k"));

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.Db.KeyTimeToLiveAsync(kit.N("k")))!.Value.Should().BeCloseTo(TimeSpan.FromHours(1), TimeSpan.FromMinutes(1));
        (await kit.Kit.ExistsAsync(kit.Kit.Names.ReverseFence(kit.L("k")).ToString())).Should().BeFalse();
    }

    [Theory]
    [InlineData("S3", true, false)]
    [InlineData("S3", true, true)]
    [InlineData("S3", false, false)]
    [InlineData("S3", false, true)]
    [InlineData("S4", true, false)]
    [InlineData("S4", true, true)]
    [InlineData("S4", false, false)]
    [InlineData("S4", false, true)]
    public async Task In_copying_and_copied_a_refresh_of_N_leaves_no_older_L_behind_it(string state, bool scripts, bool noOrigin)
    {
        await using var kit = await BothSidesAsync(state, "fwd", scripts, noOrigin);

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        kit.Kit.Schedule.Steps.Should().Equal(SchedulePointStep.ProbeSource, SchedulePointStep.ReadDestinationOnMaster, SchedulePointStep.SourceDelete, SchedulePointStep.HashExpire);
        (await kit.Db.KeyTimeToLiveAsync(kit.N("k")))!.Value.Should().BeCloseTo(TimeSpan.FromHours(1), TimeSpan.FromMinutes(1));
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["a"] = "2" });
        await ExpectAfterStandardEndsAsync(kit);
    }

    [Theory]
    [InlineData("ends", "S3", true, false)]
    [InlineData("ends", "S3", true, true)]
    [InlineData("ends", "S3", false, false)]
    [InlineData("ends", "S3", false, true)]
    [InlineData("ends", "S4", true, false)]
    [InlineData("ends", "S4", true, true)]
    [InlineData("ends", "S4", false, false)]
    [InlineData("ends", "S4", false, true)]
    [InlineData("fails", "S3", true, false)]
    [InlineData("fails", "S3", true, true)]
    [InlineData("fails", "S3", false, false)]
    [InlineData("fails", "S3", false, true)]
    [InlineData("fails", "S4", true, false)]
    [InlineData("fails", "S4", true, true)]
    [InlineData("fails", "S4", false, false)]
    [InlineData("fails", "S4", false, true)]
    public async Task A_refresh_in_copying_and_copied_that_does_not_reach_N_never_leaves_the_older_L(string between, string state, bool scripts, bool noOrigin)
    {
        await using var kit = await BothSidesAsync(state, "fwd", scripts, noOrigin);
        kit.Kit.Schedule.Hook = async (step, _) =>
        {
            if (step != SchedulePointStep.HashExpire)
            {
                return;
            }

            if (between == "fails")
            {
                throw new TimeoutException("The command was not sent.");
            }

            await kit.Db.KeyDeleteAsync(kit.N("k"));
        };

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(WriteOutcome.Unknown);

        kit.Kit.Schedule.Hook = null;
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().Be(between == "fails");
        await ExpectAfterStandardEndsAsync(kit);
    }

    [Theory]
    [InlineData("SourceDelete", "S3", true, false)]
    [InlineData("SourceDelete", "S3", true, true)]
    [InlineData("SourceDelete", "S3", false, false)]
    [InlineData("SourceDelete", "S3", false, true)]
    [InlineData("SourceDelete", "S4", true, false)]
    [InlineData("SourceDelete", "S4", true, true)]
    [InlineData("SourceDelete", "S4", false, false)]
    [InlineData("SourceDelete", "S4", false, true)]
    [InlineData("HashExpire", "S3", true, false)]
    [InlineData("HashExpire", "S3", true, true)]
    [InlineData("HashExpire", "S3", false, false)]
    [InlineData("HashExpire", "S3", false, true)]
    [InlineData("HashExpire", "S4", true, false)]
    [InlineData("HashExpire", "S4", true, true)]
    [InlineData("HashExpire", "S4", false, false)]
    [InlineData("HashExpire", "S4", false, true)]
    public async Task A_refresh_in_copying_and_copied_that_meets_the_next_stage_runs_again_and_keeps_the_hash_of_N(string before, string state, bool scripts, bool noOrigin)
    {
        await using var kit = await BothSidesAsync(state, "fwd", scripts, noOrigin);
        var moved = false;
        kit.Kit.Schedule.Hook = async (step, _) =>
        {
            if (step.ToString() == before && !moved)
            {
                moved = true;
                await kit.Kit.SetStateAsync(state == "S3" ? "S4" : "S3");
            }
        };

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        moved.Should().BeTrue();
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["a"] = "2" });
        (await kit.Db.KeyTimeToLiveAsync(kit.N("k")))!.Value.Should().BeCloseTo(TimeSpan.FromHours(1), TimeSpan.FromMinutes(1));
        await ExpectAfterStandardEndsAsync(kit);
    }

    [Theory]
    [InlineData("S3", true, false)]
    [InlineData("S3", true, true)]
    [InlineData("S3", false, false)]
    [InlineData("S3", false, true)]
    [InlineData("S4", true, false)]
    [InlineData("S4", true, true)]
    [InlineData("S4", false, false)]
    [InlineData("S4", false, true)]
    public async Task In_copying_and_copied_a_refresh_of_N_alone_only_asks_for_L_first(string state, bool scripts, bool noOrigin)
    {
        await using var kit = await BothSidesAsync(state, "fwd", scripts, noOrigin);
        await kit.Db.KeyDeleteAsync(kit.L("k"));

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        kit.Kit.Schedule.Steps.Should().Equal(SchedulePointStep.ProbeSource, SchedulePointStep.HashExpire);
        (await kit.Db.KeyTimeToLiveAsync(kit.N("k")))!.Value.Should().BeCloseTo(TimeSpan.FromHours(1), TimeSpan.FromMinutes(1));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task In_copied_a_refresh_sends_no_other_command_for_a_cache_with_no_residue(bool scripts)
    {
        await using var kit = await BothSidesAsync("S4", "fwd", scripts);
        await kit.Db.KeyDeleteAsync(kit.L("k"));
        kit.Kit.Plane.Residue = false;

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        kit.Kit.Schedule.Steps.Should().Equal(SchedulePointStep.HashExpire);
    }

    [Theory]
    [InlineData("S3", true, false)]
    [InlineData("S3", true, true)]
    [InlineData("S3", false, false)]
    [InlineData("S3", false, true)]
    [InlineData("S4", true, false)]
    [InlineData("S4", true, true)]
    [InlineData("S4", false, false)]
    [InlineData("S4", false, true)]
    public async Task In_copying_and_copied_a_refresh_deletes_no_L_that_only_it_holds(string state, bool scripts, bool noOrigin)
    {
        await using var kit = await BothSidesAsync(state, "fwd", scripts, noOrigin);
        await kit.Db.KeyDeleteAsync(kit.N("k"));

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(state == "S3" ? WriteOutcome.Committed : WriteOutcome.NotSent);

        kit.Kit.Schedule.Steps.Should().NotContain(SchedulePointStep.SourceDelete);
        var held = state == "S3" ? kit.N("k") : kit.L("k");
        (await kit.FieldsAsync(held)).Should().BeEquivalentTo(new Dictionary<string, string> { ["a"] = "1" });
        (await kit.Db.KeyTimeToLiveAsync(held))!.Value.Should().BeCloseTo(TimeSpan.FromHours(state == "S3" ? 1 : 3), TimeSpan.FromMinutes(1));
        (await kit.Kit.ExistsAsync(state == "S3" ? kit.L("k") : kit.N("k"))).Should().BeFalse();
    }

    [Theory]
    [InlineData("S3", true, false)]
    [InlineData("S3", true, true)]
    [InlineData("S3", false, false)]
    [InlineData("S3", false, true)]
    [InlineData("S4", true, false)]
    [InlineData("S4", true, true)]
    [InlineData("S4", false, false)]
    [InlineData("S4", false, true)]
    public async Task In_copying_and_copied_a_refresh_past_N_is_not_sent_and_changes_neither_side(string state, bool scripts, bool noOrigin)
    {
        await using var kit = await BothSidesAsync(state, "fwd", scripts, noOrigin);
        await kit.Db.KeyDeleteAsync(kit.N("k"));
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["_version_"] = "5" }, TimeSpan.FromHours(3));

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(WriteOutcome.NotSent);

        kit.Kit.Schedule.Steps.Should().Equal(SchedulePointStep.ProbeSource, SchedulePointStep.ReadDestinationOnMaster);
        await ExpectUnchangedAsync(kit);
    }

    // A node one stage behind still reads L once N ends.
    [Theory]
    [InlineData(true, false, true)]
    [InlineData(true, false, false)]
    [InlineData(true, true, true)]
    [InlineData(false, false, true)]
    [InlineData(false, true, true)]
    public async Task In_done_before_the_sweep_a_refresh_of_N_leaves_no_older_L(bool expiryOnly, bool noOrigin, bool scripts)
    {
        await using var kit = await BothSidesAsync("S5", "fwd", scripts, noOrigin);

        (await RefreshAsync(kit, expiryOnly)).Outcome.Should().Be(WriteOutcome.Committed);

        List<SchedulePointStep> steps = [SchedulePointStep.ProbeSource, SchedulePointStep.ReadDestinationOnMaster, SchedulePointStep.SourceDelete];
        kit.Kit.Schedule.Steps.Should().Equal(expiryOnly ? [.. steps, SchedulePointStep.HashExpire] : steps);
        kit.Plain.Refreshes.Should().Be(expiryOnly ? 0 : 1);
        kit.Kit.ApplyRules("S4");
        await ExpectAfterStandardEndsAsync(kit);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task In_done_after_the_sweep_a_refresh_does_not_ask_for_L(bool expiryOnly)
    {
        await using var kit = await BothSidesAsync("S5", "fwd", scripts: true);
        await kit.Db.KeyDeleteAsync(kit.L("k"));
        kit.Kit.ApplyRules("S5", swept: true);

        (await RefreshAsync(kit, expiryOnly)).Outcome.Should().Be(WriteOutcome.Committed);

        kit.Kit.Schedule.Steps.Should().Equal(expiryOnly ? [SchedulePointStep.HashExpire] : []);
        kit.Plain.Refreshes.Should().Be(expiryOnly ? 0 : 1);
    }

    [Theory]
    [InlineData("S3", "fwd", false, true)]
    [InlineData("S3", "fwd", false, false)]
    [InlineData("S3", "fwd", true, true)]
    [InlineData("S3", "fwd", true, false)]
    [InlineData("S4", "fwd", false, true)]
    [InlineData("S4", "fwd", false, false)]
    [InlineData("S4", "fwd", true, true)]
    [InlineData("S4", "fwd", true, false)]
    [InlineData("S5", "fwd", false, true)]
    [InlineData("S5", "fwd", false, false)]
    [InlineData("S5", "fwd", true, true)]
    [InlineData("S5", "fwd", true, false)]
    [InlineData("S1", "rev", false, true)]
    [InlineData("S1", "rev", false, false)]
    public async Task A_refresh_beside_an_N_of_another_type_is_not_sent_and_changes_neither_side(string state, string direction, bool noOrigin, bool scripts)
    {
        await using var kit = await BothSidesAsync(state, direction, scripts, noOrigin);
        await kit.Db.KeyDeleteAsync(kit.N("k"));
        await kit.Db.StringSetAsync(kit.N("k"), "text", TimeSpan.FromHours(3));

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(WriteOutcome.NotSent);

        await ExpectUnchangedAsync(kit);
    }

    // With no origin L may be the only copy that this node can read.
    [Theory]
    [InlineData("S3", "fwd", false, true)]
    [InlineData("S3", "fwd", false, false)]
    [InlineData("S3", "fwd", true, true)]
    [InlineData("S3", "fwd", true, false)]
    [InlineData("S4", "fwd", false, true)]
    [InlineData("S4", "fwd", false, false)]
    [InlineData("S4", "fwd", true, true)]
    [InlineData("S4", "fwd", true, false)]
    [InlineData("S5", "fwd", false, true)]
    [InlineData("S5", "fwd", false, false)]
    [InlineData("S5", "fwd", true, true)]
    [InlineData("S5", "fwd", true, false)]
    [InlineData("S1", "rev", false, true)]
    [InlineData("S1", "rev", false, false)]
    public async Task A_refresh_beside_an_N_that_does_not_decode_deletes_L_only_where_an_origin_can_load_it_again(string state, string direction, bool noOrigin, bool scripts)
    {
        await using var kit = await BothSidesAsync(state, direction, scripts, noOrigin);
        await kit.Db.HashSetAsync(kit.N("k"), "a", "junk:x");

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.Db.KeyTimeToLiveAsync(kit.N("k")))!.Value.Should().BeCloseTo(TimeSpan.FromHours(1), TimeSpan.FromMinutes(1));
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().Be(noOrigin);
        if (noOrigin)
        {
            (await kit.FieldsAsync(kit.L("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["a"] = "1" });
            (await kit.Db.KeyTimeToLiveAsync(kit.L("k")))!.Value.Should().BeGreaterThan(TimeSpan.FromHours(2));
        }
    }

    // No read of the hash returns anything from such an L.
    [Theory]
    [InlineData("S3", "fwd", false, true)]
    [InlineData("S3", "fwd", true, true)]
    [InlineData("S4", "fwd", false, true)]
    [InlineData("S4", "fwd", true, true)]
    [InlineData("S5", "fwd", false, true)]
    [InlineData("S1", "rev", false, true)]
    [InlineData("S3", "fwd", false, false)]
    [InlineData("S4", "fwd", false, false)]
    [InlineData("S5", "fwd", false, false)]
    [InlineData("S1", "rev", false, false)]
    public async Task A_refresh_beside_an_L_of_another_type_leaves_it_as_it_is(string state, string direction, bool noOrigin, bool standard)
    {
        await using var kit = await BothSidesAsync(state, direction, scripts: true, noOrigin);
        await kit.Db.KeyDeleteAsync(kit.L("k"));
        await kit.Db.StringSetAsync(kit.L("k"), "text", TimeSpan.FromHours(3));
        if (!standard)
        {
            await kit.Db.KeyDeleteAsync(kit.N("k"));
        }

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(standard ? WriteOutcome.Committed : WriteOutcome.NotSent);

        kit.Kit.Schedule.Steps.Should().Equal(SchedulePointStep.ProbeSource, SchedulePointStep.HashExpire);
        (await kit.Kit.GetAsync(kit.L("k"))).Should().Be("text");
        (await kit.Db.KeyTimeToLiveAsync(kit.L("k")))!.Value.Should().BeGreaterThan(TimeSpan.FromHours(2));
        if (standard)
        {
            (await kit.Db.KeyTimeToLiveAsync(kit.N("k")))!.Value.Should().BeCloseTo(TimeSpan.FromHours(1), TimeSpan.FromMinutes(1));
        }
    }

    [Theory]
    [InlineData("S3")]
    [InlineData("S4")]
    public async Task A_refresh_of_an_N_that_does_not_decode_and_stands_alone_is_done_with_no_origin(string state)
    {
        await using var kit = await BothSidesAsync(state, "fwd", scripts: true, noOrigin: true);
        await kit.Db.KeyDeleteAsync(kit.L("k"));
        await kit.Db.HashSetAsync(kit.N("k"), "a", "junk:x");

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.Db.KeyTimeToLiveAsync(kit.N("k")))!.Value.Should().BeCloseTo(TimeSpan.FromHours(1), TimeSpan.FromMinutes(1));
    }

    // A cached empty hash is the answer of a read, so the L behind it is older.
    [Theory]
    [InlineData("S3", "fwd")]
    [InlineData("S4", "fwd")]
    [InlineData("S1", "rev")]
    public async Task A_refresh_of_a_cached_empty_N_leaves_no_older_L(string state, string direction)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, standardNulls: true);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state, direction: direction);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["_version_"] = "5" }, TimeSpan.FromHours(3));
        await kit.SetAsync(kit.L("k"), new Dictionary<string, string> { ["a"] = "1" }, TimeSpan.FromHours(3));
        (await kit.Client.ReadAsync("k", null, Ct)).Stops.Should().BeTrue();

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        await ExpectAfterStandardEndsAsync(kit);
    }

    // Where an origin can load N again, the first field answers whether a read stops at it.
    [Theory]
    [InlineData("S3", "fwd", false)]
    [InlineData("S4", "fwd", false)]
    [InlineData("S5", "fwd", false)]
    [InlineData("S1", "rev", false)]
    [InlineData("S3", "fwd", true)]
    [InlineData("S4", "fwd", true)]
    public async Task A_refresh_beside_L_reads_all_of_N_only_with_no_origin(string state, string direction, bool noOrigin)
    {
        CallCountingDatabase? calls = null;
        await using var kit = await BothSidesAsync(state, direction, scripts: true, noOrigin, interceptDb: db => CallCountingDatabase.Over(db, out calls));
        await kit.SetAsync(kit.N("k"), Enumerable.Range(0, 2000).ToDictionary(i => $"f{i}", i => $"{i}"));

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        calls!.Of(nameof(IDatabase.CreateTransaction)).Should().Be(noOrigin ? 1 : 0);
        calls.Of(nameof(IDatabase.HashScanAsync)).Should().Be(noOrigin ? 0 : 1);
        await ExpectAfterStandardEndsAsync(kit);
    }

    [Theory]
    [InlineData("S3", "fwd", true)]
    [InlineData("S3", "fwd", false)]
    [InlineData("S1", "rev", true)]
    [InlineData("S1", "rev", false)]
    public async Task A_refresh_whose_L_ends_before_its_delete_still_reaches_N(string state, string direction, bool scripts)
    {
        await using var kit = await BothSidesAsync(state, direction, scripts);
        kit.Kit.Schedule.Hook = async (step, _) =>
        {
            if (step is SchedulePointStep.SourceDelete or SchedulePointStep.Bump)
            {
                await kit.Db.KeyDeleteAsync(kit.L("k"));
            }
        };

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.Db.KeyTimeToLiveAsync(kit.N("k")))!.Value.Should().BeCloseTo(TimeSpan.FromHours(1), TimeSpan.FromMinutes(1));
    }

    // Reads go past a system field alone, so it does not answer for the fields behind it.
    [Theory]
    [InlineData("S3", "fwd")]
    [InlineData("S1", "rev")]
    public async Task A_refresh_beside_L_looks_past_the_system_fields_of_N(string state, string direction)
    {
        await using var kit = await BothSidesAsync(state, direction, scripts: true);
        await kit.Db.KeyDeleteAsync(kit.N("k"));
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["_version_"] = "5" });
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["a"] = "2" });

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        await ExpectAfterStandardEndsAsync(kit);
    }

    // The server may allow the whole read and not the scan.
    [Theory]
    [InlineData("S3", "fwd")]
    [InlineData("S4", "fwd")]
    [InlineData("S5", "fwd")]
    [InlineData("S1", "rev")]
    public async Task A_refresh_beside_L_reads_all_of_N_for_a_user_that_may_not_scan(string state, string direction)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 and REDIS_CONNECTION_STRING to run.");
        await using var limited = await NoScriptConnection.CreateAsync(fixture.ConnectionString!, denied: "-hscan");
        await using var kit = await BothSidesAsync(state, direction, scripts: true, interceptDb: db => limited.Connection.GetDatabase(db.Database));

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        await ExpectAfterStandardEndsAsync(kit);
    }

    // No other failure of the scan says that a whole read would do better.
    [Theory]
    [InlineData("unknown", 1)]
    [InlineData("disabled", 1)]
    [InlineData("lost", 0)]
    [InlineData("loading", 0)]
    public async Task A_refresh_beside_L_reads_all_of_N_only_where_the_scan_is_refused(string failure, int wholeReads)
    {
        CallCountingDatabase? calls = null;
        await using var kit = await BothSidesAsync("S3", "fwd", scripts: true, interceptDb: db => InterceptingProxy.Wrap(CallCountingDatabase.Over(db, out calls), (method, _) => method.Name == nameof(IDatabase.HashScanAsync)
            ? throw Failure(failure)
            : InterceptingProxy.Proceed));

        var refreshed = await kit.Client.RefreshAsync("k", Hours(1), Ct);

        refreshed.Outcome.Should().Be(wholeReads == 1 ? WriteOutcome.Committed : WriteOutcome.NotSent);
        calls!.Of(nameof(IDatabase.CreateTransaction)).Should().Be(wholeReads);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().Be(wholeReads == 0);
    }

    // The type and the delete are one step: another program that puts a key of its own at L meanwhile keeps it.
    [Theory]
    [InlineData("S3", "fwd", true)]
    [InlineData("S3", "fwd", false)]
    [InlineData("S5", "fwd", true)]
    [InlineData("S1", "rev", true)]
    [InlineData("S1", "rev", false)]
    public async Task A_refresh_never_deletes_an_L_that_is_no_hash_any_more(string state, string direction, bool scripts)
    {
        await using var kit = await BothSidesAsync(state, direction, scripts);
        kit.Kit.Schedule.Hook = async (step, _) =>
        {
            if (step is SchedulePointStep.SourceDelete or SchedulePointStep.Bump)
            {
                await kit.Db.StringSetAsync(kit.L("k"), "text");
            }
        };

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.Kit.GetAsync(kit.L("k"))).Should().Be("text");
        (await kit.Db.KeyTimeToLiveAsync(kit.N("k")))!.Value.Should().BeCloseTo(TimeSpan.FromHours(1), TimeSpan.FromMinutes(1));
    }

    // In a cluster each side has its own record, and the one of L can be ahead.
    [Theory]
    [InlineData("S3", "fwd", true)]
    [InlineData("S3", "fwd", false)]
    [InlineData("S4", "fwd", true)]
    [InlineData("S1", "rev", true)]
    [InlineData("S5", "fwd", true)]
    public async Task A_refresh_refused_at_the_delete_of_L_does_not_reach_N(string state, string direction, bool scripts)
    {
        await using var kit = await BothSidesAsync(state, direction, scripts, cluster: true);
        await kit.Db.HashSetAsync(kit.Kit.Names.ControlFor(kit.Kit.Group, kit.L("k")), "id", "ahead");

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(WriteOutcome.NotSent);

        await ExpectUnchangedAsync(kit);
        kit.Kit.Schedule.Steps.Should().NotContain(SchedulePointStep.HashExpire);
    }

    [Theory]
    [InlineData("S3", "fwd")]
    [InlineData("S4", "fwd")]
    [InlineData("S1", "rev")]
    public async Task A_refresh_beside_L_looks_at_N_on_the_master_and_not_on_a_replica_that_is_behind(string state, string direction)
    {
        await using var kit = await BothSidesAsync(state, direction, scripts: true, interceptDb: db => InterceptingProxy.Wrap(db, (method, args) =>
            method.Name == nameof(IDatabase.HashGetAllAsync) && args.Contains(CommandFlags.PreferReplica) ? Task.FromResult<HashEntry[]>([]) : InterceptingProxy.Proceed));

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.Db.KeyTimeToLiveAsync(kit.N("k")))!.Value.Should().BeCloseTo(TimeSpan.FromHours(1), TimeSpan.FromMinutes(1));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(3)]
    public async Task A_refresh_that_deleted_L_keeps_its_budget_of_reruns(int reruns)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, options: new KeyMoveOptions { MaxReruns = reruns });
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        await kit.SetAsync(kit.L("k"), new Dictionary<string, string> { ["a"] = "1" });
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["a"] = "2" });
        var runs = 0;
        kit.Kit.Schedule.Hook = async (step, _) =>
        {
            if (step == SchedulePointStep.HashExpire)
            {
                await kit.Kit.SetStateAsync(++runs % 2 == 0 ? "S3" : "S4");
            }
        };

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(WriteOutcome.Unknown);

        runs.Should().Be(reruns + 1);
    }

    [Fact]
    public async Task A_refresh_whose_L_and_N_end_before_its_steps_is_not_sent()
    {
        await using var kit = await BothSidesAsync("S3", "fwd", scripts: true);
        kit.Kit.Schedule.Hook = async (step, _) =>
        {
            if (step == SchedulePointStep.SourceDelete)
            {
                await kit.Db.KeyDeleteAsync([kit.L("k"), kit.N("k")]);
            }
        };

        (await kit.Client.RefreshAsync("k", Hours(1), Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
    }

    // N ends between the delete of L and the expiry, under the same identity or with the next stage.
    [Theory]
    [InlineData("S5", null, false)]
    [InlineData("S5", null, true)]
    [InlineData("S3", "S4", false)]
    [InlineData("S4", "S5", false)]
    [InlineData("S3", "closed", false)]
    public async Task A_refresh_that_deleted_L_and_then_finds_no_N_is_unknown(string state, string? next, bool withOptions)
    {
        await using var kit = await BothSidesAsync(state, "fwd", scripts: true);
        var expired = false;
        kit.Kit.Schedule.Hook = async (step, _) =>
        {
            if (step == SchedulePointStep.HashExpire && !expired)
            {
                expired = true;
                await kit.Db.KeyDeleteAsync(kit.N("k"));
                if (next is not null)
                {
                    await kit.Kit.SetStateAsync(next == "closed" ? "S4" : next);
                    kit.Kit.Plane.Rules = kit.Kit.Plane.Rules with { Writes = next == "closed" ? WriteRule.FailClosed : WriteRule.Follow };
                }
            }
        };

        kit.Plain.Refreshed = WriteOutcome.NotSent;
        var refreshed = withOptions ? await kit.Client.RefreshAsync("k", Hours(1), null, Ct) : await kit.Client.RefreshAsync("k", Hours(1), Ct);

        expired.Should().Be(!withOptions);
        refreshed.Outcome.Should().Be(WriteOutcome.Unknown);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    [Fact]
    public async Task The_expiry_and_the_presence_of_a_hash_are_read_from_the_side_that_holds_it_with_no_promotion()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k", "m", "none");
        await kit.Kit.SetStateAsync("S3");
        await kit.SetAsync(kit.L("k"), Original, TimeSpan.FromMinutes(10));
        await kit.SetAsync(kit.N("m"), Original);

        (await kit.Client.ExpireTimeAsync("k", Ct)).Should().BeCloseTo(kit.Kit.Clock.ToDateTimeOffset(TimeSpan.FromMinutes(10)), TimeSpan.FromSeconds(30));
        (await kit.Client.ContainsAsync("k", Ct)).Should().BeTrue();
        (await kit.Client.ExpireTimeAsync("m", Ct)).Should().BeNull("no expiry");
        (await kit.Client.ContainsAsync("m", Ct)).Should().BeTrue();
        (await kit.Client.ContainsAsync("none", Ct)).Should().BeFalse();

        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeTrue("a read of the life promotes nothing");
        kit.Kit.Schedule.Steps.Should().NotContain(SchedulePointStep.Capture);
    }

    private static CacheExpiry Hours(int hours) => CacheExpiry.After(TimeSpan.FromHours(hours));

    private static ValueTask<WriteResult> RefreshAsync(KeyMoveHashKit kit, bool expiryOnly) =>
        expiryOnly ? kit.Client.RefreshAsync("k", Hours(1), Ct) : kit.Client.RefreshAsync("k", Hours(1), null, Ct);

    private static async Task ExpectUnchangedAsync(KeyMoveHashKit kit)
    {
        (await kit.FieldsAsync(kit.L("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["a"] = "1" });
        foreach (var side in new[] { kit.L("k"), kit.N("k") })
        {
            (await kit.Db.KeyTimeToLiveAsync(side))!.Value.Should().BeGreaterThan(TimeSpan.FromHours(2));
        }
    }

    private static Exception Failure(string failure) => failure switch
    {
        "unknown" => new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR unknown command 'HSCAN', with args beginning with: 'k'"),
        "disabled" => new RedisCommandException("This operation has been disabled in the command-map and cannot be used: HSCAN"),
        "loading" => new RedisServerException(RedisErrorKind.None, CommandFlags.None, "LOADING Redis is loading the dataset in memory"),
        _ => new RedisConnectionException(ConnectionFailureType.SocketClosed, CommandFlags.None, "The connection is gone."),
    };

    private static async Task ExpectAfterStandardEndsAsync(KeyMoveHashKit kit)
    {
        await kit.Db.KeyDeleteAsync(kit.N("k"));
        (await kit.Client.ReadAsync("k", null, Ct)).Kind.Should().Be(ReadOutcome.Absent);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    private Task<KeyMoveHashKit> ReturningAsync(bool scripts) => BothSidesAsync("S1", "rev", scripts);

    // a=2 on N and the older a=1 on L.
    private async Task<KeyMoveHashKit> BothSidesAsync(string state, string direction, bool scripts, bool noOrigin = false, bool cluster = false, Func<IDatabase, IDatabase>? interceptDb = null)
    {
        var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin, cluster, interceptDb: interceptDb);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state, direction: direction);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["a"] = "2" }, TimeSpan.FromHours(3));
        await kit.SetAsync(kit.L("k"), new Dictionary<string, string> { ["a"] = "1" }, TimeSpan.FromHours(3));
        return kit;
    }
}
