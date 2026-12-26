using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The hash writes, field writes and refreshes of the reverse states.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveReverseHashWriteTests(RedisFixture fixture)
{
    private const string Miss = "miss";
    private const string NextIdentity = "id-next";

    private static readonly Dictionary<string, string> Original = new() { ["a"] = "1", ["b"] = "2", ["c"] = "3" };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task S1_rev_replace_deletes_L_under_the_reverse_fence_then_writes_N_with_a_version(bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S1", direction: "rev");
        await kit.SetAsync(kit.L("k"), Original);
        await kit.Db.StringSetAsync(ReverseFence(kit, "k"), "before");

        var result = await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("x", "9")), Replace(kit.Kit.Clock.ToDateTimeOffset(TimeSpan.FromMinutes(10))), Ct);

        result.Outcome.Should().Be(WriteOutcome.Committed);
        kit.Kit.Schedule.Steps.Should().Equal(SchedulePointStep.Bump, SchedulePointStep.SourceSet);
        (await kit.AllFieldsAsync(kit.N("k"))).Keys.Should().BeEquivalentTo("x", "_version_");
        (await kit.Db.KeyTimeToLiveAsync(kit.N("k")))!.Value.Should().BeGreaterThan(TimeSpan.FromMinutes(9));
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.Db.StringGetAsync(ReverseFence(kit, "k"))).ToString().Should().NotBe("before");
        (await kit.Kit.FenceAsync("k")).Should().BeNull("a reverse write never replaces the forward fence");
    }

    // No read can ask for a field whose name is not UTF-8 or for a system field, so such fields alone do not keep the hash of a cache with no origin.
    [Theory]
    [InlineData("S3", "raw name", true)]
    [InlineData("S3", "raw name", false)]
    [InlineData("S4", "raw name", true)]
    [InlineData("S4", "raw name", false)]
    [InlineData("S3", "system field", true)]
    [InlineData("S3", "system field", false)]
    [InlineData("S4", "system field", true)]
    [InlineData("S3", "one field", true)]
    [InlineData("S4", "one field", true)]
    public async Task S3_and_S4_rev_replace_of_an_unreadable_hash_is_refused_only_while_a_read_can_serve_a_field(string state, string held, bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin: true);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state, direction: "rev");
        var served = held == "one field";
        await kit.Db.HashSetAsync(kit.N("k"), held == "system field" ? [new("_metadata_", "junk")] : [new(new byte[] { 0xFF }, "junk:1"), new("_version_", "5")]);
        if (served)
        {
            await kit.SetAsync(kit.N("k"), Fields("1"));
        }

        await kit.SetAsync(kit.L("k"), new Dictionary<string, string> { ["old"] = "0" });

        var result = await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("x", "9")), Replace(), Ct);

        result.Outcome.Should().Be(served ? WriteOutcome.NotSent : WriteOutcome.Committed);
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().Be(served);
        (await kit.AllFieldsAsync(kit.L("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { [served ? "old" : "x"] = served ? "0" : "9" });
        (await kit.Client.ReadAsync("k", [served ? "a" : "x"], Ct)).Fields!.Values.Single()!.Name.Should().Be(served ? "1" : "9");
    }

    [Theory]
    [InlineData("S3", true, false)]
    [InlineData("S3", false, false)]
    [InlineData("S4", true, false)]
    [InlineData("S4", false, false)]
    [InlineData("S3", true, true)]
    [InlineData("S3", false, true)]
    [InlineData("S4", true, true)]
    [InlineData("S4", false, true)]
    public async Task S3_and_S4_rev_replace_empties_N_then_writes_L_in_its_own_format(string state, bool scripts, bool noOrigin)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state, direction: "rev");
        await kit.SetAsync(kit.N("k"), Original);
        await kit.Db.StringSetAsync(ReverseFence(kit, "k"), "before");

        var result = await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("x", "9")), Replace(kit.Kit.Clock.ToDateTimeOffset(TimeSpan.FromMinutes(10))), Ct);

        result.Outcome.Should().Be(WriteOutcome.Committed);
        SchedulePointStep[] expected = noOrigin
            ? [SchedulePointStep.ProbeSource, SchedulePointStep.Capture, SchedulePointStep.ReadSource, SchedulePointStep.StageHash, SchedulePointStep.Publish, SchedulePointStep.ConfirmDestination, SchedulePointStep.CompareDelete, SchedulePointStep.HashWrite]
            : [SchedulePointStep.SourceDelete, SchedulePointStep.FenceObserve, SchedulePointStep.HashWrite];
        kit.Kit.Schedule.Steps.Should().Equal(expected, "the only copy is moved back before it is replaced");
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.AllFieldsAsync(kit.L("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["x"] = "9" }, "the in-place side keeps no system field");
        (await kit.Db.KeyTimeToLiveAsync(kit.L("k")))!.Value.Should().BeGreaterThan(TimeSpan.FromMinutes(9));
        var fence = ReverseFence(kit, "k");
        (await kit.Kit.ExistsAsync(fence)).Should().BeTrue();
        (await kit.Db.StringGetAsync(fence)).ToString().Should().NotBeNullOrEmpty().And.NotBe("before");
        (await kit.Kit.FenceAsync("k")).Should().BeNull();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task S1_rev_key_delete_deletes_L_under_the_reverse_fence_then_N(bool scripts)
    {
        await using var kit = await ReturningAsync(scripts);
        await kit.SetAsync(kit.N("k"), Original);

        (await kit.Client.RemoveAsync("k", Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        kit.Kit.Schedule.Steps.Should().Equal(SchedulePointStep.Bump, SchedulePointStep.SourceDelete);
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.Kit.ExistsAsync(ReverseFence(kit, "k"))).Should().BeTrue();
    }

    // The second step reaches N in another slot than the fence, so no retry of it could be refused for a newer write.
    [Theory]
    [InlineData(false, true)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public async Task S1_rev_hash_call_that_loses_its_second_step_has_deleted_L_and_is_never_retried(bool delete, bool scripts)
    {
        await using var kit = await ReturningAsync(scripts);
        await kit.SetAsync(kit.N("k"), Original);

        await LoseStepAsync(kit, 2, () => delete ? RemoveAsync(kit.Client) : ReplaceAsync(kit.Client, "2"));

        kit.Client.Retries.Count.Should().Be(0);
        await kit.Client.Retries.RunDueAsync(all: true);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(Original);
        (await kit.Db.StringGetAsync(ReverseFence(kit, "k"))).ToString().Should().MatchRegex("^[0-9a-f]{32}$");
    }

    [Theory]
    [InlineData("S3", true, false)]
    [InlineData("S4", false, false)]
    [InlineData("S3", true, true)]
    [InlineData("S3", false, true)]
    [InlineData("S4", true, true)]
    [InlineData("S4", false, true)]
    public async Task S3_and_S4_rev_key_delete_deletes_N_then_L_under_the_reverse_fence(string state, bool scripts, bool noOrigin)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state, direction: "rev");
        await kit.SetAsync(kit.N("k"), Original);
        await kit.SetAsync(kit.L("k"), Original);

        (await kit.Client.RemoveAsync("k", Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        kit.Kit.Schedule.Steps.Should().Equal(SchedulePointStep.SourceDelete, SchedulePointStep.FenceObserve, SchedulePointStep.Bump);
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.Kit.ExistsAsync(ReverseFence(kit, "k"))).Should().BeTrue();
    }

    [Fact]
    public async Task A_replace_with_no_fields_in_a_reverse_state_is_a_delete_of_the_key()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3", direction: "rev");
        await kit.SetAsync(kit.N("k"), Original);
        await kit.SetAsync(kit.L("k"), Original);

        (await kit.Client.SetAsync("k", KeyMoveHashKit.Items(), Replace(), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    [Theory]
    [InlineData("merge")]
    [InlineData("fields")]
    public async Task S1_rev_refuses_a_field_write_as_the_reverse_barrier_and_stores_nothing(string how)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        using var meter = new MeterCollector(kit.Kit.Cid);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S1", direction: "rev");
        await kit.SetAsync(kit.L("k"), Original);

        var result = how == "merge"
            ? await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("d", "4")), Merge(), Ct)
            : await kit.Client.RemoveFieldsAsync("k", ["a"], Ct);

        result.Outcome.Should().Be(WriteOutcome.NotSent);
        meter.Count(RouterTelemetry.KeyMoveMergeBlocked, "reason", "reverse_barrier").Should().Be(1);
        kit.Kit.Schedule.Steps.Should().BeEmpty();
        (await kit.FieldsAsync(kit.L("k"))).Should().BeEquivalentTo(Original);
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    [Theory]
    [InlineData("replace")]
    [InlineData("replace with metadata")]
    [InlineData("delete")]
    [InlineData("merge")]
    [InlineData("fields")]
    public async Task Returning_is_closed_for_hash_writes_of_a_NoOrigin_cache(string how)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S1", direction: "rev");
        await kit.SetAsync(kit.L("k"), Original);
        await kit.SetAsync(kit.N("k"), Original);

        var write = how switch
        {
            "replace" => async () => await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("x", "9")), Replace(), Ct),
            "replace with metadata" => async () => await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("x", "9")), new HashWriteOptions(HashCacheSetOption.KeyReplace, null, new Dictionary<string, string?> { ["owner"] = "me" }), Ct),
            "delete" => async () => await kit.Client.RemoveAsync("k", Ct),
            "merge" => async () => await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("d", "4")), Merge(), Ct),
            _ => (Func<Task<WriteResult>>)(async () => await kit.Client.RemoveFieldsAsync("k", ["a"], Ct)),
        };

        await write.Should().ThrowAsync<CacheUnavailableException>();
        (await kit.FieldsAsync(kit.L("k"))).Should().BeEquivalentTo(Original);
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(Original);
        kit.Kit.Schedule.Steps.Should().BeEmpty();
    }

    [Theory]
    [InlineData("S3", false)]
    [InlineData("S4", false)]
    [InlineData("S3", true)]
    [InlineData("S4", true)]
    public async Task Metadata_is_refused_where_a_reverse_write_lands_on_an_in_place_format_that_cannot_hold_it(string state, bool noOrigin)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: noOrigin);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state, direction: "rev");
        await kit.SetAsync(kit.N("k"), Original);
        var metadata = new Dictionary<string, string?> { ["owner"] = "me" };

        using var meters = new MeterCollector(kit.Kit.Cid);

        var refused = await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("a", "1")), new HashWriteOptions(HashCacheSetOption.KeyReplace, null, metadata), Ct);

        refused.Outcome.Should().Be(WriteOutcome.NotSent);
        meters.Count(RouterTelemetry.KeyMoveMemberRefused, "reason", RouterTelemetry.RefusedHashMetadata).Should().Be(1);
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(Original, "a refused write changes nothing");
    }

    [Fact]
    public async Task S1_rev_keeps_metadata_because_the_write_lands_on_N()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S1", direction: "rev");
        var metadata = new Dictionary<string, string?> { ["owner"] = "me" };

        (await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("a", "1")), new HashWriteOptions(HashCacheSetOption.KeyReplace, null, metadata), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.AllFieldsAsync(kit.N("k"))).Should().ContainKey("_metadata_");
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_failed_reverse_hash_write_is_retried_under_the_reverse_fence_it_observed(bool scripts, bool fenceMoved)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts);
        using var meter = new MeterCollector(kit.Kit.Cid);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3", direction: "rev");
        await kit.SetAsync(kit.N("k"), Original);
        await kit.Db.StringSetAsync(ReverseFence(kit, "k"), "token-before");
        kit.Kit.Schedule.Hook = (step, _) =>
        {
            if (step == SchedulePointStep.HashWrite)
            {
                kit.Kit.Connected = false;
            }

            return Task.CompletedTask;
        };

        (await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("x", "9")), Replace(), Ct)).Outcome.Should().Be(WriteOutcome.Unknown);
        kit.Client.Retries.IsPending("k").Should().BeTrue();

        kit.Kit.Schedule.Hook = null;
        kit.Kit.Connected = true;
        if (fenceMoved)
        {
            await kit.SetAsync(kit.L("k"), Original);
            await kit.Db.StringSetAsync(ReverseFence(kit, "k"), "newer");
        }

        await kit.Client.Retries.RunDueAsync(all: true);

        kit.Client.Retries.Count.Should().Be(0);
        var expected = fenceMoved ? Original : new Dictionary<string, string> { ["x"] = "9" };
        (await kit.FieldsAsync(kit.L("k"))).Should().BeEquivalentTo(expected);
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        meter.Count(RouterTelemetry.KeyMoveRetrySuperseded).Should().Be(fenceMoved ? 1 : 0);
    }

    [Theory]
    [InlineData("S3")]
    [InlineData("S4")]
    public async Task A_failed_reverse_key_delete_is_retried_and_a_moved_fence_supersedes_it(string state)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k", "m");
        await kit.Kit.SetStateAsync(state, direction: "rev");
        await kit.SetAsync(kit.L("k"), Original);
        await kit.SetAsync(kit.L("m"), Original);
        await FailAtBumpAsync(kit, "k");
        await kit.Client.Retries.RunDueAsync(all: true);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();

        await FailAtBumpAsync(kit, "m");
        await kit.Db.StringSetAsync(ReverseFence(kit, "m"), "newer");
        await kit.Client.Retries.RunDueAsync(all: true);

        kit.Client.Retries.Count.Should().Be(0);
        (await kit.FieldsAsync(kit.L("m"))).Should().BeEquivalentTo(Original, "a newer writer moved the fence");
    }

    [Theory]
    [InlineData("S3", true, false)]
    [InlineData("S3", false, false)]
    [InlineData("S4", true, false)]
    [InlineData("S3", true, true)]
    [InlineData("S3", false, true)]
    [InlineData("S4", true, true)]
    public async Task A_reverse_merge_where_N_holds_no_hash_merges_into_L_under_the_reverse_fence(string state, bool scripts, bool noOrigin)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state, direction: "rev");
        await kit.SetAsync(kit.L("k"), Original);
        await kit.Db.StringSetAsync(ReverseFence(kit, "k"), "before");

        (await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("d", "4")), Merge(), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.AllFieldsAsync(kit.L("k"))).Should().BeEquivalentTo(new Dictionary<string, string>(Original) { ["d"] = "4" });
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.Db.StringGetAsync(ReverseFence(kit, "k"))).ToString().Should().NotBe("before");
    }

    [Theory]
    [InlineData("S4", "reverse_residue", "2", false)]
    [InlineData("S4", "reverse_residue", "junk:x", false)]
    [InlineData("S4", "reverse_residue", "2", true)]
    [InlineData("S4", "reverse_residue", "junk:x", true)]
    public async Task A_reverse_merge_while_N_holds_the_hash_is_blocked_and_changes_nothing(string state, string reason, string value, bool noOrigin)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: noOrigin);
        using var meter = new MeterCollector(kit.Kit.Cid);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state, direction: "rev");
        var held = new Dictionary<string, string> { ["a"] = "1", ["b"] = value };
        await kit.SetAsync(kit.N("k"), held);

        (await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("d", "4")), Merge(), Ct)).Outcome.Should().Be(WriteOutcome.NotSent);

        meter.Count(RouterTelemetry.KeyMoveMergeBlocked, "reason", reason).Should().Be(1);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse("a partial L would hide the fields of N");
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(held);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task S3_rev_field_delete_moves_the_hash_back_then_deletes_the_field_of_L_under_the_reverse_fence(bool scripts, bool noOrigin)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3", direction: "rev");
        await kit.SetAsync(kit.N("k"), Original);
        await kit.SetAsync(kit.L("k"), new Dictionary<string, string> { ["old"] = "0" });
        await kit.Db.StringSetAsync(ReverseFence(kit, "k"), "before");

        (await kit.Client.RemoveFieldsAsync("k", ["a"], Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        kit.Kit.Schedule.Steps.Should().StartWith(SchedulePointStep.ProbeSource).And.Contain(SchedulePointStep.Publish).And.EndWith(SchedulePointStep.HashDelete);
        kit.Kit.Schedule.Steps.Should().NotContain(SchedulePointStep.SourceDelete, "a field of N is never deleted on its own");
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.FieldsAsync(kit.L("k"))).Keys.Should().BeEquivalentTo("b", "c");
        (await kit.Db.StringGetAsync(ReverseFence(kit, "k"))).ToString().Should().NotBe("before");
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task S4_rev_field_delete_deletes_the_field_of_L_and_is_not_sent_while_N_holds_the_hash(bool residue, bool noOrigin)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: noOrigin);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S4", direction: "rev");
        await kit.SetAsync(kit.L("k"), Original);
        if (residue)
        {
            await kit.SetAsync(kit.N("k"), Original);
        }

        (await kit.Client.RemoveFieldsAsync("k", ["a"], Ct)).Outcome.Should().Be(residue ? WriteOutcome.NotSent : WriteOutcome.Committed);

        if (residue)
        {
            kit.Kit.Schedule.Steps.Should().Equal(SchedulePointStep.ProbeSource);
            (await kit.FieldsAsync(kit.L("k"))).Should().BeEquivalentTo(Original);
            (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(Original);
        }
        else
        {
            kit.Kit.Schedule.Steps.Should().Equal(SchedulePointStep.ProbeSource, SchedulePointStep.HashDelete);
            (await kit.FieldsAsync(kit.L("k"))).Keys.Should().BeEquivalentTo("b", "c");
        }
    }

    [Theory]
    [InlineData("S1", "N", false)]
    [InlineData("S1", "L", false)]
    [InlineData("S3", "L", false)]
    [InlineData("S4", "L", false)]
    [InlineData("S3", "L", true)]
    [InlineData("S4", "L", true)]
    public async Task A_reverse_refresh_extends_the_side_that_holds_the_hash(string state, string side, bool noOrigin)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: noOrigin);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state, direction: "rev");
        var holder = side == "N" ? kit.N("k") : kit.L("k");
        await kit.SetAsync(holder, Original, TimeSpan.FromMinutes(1));

        (await kit.Client.RefreshAsync("k", CacheExpiry.After(TimeSpan.FromMinutes(30)), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.Db.KeyTimeToLiveAsync(holder))!.Value.Should().BeGreaterThan(TimeSpan.FromMinutes(29));
    }

    [Theory]
    [InlineData("S1")]
    [InlineData("S3")]
    [InlineData("S4")]
    public async Task A_reverse_refresh_of_a_key_that_neither_side_holds_is_not_sent(string state)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state, direction: "rev");

        (await kit.Client.RefreshAsync("k", CacheExpiry.After(TimeSpan.FromMinutes(30)), Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
    }

    [Theory]
    [InlineData(KeyMoveStates.Preparing)]
    [InlineData(KeyMoveStates.Copying)]
    public async Task A_reverse_refresh_that_carries_metadata_is_refused_without_changing_the_expiry(string state)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state, direction: "rev");
        var key = kit.L("k");
        var deadline = kit.Kit.Clock.GetUtcNow().AddMinutes(1);
        await kit.SetAsync(key, Original, deadline);

        using var meters = new MeterCollector(kit.Kit.Cid);

        var refused = await kit.Client.RefreshAsync("k", CacheExpiry.After(TimeSpan.FromMinutes(30)), new Dictionary<string, string?> { ["owner"] = "me" }, Ct);

        refused.Outcome.Should().Be(WriteOutcome.NotSent);
        await RedisFixture.AssertExpiryAsync(kit.Db, key, deadline);
        meters.Count(RouterTelemetry.KeyMoveMemberRefused, "reason", RouterTelemetry.RefusedHashMetadata).Should().Be(1);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_NoOrigin_refresh_is_closed_in_returning(bool withMetadata)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S1", direction: "rev");
        var key = kit.L("k");
        var deadline = kit.Kit.Clock.GetUtcNow().AddMinutes(1);
        await kit.SetAsync(key, Original, deadline);

        var requestedExpiry = CacheExpiry.After(TimeSpan.FromMinutes(30));
        var refresh = async () => withMetadata
            ? await kit.Client.RefreshAsync("k", requestedExpiry, new Dictionary<string, string?> { ["owner"] = "me" }, Ct)
            : await kit.Client.RefreshAsync("k", requestedExpiry, Ct);

        await refresh.Should().ThrowAsync<CacheUnavailableException>();
        await RedisFixture.AssertExpiryAsync(kit.Db, key, deadline);
    }

    [Theory]
    [InlineData("S1", "rev", 0)]
    [InlineData("S3", "rev", 1)]
    [InlineData("S4", "rev", 1)]
    [InlineData("S1", "fwd", 1)]
    [InlineData("S2", "fwd", 1)]
    public async Task A_fill_with_metadata_is_refused_in_a_closed_cache_or_a_format_without_metadata(string state, string direction, int refusals)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: direction == "rev");
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state, direction: direction);
        var options = new HashWriteOptions(HashCacheSetOption.KeyReplace, null, new Dictionary<string, string?> { ["owner"] = "me" });

        using var meters = new MeterCollector(kit.Kit.Cid);

        var fill = async () => await kit.Client.FillAsync("k", KeyMoveHashKit.Items(("a", "1")), options, null, Ct);

        await fill.Should().ThrowAsync<CacheUnavailableException>();
        meters.Count(RouterTelemetry.KeyMoveMemberRefused, "reason", RouterTelemetry.RefusedHashMetadata).Should().Be(refusals);
    }

    // The replace loses its connection before one of its two steps, and then the life of the new hash ends.
    [Theory]
    [InlineData("S1", 1, true)]
    [InlineData("S1", 1, false)]
    [InlineData("S1", 2, true)]
    [InlineData("S1", 2, false)]
    [InlineData("S3", 1, true)]
    [InlineData("S3", 1, false)]
    [InlineData("S3", 2, true)]
    [InlineData("S3", 2, false)]
    public async Task No_hash_read_goes_back_after_a_returning_replace_that_failed_when_the_life_of_the_new_hash_ends(string at, int failed, bool scripts)
    {
        await using var kit = await ReturningAsync(scripts);
        var reads = new List<string>();
        await LoseStepAsync(kit, failed, () => ReplaceAsync(kit.Client, "2"));
        await kit.Client.Retries.RunDueAsync(all: true);
        await ReadAsync(kit, reads);
        await MoveOnAsync(kit, at);

        await kit.Db.KeyDeleteAsync(kit.N("k"));
        await ReadAsync(kit, reads);

        ExpectNoOlderRead(reads);
    }

    // The replace loses its second step, and then the key is deleted, by a delete that may lose its own second step.
    [Theory]
    [InlineData("S1", false, true)]
    [InlineData("S1", false, false)]
    [InlineData("S1", true, true)]
    [InlineData("S1", true, false)]
    [InlineData("S3", false, true)]
    [InlineData("S3", false, false)]
    [InlineData("S3", true, true)]
    [InlineData("S3", true, false)]
    public async Task No_hash_read_goes_back_when_the_key_is_deleted_after_a_returning_replace_that_failed(string at, bool deleteFails, bool scripts)
    {
        await using var kit = await ReturningAsync(scripts);
        var reads = new List<string>();
        await LoseStepAsync(kit, 2, () => ReplaceAsync(kit.Client, "2"));
        await kit.Client.Retries.RunDueAsync(all: true);
        await ReadAsync(kit, reads);
        await MoveOnAsync(kit, at);

        var steps = 0;
        kit.Kit.Schedule.Hook = async (step, _) =>
        {
            if (IsWriteStep(step) && ++steps == 2)
            {
                await ReadAsync(kit, reads);
                kit.Kit.Connected = !deleteFails;
            }
        };
        var result = await kit.Client.RemoveAsync("k", Ct);
        Reconnect(kit);
        await kit.Client.Retries.RunDueAsync(all: true);
        await ReadAsync(kit, reads);

        result.Outcome.Should().Be(deleteFails ? WriteOutcome.Unknown : WriteOutcome.Committed);
        ExpectNoOlderRead(reads);
        reads[^1].Should().Be(Miss);
    }

    // No failure: the group moves to copying-back between the two steps, and the gate of the node may learn it only from the server's refusal.
    [Theory]
    [InlineData(false, true, true)]
    [InlineData(false, true, false)]
    [InlineData(false, false, true)]
    [InlineData(false, false, false)]
    [InlineData(true, true, true)]
    [InlineData(true, true, false)]
    [InlineData(true, false, true)]
    [InlineData(true, false, false)]
    public async Task A_returning_hash_call_runs_again_when_the_group_moves_on_between_its_steps(bool delete, bool known, bool scripts)
    {
        await using var kit = await ReturningAsync(scripts);
        var reads = new List<string>();
        var steps = 0;
        kit.Kit.Schedule.Hook = async (step, _) =>
        {
            if (!IsWriteStep(step))
            {
                return;
            }

            // A read in copying-back repairs the key, so this one reads only where the older copy could show.
            if (step is SchedulePointStep.Bump or SchedulePointStep.HashWrite)
            {
                await ReadAsync(kit, reads);
            }

            if (++steps == 2)
            {
                await CopyBackAsync(kit, known);
            }
        };

        var result = await (delete ? RemoveAsync(kit.Client) : ReplaceAsync(kit.Client, "2"));
        kit.Kit.Schedule.Hook = null;
        await ReadAsync(kit, reads);

        result.Outcome.Should().Be(WriteOutcome.Committed);
        kit.Kit.Plane.CatchUps.Should().Be(known ? 0 : 1);
        kit.Client.Retries.Count.Should().Be(0);
        ExpectNoOlderRead(reads);
        reads[^1].Should().Be(delete ? Miss : "2");
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().Be(!delete);
    }

    // The node finds no newer state, or a closed one: L is gone and the new hash is nowhere, so the answer is Unknown and never NotSent.
    [Theory]
    [InlineData(false, false, true)]
    [InlineData(false, false, false)]
    [InlineData(true, false, true)]
    [InlineData(true, false, false)]
    [InlineData(false, true, true)]
    [InlineData(true, true, true)]
    public async Task A_returning_hash_call_refused_at_its_second_step_is_unknown_while_it_cannot_run_again(bool delete, bool closed, bool scripts)
    {
        await using var kit = await ReturningAsync(scripts);
        await kit.SetAsync(kit.N("k"), Fields("1"));
        var steps = 0;
        kit.Kit.Schedule.Hook = async (step, _) =>
        {
            if (IsWriteStep(step) && ++steps == 2)
            {
                await kit.Kit.AdvanceRecordsAsync("k", kit.Kit.Ep + 1, NextIdentity);
            }
        };
        kit.Kit.Plane.CatchingUp = () =>
        {
            if (closed)
            {
                kit.Kit.Plane.Rules = kit.Kit.Plane.Rules with { Writes = WriteRule.FailClosed };
            }

            return Task.CompletedTask;
        };

        var result = await (delete ? RemoveAsync(kit.Client) : ReplaceAsync(kit.Client, "2"));

        result.Outcome.Should().Be(WriteOutcome.Unknown);
        kit.Kit.Plane.CatchUps.Should().Be(1);
        kit.Client.Retries.Count.Should().Be(0);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(Fields("1"));
    }

    [Theory]
    [InlineData("S1", false, true)]
    [InlineData("S1", false, false)]
    [InlineData("S1", true, true)]
    [InlineData("S1", true, false)]
    [InlineData("S3", false, true)]
    [InlineData("S3", false, false)]
    [InlineData("S3", true, true)]
    [InlineData("S3", true, false)]
    public async Task A_newer_replace_of_another_node_survives_a_returning_hash_call_that_ended_unknown(string at, bool delete, bool scripts)
    {
        await using var kit = await ReturningAsync(scripts);
        var peer = kit.CreatePeer();
        await LoseStepAsync(kit, 2, () => delete ? RemoveAsync(kit.Client) : ReplaceAsync(kit.Client, "2"));
        kit.Client.Retries.Count.Should().Be(0, "a late write of N could replace or remove the newer one");
        await MoveOnAsync(kit, at);
        (await ReplaceAsync(peer, "3")).Outcome.Should().Be(WriteOutcome.Committed);

        await kit.Client.Retries.RunDueAsync(all: true);

        (await kit.Client.ReadAsync("k", null, Ct)).Fields!["a"].Should().Be(new Item("3"));
    }

    // The hash carries an absolute expiry, so a replace whose deadline passes on the way still ends both older copies.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_returning_replace_whose_deadline_passed_before_its_first_step_leaves_no_older_copy(bool scripts)
    {
        await using var kit = await ReturningAsync(scripts);
        await kit.SetAsync(kit.N("k"), Fields("0"));
        var advanced = false;
        kit.Kit.Schedule.Hook = (step, _) =>
        {
            if (step == SchedulePointStep.Bump && !advanced)
            {
                advanced = true;
                ((ObservedClock)kit.Kit.Clock).Manual.Advance(TimeSpan.FromMinutes(1));
            }

            return Task.CompletedTask;
        };

        var result = await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("a", "2")), Replace(kit.Kit.Clock.GetUtcNow().AddMinutes(1)), Ct);

        advanced.Should().BeTrue();
        result.Outcome.Should().Be(WriteOutcome.Committed);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.FieldsAsync(kit.N("k"))).Should().NotBeEquivalentTo(Fields("0"));
    }

    // The group is off when the call sends its first or its second step, and the plain path does not send the write.
    [Theory]
    [InlineData(false, 1)]
    [InlineData(false, 2)]
    [InlineData(true, 1)]
    [InlineData(true, 2)]
    public async Task A_returning_hash_call_that_ends_on_the_plain_path_is_refused_only_when_nothing_changed(bool delete, int refused)
    {
        await using var kit = await ReturningAsync(scripts: true);
        kit.Plain.NextWrite = WriteOutcome.NotSent;
        TurnOffAt(kit, refused);

        var result = await (delete ? RemoveAsync(kit.Client) : ReplaceAsync(kit.Client, "2"));

        result.Outcome.Should().Be(refused == 1 ? WriteOutcome.NotSent : WriteOutcome.Unknown);
        (kit.Plain.Sets + kit.Plain.Removes).Should().Be(1);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().Be(refused == 1);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_returning_hash_call_that_deleted_L_is_unknown_when_the_plain_path_throws(bool delete)
    {
        await using var kit = await ReturningAsync(scripts: true);
        kit.Plain.WriteFault = new NotSupportedException("metadata");
        TurnOffAt(kit, 2);

        (await (delete ? RemoveAsync(kit.Client) : ReplaceAsync(kit.Client, "2"))).Outcome.Should().Be(WriteOutcome.Unknown);
    }

    [Fact]
    public async Task A_returning_hash_call_that_deleted_L_still_throws_the_cancellation_of_its_caller_on_the_plain_path()
    {
        await using var kit = await ReturningAsync(scripts: true);
        using var caller = new CancellationTokenSource();
        kit.Plain.Entered = caller.Cancel;
        kit.Plain.WriteFault = new OperationCanceledException(caller.Token);
        TurnOffAt(kit, 2);

        await FluentActions.Awaiting(async () => await kit.Client.RemoveAsync("k", caller.Token)).Should().ThrowAsync<OperationCanceledException>();

        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    [Fact]
    public async Task A_replace_that_ends_in_a_closed_state_after_its_first_step_answers_unknown()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3", direction: "rev");
        await kit.SetAsync(kit.N("k"), Original);
        kit.Kit.Schedule.Hook = async (step, _) =>
        {
            if (step == SchedulePointStep.HashWrite)
            {
                kit.Kit.Schedule.Hook = null;
                await kit.Kit.SetStateAsync("S5", direction: "rev");
            }
        };

        (await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("x", "9")), Replace(), Ct)).Outcome.Should().Be(WriteOutcome.Unknown, "the standard hash is gone, so the call cannot say that nothing was sent");
    }

    // The state moves on between the steps, and the connection is lost before the write runs again.
    [Theory]
    [InlineData("fwd")]
    [InlineData("rev")]
    public async Task A_replace_that_cannot_run_again_after_its_first_step_answers_unknown(string direction)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3", direction: direction);
        await kit.SetAsync(direction == "rev" ? kit.N("k") : kit.L("k"), Original);
        kit.Kit.Schedule.Hook = async (step, nth) =>
        {
            if (step == SchedulePointStep.HashWrite)
            {
                await kit.Kit.SetStateAsync("S4", direction: direction);
            }

            kit.Kit.Connected = step != SchedulePointStep.SourceDelete || nth == 1;
        };

        (await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("x", "9")), Replace(), Ct)).Outcome.Should().Be(WriteOutcome.Unknown, "the old hash is gone, so the call cannot say that nothing was sent");
    }

    // The standard key serves other live versions as well, and each has an in-place key of its own.
    [Theory]
    [InlineData("S3")]
    [InlineData("S4")]
    public async Task A_cache_with_no_origin_whose_versions_share_a_standard_key_keeps_it_and_takes_no_write(string state)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state, direction: "rev");
        await kit.SetAsync(kit.N("k"), Original);
        kit.Kit.Plane.CanShare = _ => true;

        var set = async () => await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("x", "9")), Replace(), Ct);
        var remove = async () => await kit.Client.RemoveAsync("k", Ct);
        var removeFields = async () => await kit.Client.RemoveFieldsAsync("k", ["a"], Ct);
        var refresh = async () => await kit.Client.RefreshAsync("k", CacheExpiry.At(kit.Kit.Clock.GetUtcNow().AddMinutes(5)), Ct);

        await set.Should().ThrowAsync<CacheUnavailableException>();
        await remove.Should().ThrowAsync<CacheUnavailableException>();
        await removeFields.Should().ThrowAsync<CacheUnavailableException>();
        await refresh.Should().ThrowAsync<CacheUnavailableException>();
        (await kit.Client.ReadAsync("k", null, Ct)).Fields!.Keys.Should().BeEquivalentTo(Original.Keys);
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(Original);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    // The bump of a key delete is lost: the call is unknown and a retry waits for it, over the fence in force before it.
    private static async Task FailAtBumpAsync(KeyMoveHashKit kit, string key)
    {
        await kit.Db.StringSetAsync(ReverseFence(kit, key), "token-before");
        kit.Kit.Schedule.Hook = (step, _) =>
        {
            if (step == SchedulePointStep.Bump)
            {
                kit.Kit.Connected = false;
            }

            return Task.CompletedTask;
        };

        (await kit.Client.RemoveAsync(key, Ct)).Outcome.Should().Be(WriteOutcome.Unknown);
        kit.Kit.Schedule.Hook = null;
        kit.Kit.Connected = true;
        kit.Client.Retries.IsPending(key).Should().BeTrue();
    }

    // The move ends before the n-th write step of the call.
    private static void TurnOffAt(KeyMoveHashKit kit, int nth)
    {
        var steps = 0;
        kit.Kit.Schedule.Hook = (step, _) => IsWriteStep(step) && ++steps == nth ? kit.Kit.SetStateAsync(KeyMoveStates.Off) : Task.CompletedTask;
    }

    private static bool IsWriteStep(SchedulePointStep step) =>
        step is SchedulePointStep.SourceSet or SchedulePointStep.SourceDelete or SchedulePointStep.Bump or SchedulePointStep.HashWrite;

    private static async Task<WriteResult> ReplaceAsync(KeyMoveHashClient<Item> client, string value) => await client.SetAsync("k", KeyMoveHashKit.Items(("a", value)), Replace(), Ct);

    private static async Task<WriteResult> RemoveAsync(KeyMoveHashClient<Item> client) => await client.RemoveAsync("k", Ct);

    // The connection is lost before the n-th write step of the call and is back after it.
    private static async Task LoseStepAsync(KeyMoveHashKit kit, int nth, Func<Task<WriteResult>> call)
    {
        var steps = 0;
        kit.Kit.Schedule.Hook = (step, _) =>
        {
            kit.Kit.Connected &= !IsWriteStep(step) || ++steps != nth;
            return Task.CompletedTask;
        };
        (await call()).Outcome.Should().Be(nth == 1 ? WriteOutcome.NotSent : WriteOutcome.Unknown);
        Reconnect(kit);
    }

    private static void Reconnect(KeyMoveHashKit kit)
    {
        kit.Kit.Schedule.Hook = null;
        kit.Kit.Connected = true;
    }

    private static Task MoveOnAsync(KeyMoveHashKit kit, string state) =>
        state == "S1" ? Task.CompletedTask : kit.Kit.SetStateAsync(state, direction: "rev");

    // The records move to copying-back. The gate of the node moves with them, or the node reads the state only when a script refuses it.
    private static async Task CopyBackAsync(KeyMoveHashKit kit, bool known)
    {
        if (known)
        {
            await kit.Kit.SetStateAsync("S3", direction: "rev");
            return;
        }

        var next = kit.Kit.Ep + 1;
        await kit.Kit.AdvanceRecordsAsync("k", next, NextIdentity);
        kit.Kit.Plane.CatchingUp = () =>
        {
            kit.Kit.Learn(next, NextIdentity, "S3", "rev");
            return Task.CompletedTask;
        };
    }

    private static async Task ReadAsync(KeyMoveHashKit kit, List<string> reads)
    {
        var read = await kit.Client.ReadAsync("k", null, Ct);
        reads.Add(read.Kind == ReadOutcome.Found ? read.Fields!["a"]!.Name : Miss);
    }

    // Once a read returned the new hash, no later read returns the older one. A miss is always allowed.
    private static void ExpectNoOlderRead(IReadOnlyList<string> reads) =>
        reads.SkipWhile(read => read != "2").Should().NotContain("1", "the reads were {0}", string.Join(", ", reads));

    private static Dictionary<string, string> Fields(string value) => new() { ["a"] = value };

    private static string ReverseFence(KeyMoveHashKit kit, string key) => kit.Kit.Names.ReverseFence(kit.L(key)).ToString();

    private static HashWriteOptions Replace(DateTimeOffset? deadline = null) => new(HashCacheSetOption.KeyReplace, deadline);

    private static HashWriteOptions Merge() => new(HashCacheSetOption.HashReplace, null);

    // A group in returning, with the hash a=1 on L alone.
    private async Task<KeyMoveHashKit> ReturningAsync(bool scripts)
    {
        var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S1", direction: "rev");
        await kit.SetAsync(kit.L("k"), Fields("1"));
        return kit;
    }
}
