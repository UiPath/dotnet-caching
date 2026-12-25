using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The write and delete forms of the reverse states, with both scripts and the transaction fallback.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveReverseWriteTests(RedisFixture fixture)
{
    private const string Miss = "miss";
    private const string NextIdentity = "id-next";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task S1_rev_deletes_L_under_the_reverse_fence_then_writes_N(bool scripts)
    {
        await using var kit = await CreateAsync(scripts);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S1", direction: "rev");
        await kit.Db.StringSetAsync(kit.L("k"), "l:v0");
        await kit.Db.StringSetAsync(ReverseFence(kit, "k"), "before");

        var result = await kit.Client.SetAsync("k", new Item("v1"), kit.Clock.ToDateTimeOffset(TimeSpan.FromMinutes(10)), Ct);

        result.Outcome.Should().Be(WriteOutcome.Committed);
        kit.Schedule.Steps.Should().Equal(SchedulePointStep.Bump, SchedulePointStep.SourceSet);
        (await kit.GetAsync(kit.N("k"))).Should().Be("n:v1");
        (await kit.Db.KeyTimeToLiveAsync(kit.N("k")))!.Value.Should().BeGreaterThan(TimeSpan.FromMinutes(9));
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.GetAsync(ReverseFence(kit, "k"))).Should().NotBe("before");
        (await kit.FenceAsync("k")).Should().BeNull("a reverse write never replaces the forward fence");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task S1_rev_delete_deletes_L_under_the_reverse_fence_then_N(bool scripts)
    {
        await using var kit = await ReturningAsync(scripts);
        await kit.Db.StringSetAsync(kit.N("k"), "n:v1");

        (await kit.Client.RemoveAsync("k", Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        kit.Schedule.Steps.Should().Equal(SchedulePointStep.Bump, SchedulePointStep.SourceDelete);
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.ExistsAsync(ReverseFence(kit, "k"))).Should().BeTrue();
    }

    // The second step reaches N in another slot than the fence, so no retry of it could be refused for a newer write.
    [Theory]
    [InlineData(false, true)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public async Task S1_rev_call_that_loses_its_second_step_has_deleted_L_and_is_never_retried(bool delete, bool scripts)
    {
        await using var kit = await ReturningAsync(scripts);
        await kit.Db.StringSetAsync(kit.N("k"), "n:v1");

        await LoseStepAsync(kit, 2, () => delete ? RemoveAsync(kit.Client) : SetAsync(kit.Client, "v2"));

        kit.Client.Retries.Count.Should().Be(0);
        await kit.Client.Retries.RunDueAsync(all: true);
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.GetAsync(kit.N("k"))).Should().Be("n:v1");
        (await kit.GetAsync(ReverseFence(kit, "k"))).Should().MatchRegex("^[0-9a-f]{32}$");
    }

    [Theory]
    [InlineData("S3", true, false)]
    [InlineData("S4", false, false)]
    [InlineData("S3", true, true)]
    [InlineData("S3", false, true)]
    [InlineData("S4", true, true)]
    [InlineData("S4", false, true)]
    public async Task S3_and_S4_rev_delete_deletes_N_then_L_under_the_reverse_fence(string state, bool scripts, bool noOrigin)
    {
        await using var kit = await CreateAsync(scripts, noOrigin);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(state, direction: "rev");
        await kit.Db.StringSetAsync(kit.L("k"), "l:v0");
        await kit.Db.StringSetAsync(kit.N("k"), "n:v0");

        (await kit.Client.RemoveAsync("k", Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        kit.Schedule.Steps.Should().Equal(SchedulePointStep.SourceDelete, SchedulePointStep.FenceObserve, SchedulePointStep.Bump);
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.ExistsAsync(ReverseFence(kit, "k"))).Should().BeTrue();
    }

    [Theory]
    [InlineData("S3", true)]
    [InlineData("S3", false)]
    [InlineData("S4", true)]
    [InlineData("S4", false)]
    public async Task A_reverse_delete_retries_against_the_observed_fence_and_replaces_it(string state, bool scripts)
    {
        await using var kit = await CreateAsync(scripts);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(state, direction: "rev");
        var fence = ReverseFence(kit, "k");
        await kit.Db.StringSetAsync(kit.L("k"), "l:v0");
        await kit.Db.StringSetAsync(kit.N("k"), "n:v0");
        await kit.Db.StringSetAsync(fence, "token-before");
        DropConnectionAtBump(kit);

        (await kit.Client.RemoveAsync("k", Ct)).Outcome.Should().Be(WriteOutcome.Unknown);
        kit.Client.Retries.IsPending("k").Should().BeTrue();
        (await kit.GetAsync(fence)).Should().Be("token-before");
        (await kit.GetAsync(kit.L("k"))).Should().Be("l:v0");
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();

        await ReconnectAndRunRetriesAsync(kit);

        kit.Client.Retries.Count.Should().Be(0);
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.GetAsync(fence)).Should().MatchRegex("^[0-9a-f]{32}$");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_reverse_delete_retry_preserves_a_newer_value_and_fence(bool scripts)
    {
        await using var kit = await CreateAsync(scripts);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3", direction: "rev");
        var fence = ReverseFence(kit, "k");
        await kit.Db.StringSetAsync(kit.L("k"), "l:v0");
        await kit.Db.StringSetAsync(kit.N("k"), "n:v0");
        await kit.Db.StringSetAsync(fence, "token-before");
        DropConnectionAtBump(kit);

        (await kit.Client.RemoveAsync("k", Ct)).Outcome.Should().Be(WriteOutcome.Unknown);
        kit.Client.Retries.IsPending("k").Should().BeTrue();
        await kit.Db.StringSetAsync(fence, "newer");
        await kit.Db.StringSetAsync(kit.L("k"), "l:v2");

        await ReconnectAndRunRetriesAsync(kit);

        kit.Client.Retries.Count.Should().Be(0);
        (await kit.GetAsync(kit.L("k"))).Should().Be("l:v2");
        (await kit.GetAsync(fence)).Should().Be("newer");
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
    public async Task S3_and_S4_rev_empty_N_then_set_L_in_its_own_format(string state, bool scripts, bool noOrigin)
    {
        await using var kit = await CreateAsync(scripts, noOrigin);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(state, direction: "rev");
        await kit.Db.StringSetAsync(kit.N("k"), "n:v0");
        await kit.Db.StringSetAsync(ReverseFence(kit, "k"), "before");

        var result = await kit.Client.SetAsync("k", new Item("v1"), kit.Clock.ToDateTimeOffset(TimeSpan.FromMinutes(10)), Ct);

        result.Outcome.Should().Be(WriteOutcome.Committed);
        SchedulePointStep[] expected = noOrigin
            ? [SchedulePointStep.ProbeSource, SchedulePointStep.Capture, SchedulePointStep.ReadSource, SchedulePointStep.Publish, SchedulePointStep.ConfirmDestination, SchedulePointStep.CompareDelete, SchedulePointStep.ProbeSource, SchedulePointStep.Bump]
            : [SchedulePointStep.SourceDelete, SchedulePointStep.FenceObserve, SchedulePointStep.Bump];
        kit.Schedule.Steps.Should().Equal(expected, "the only copy is moved back before it is replaced");
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.GetAsync(kit.L("k"))).Should().Be("l:v1");
        (await kit.Db.KeyTimeToLiveAsync(kit.L("k")))!.Value.Should().BeGreaterThan(TimeSpan.FromMinutes(9));
        (await kit.GetAsync(ReverseFence(kit, "k"))).Should().NotBe("before");
        (await kit.FenceAsync("k")).Should().BeNull();
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task Returning_is_closed_for_writes_of_a_cache_without_an_origin(bool scripts, bool delete)
    {
        await using var kit = await CreateAsync(scripts, noOrigin: true);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S1", direction: "rev");
        var fence = ReverseFence(kit, "k");
        await kit.Db.StringSetAsync(kit.L("k"), "l:v0");
        await kit.Db.StringSetAsync(kit.N("k"), "n:v0");
        await kit.Db.StringSetAsync(fence, "before");

        var write = async () => await (delete
            ? kit.Client.RemoveAsync("k", Ct)
            : kit.Client.SetAsync("k", new Item("v1"), null, Ct));

        await write.Should().ThrowAsync<CacheUnavailableException>();
        (await kit.GetAsync(kit.L("k"))).Should().Be("l:v0");
        (await kit.GetAsync(kit.N("k"))).Should().Be("n:v0");
        (await kit.GetAsync(fence)).Should().Be("before");
        kit.Schedule.Steps.Should().BeEmpty();
    }

    [Theory]
    [InlineData("S1", "ReverseS1")]
    [InlineData("S2", "Unavailable")]
    [InlineData("S3", "ReverseS3")]
    [InlineData("S4", "ReverseS4")]
    [InlineData("S5", "Unavailable")]
    public async Task A_reverse_state_plans_its_own_write_mode_and_a_union_read(string state, string expected)
    {
        await using var kit = await CreateAsync(scripts: true);
        await kit.SetStateAsync(state, direction: "rev");

        kit.Client.PlanFor(write: true).Mode.ToString().Should().Be(expected);
        kit.Client.PlanFor(write: false).Mode.Should().Be(KeyMoveMode.Union);
        kit.Client.NoFallback.Should().BeTrue();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_failed_reverse_bump_is_retried_under_the_reverse_fence_it_observed(bool scripts)
    {
        await using var kit = await CreateAsync(scripts);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3", direction: "rev");
        await kit.Db.StringSetAsync(kit.N("k"), "n:v0");
        await kit.Db.StringSetAsync(ReverseFence(kit, "k"), "token-before");
        kit.Schedule.Hook = (step, _) =>
        {
            if (step == SchedulePointStep.Bump)
            {
                kit.Connected = false;
            }

            return Task.CompletedTask;
        };

        var result = await kit.Client.SetAsync("k", new Item("v1"), null, Ct);

        result.Outcome.Should().Be(WriteOutcome.Unknown);
        kit.Client.Retries.IsPending("k").Should().BeTrue();
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();

        kit.Schedule.Hook = null;
        kit.Connected = true;
        await kit.Client.Retries.RunDueAsync(all: true);

        kit.Client.Retries.Count.Should().Be(0);
        (await kit.GetAsync(kit.L("k"))).Should().Be("l:v1");
        (await kit.FenceAsync("k")).Should().BeNull();
    }

    [Fact]
    public async Task A_reverse_retry_whose_fence_moved_is_superseded_and_never_overwrites_L()
    {
        await using var kit = await CreateAsync(scripts: true);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3", direction: "rev");
        var fence = ReverseFence(kit, "k");
        await kit.Db.StringSetAsync(fence, "token-before");
        DropConnectionAtBump(kit);

        (await kit.Client.SetAsync("k", new Item("v1"), null, Ct)).Outcome.Should().Be(WriteOutcome.Unknown);
        kit.Client.Retries.IsPending("k").Should().BeTrue();
        await kit.Db.StringSetAsync(fence, "newer");
        await kit.Db.StringSetAsync(kit.L("k"), "l:v2");

        await ReconnectAndRunRetriesAsync(kit);

        kit.Client.Retries.Count.Should().Be(0);
        (await kit.GetAsync(kit.L("k"))).Should().Be("l:v2");
        (await kit.GetAsync(fence)).Should().Be("newer");
    }

    // The standard key serves other live versions as well, and each has an in-place key of its own.
    [Theory]
    [InlineData("S3")]
    [InlineData("S4")]
    public async Task A_cache_with_no_origin_whose_versions_share_a_standard_key_keeps_it_and_takes_no_write(string state)
    {
        await using var kit = await CreateAsync(scripts: true, noOrigin: true);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(state, direction: "rev");
        await kit.Db.StringSetAsync(kit.N("k"), "n:v0");
        kit.Plane.CanShare = _ => true;

        var set = async () => await kit.Client.SetAsync("k", new Item("v1"), null, Ct);
        var remove = async () => await kit.Client.RemoveAsync("k", Ct);
        var create = async () => await kit.Client.TryAddAsync("new", new Item("v1"), null, Ct);

        await set.Should().ThrowAsync<CacheUnavailableException>();
        await remove.Should().ThrowAsync<CacheUnavailableException>();
        await create.Should().ThrowAsync<CacheUnavailableException>();
        (await kit.Client.ReadAsync("k", Ct)).Value!.Name.Should().Be("v0");
        (await kit.GetAsync(kit.N("k"))).Should().Be("n:v0");
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    // The value that reads serve stays on L until the write replaces it: a null is copied over it only when reads stop at that null.
    [Theory]
    [InlineData("S3", false, true)]
    [InlineData("S3", false, false)]
    [InlineData("S4", false, true)]
    [InlineData("S4", false, false)]
    [InlineData("S3", true, true)]
    [InlineData("S4", true, false)]
    public async Task An_overwrite_beside_a_standard_null_keeps_L_until_its_write_when_reads_go_past_that_null(string state, bool standardNulls, bool scripts)
    {
        var nulls = "null:"u8.ToArray();
        await using var kit = await KeyMoveKit.CreateAsync(fixture, scripts, noOrigin: true, inPlace: new ItemCodec(nulls), standard: new ItemCodec(standardNulls ? nulls : null));
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(state, direction: "rev");
        await kit.Db.StringSetAsync(kit.N("k"), "null:");
        await kit.Db.StringSetAsync(kit.L("k"), "beside");
        (string? InPlace, bool Standard)? before = null;
        kit.Schedule.Hook = async (step, _) =>
        {
            if (step == SchedulePointStep.Bump)
            {
                before = (await kit.GetAsync(kit.L("k")), await kit.ExistsAsync(kit.N("k")));
            }
        };

        (await kit.Client.SetAsync("k", new Item("v2"), null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        before.Should().Be((standardNulls ? "null:" : "beside", false));
        (await kit.GetAsync(kit.L("k"))).Should().Be("v2");
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    [Fact]
    public async Task A_value_the_in_place_format_cannot_hold_is_not_sent()
    {
        await using var kit = await CreateAsync(scripts: true);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3", direction: "rev");
        await kit.Db.StringSetAsync(kit.N("k"), "n:v0");

        (await kit.Client.SetAsync("k", new Item(TaggedItemCodec.Unencodable), null, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);

        kit.Schedule.Steps.Should().BeEmpty();
        (await kit.GetAsync(kit.N("k"))).Should().Be("n:v0");
    }

    // The overwrite loses its connection before one of its two steps, and then the life of the new value ends.
    [Theory]
    [InlineData("S1", 1, true)]
    [InlineData("S1", 1, false)]
    [InlineData("S1", 2, true)]
    [InlineData("S1", 2, false)]
    [InlineData("S3", 1, true)]
    [InlineData("S3", 1, false)]
    [InlineData("S3", 2, true)]
    [InlineData("S3", 2, false)]
    public async Task No_read_goes_back_after_a_returning_write_that_failed_when_the_life_of_the_new_value_ends(string at, int failed, bool scripts)
    {
        await using var kit = await ReturningAsync(scripts);
        var reads = new List<string>();
        await LoseStepAsync(kit, failed, () => SetAsync(kit.Client, "v2"));
        await kit.Client.Retries.RunDueAsync(all: true);
        await ReadAsync(kit, reads);
        await MoveOnAsync(kit, at);

        await kit.Db.KeyDeleteAsync(kit.N("k"));
        await ReadAsync(kit, reads);

        ExpectNoOlderRead(reads);
    }

    // The overwrite loses its second step, and then the key is deleted, by a delete that may lose its own second step.
    [Theory]
    [InlineData("S1", false, true)]
    [InlineData("S1", false, false)]
    [InlineData("S1", true, true)]
    [InlineData("S1", true, false)]
    [InlineData("S3", false, true)]
    [InlineData("S3", false, false)]
    [InlineData("S3", true, true)]
    [InlineData("S3", true, false)]
    public async Task No_read_goes_back_when_the_key_is_deleted_after_a_returning_write_that_failed(string at, bool deleteFails, bool scripts)
    {
        await using var kit = await ReturningAsync(scripts);
        var reads = new List<string>();
        await LoseStepAsync(kit, 2, () => SetAsync(kit.Client, "v2"));
        await kit.Client.Retries.RunDueAsync(all: true);
        await ReadAsync(kit, reads);
        await MoveOnAsync(kit, at);

        var steps = 0;
        kit.Schedule.Hook = async (step, _) =>
        {
            if (IsWriteStep(step) && ++steps == 2)
            {
                await ReadAsync(kit, reads);
                kit.Connected = !deleteFails;
            }
        };
        var result = await kit.Client.RemoveAsync("k", Ct);
        await ReconnectAndRunRetriesAsync(kit);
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
    public async Task A_returning_call_runs_again_when_the_group_moves_on_between_its_steps(bool delete, bool known, bool scripts)
    {
        await using var kit = await ReturningAsync(scripts);
        var reads = new List<string>();
        var steps = 0;
        kit.Schedule.Hook = async (step, _) =>
        {
            if (!IsWriteStep(step))
            {
                return;
            }

            // A read in copying-back repairs the key, so this one reads only where the older copy could show.
            if (step == SchedulePointStep.Bump)
            {
                await ReadAsync(kit, reads);
            }

            if (++steps == 2)
            {
                await CopyBackAsync(kit, known);
            }
        };

        var result = await (delete ? RemoveAsync(kit.Client) : SetAsync(kit.Client, "v2"));
        kit.Schedule.Hook = null;
        await ReadAsync(kit, reads);

        result.Outcome.Should().Be(WriteOutcome.Committed);
        kit.Plane.CatchUps.Should().Be(known ? 0 : 1);
        kit.Client.Retries.Count.Should().Be(0);
        ExpectNoOlderRead(reads);
        reads[^1].Should().Be(delete ? Miss : "v2");
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.GetAsync(kit.L("k"))).Should().Be(delete ? null : "l:v2");
    }

    // The node finds no newer state, or a closed one: L is gone and the new value is nowhere, so the answer is Unknown and never NotSent.
    [Theory]
    [InlineData(false, false, true)]
    [InlineData(false, false, false)]
    [InlineData(true, false, true)]
    [InlineData(true, false, false)]
    [InlineData(false, true, true)]
    [InlineData(true, true, true)]
    public async Task A_returning_call_refused_at_its_second_step_is_unknown_while_it_cannot_run_again(bool delete, bool closed, bool scripts)
    {
        await using var kit = await ReturningAsync(scripts);
        await kit.Db.StringSetAsync(kit.N("k"), "n:v1");
        var steps = 0;
        kit.Schedule.Hook = (step, _) => IsWriteStep(step) && ++steps == 2 ? kit.AdvanceRecordsAsync("k", kit.Ep + 1, NextIdentity) : Task.CompletedTask;
        kit.Plane.CatchingUp = () =>
        {
            if (closed)
            {
                kit.Plane.Rules = kit.Plane.Rules with { Writes = WriteRule.FailClosed };
            }

            return Task.CompletedTask;
        };

        var result = await (delete ? RemoveAsync(kit.Client) : SetAsync(kit.Client, "v2"));

        result.Outcome.Should().Be(WriteOutcome.Unknown);
        kit.Plane.CatchUps.Should().Be(1);
        kit.Client.Retries.Count.Should().Be(0);
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.GetAsync(kit.N("k"))).Should().Be("n:v1");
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
    public async Task A_newer_write_of_another_node_survives_a_returning_call_that_ended_unknown(string at, bool delete, bool scripts)
    {
        await using var kit = await ReturningAsync(scripts);
        using var peer = new KeyMoveClient<Item>(kit.Client.Parts);
        await LoseStepAsync(kit, 2, () => delete ? RemoveAsync(kit.Client) : SetAsync(kit.Client, "v2"));
        kit.Client.Retries.Count.Should().Be(0, "a late write of N could replace or remove the newer one");
        await MoveOnAsync(kit, at);
        (await SetAsync(peer, "v3")).Outcome.Should().Be(WriteOutcome.Committed);

        await kit.Client.Retries.RunDueAsync(all: true);

        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(new Item("v3"));
    }

    // A node one stage behind read v1 to promote it, and publishes only after the write of the newer stage.
    [Theory]
    [InlineData(false, true)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public async Task A_forward_promotion_cannot_publish_the_older_value_after_a_returning_write(bool fails, bool scripts)
    {
        await using var kit = await CreateAsync(scripts);
        using var writer = new KeyMoveClient<Item>(kit.Client.Parts with { Schedule = NoSchedulePoint.Instance });
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3");
        await kit.Db.StringSetAsync(kit.L("k"), "l:v1");
        kit.Schedule.Hook = async (step, nth) =>
        {
            if (step != SchedulePointStep.Publish || nth != 1)
            {
                return;
            }

            await kit.SetStateAsync("S1", direction: "rev");
            if (fails)
            {
                // What a write that lost its second step leaves: L is deleted under the reverse fence, and N is not written.
                await kit.Scripts.BumpAsync(new FencedKeys(ReverseFence(kit, "k"), kit.L("k"), kit.Names.ControlFor(kit.Group, kit.L("k"))), kit.Id, MoveScripts.NewNonce(), 60000, BumpOperation.Delete);
            }
            else
            {
                (await SetAsync(writer, "v2")).Outcome.Should().Be(WriteOutcome.Committed);
            }
        };

        var read = await kit.Client.ReadAsync("k", Ct);

        kit.Schedule.Steps.Should().Contain(SchedulePointStep.Publish);
        (read.Value?.Name ?? Miss).Should().Be(fails ? Miss : "v2");
        (await kit.GetAsync(kit.N("k"))).Should().Be(fails ? null : "n:v2");
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    // Nodes one stage ahead read, which copies the older N back to L, or write, before the second step of the write arrives.
    [Theory]
    [InlineData("read", true)]
    [InlineData("read", false)]
    [InlineData("write", true)]
    [InlineData("write", false)]
    [InlineData("delete", true)]
    [InlineData("delete", false)]
    public async Task A_returning_write_ends_as_the_newest_value_when_a_node_in_copying_back_came_between_its_steps(string ahead, bool scripts)
    {
        await using var kit = await ReturningAsync(scripts);
        using var peer = new KeyMoveClient<Item>(kit.Client.Parts with { Schedule = NoSchedulePoint.Instance });
        await kit.Db.StringSetAsync(kit.N("k"), "n:v1");
        var steps = 0;
        kit.Schedule.Hook = async (step, _) =>
        {
            if (!IsWriteStep(step) || ++steps != 2)
            {
                return;
            }

            await CopyBackAsync(kit, known: true);
            if (ahead == "read")
            {
                (await peer.ReadAsync("k", Ct)).Value.Should().Be(new Item("v1"));
                (await kit.GetAsync(kit.L("k"))).Should().Be("l:v1", "the read copied N back");
            }
            else
            {
                (await (ahead == "write" ? SetAsync(peer, "v3") : RemoveAsync(peer))).Outcome.Should().Be(WriteOutcome.Committed);
            }
        };

        (await SetAsync(kit.Client, "v2")).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.GetAsync(kit.L("k"))).Should().Be("l:v2");
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    // The time passes after L is deleted and before N is written, as it does when the delete is slow.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_returning_set_gives_N_only_the_life_that_is_left_after_the_delete_of_L(bool scripts)
    {
        await using var kit = await ReturningAsync(scripts);
        AdvanceAt(kit, SchedulePointStep.SourceSet, TimeSpan.FromMinutes(9));

        (await kit.Client.SetAsync("k", new Item("v2"), kit.Clock.GetUtcNow().AddMinutes(10), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.GetAsync(kit.N("k"))).Should().Be("n:v2");
        (await kit.Db.KeyTimeToLiveAsync(kit.N("k"))).Should().BePositive().And.BeLessThanOrEqualTo(TimeSpan.FromMinutes(1));
    }

    // A set that is sent one millisecond late carries a life of -1, which stores the value without an expiry.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_returning_set_whose_deadline_passes_after_the_delete_of_L_is_unknown_and_leaves_N(bool scripts)
    {
        await using var kit = await ReturningAsync(scripts);
        await kit.Db.StringSetAsync(kit.N("k"), "n:v1");
        AdvanceAt(kit, SchedulePointStep.SourceSet, TimeSpan.FromMinutes(1) + TimeSpan.FromMilliseconds(1));

        var result = await kit.Client.SetAsync("k", new Item("v2"), kit.Clock.GetUtcNow().AddMinutes(1), Ct);

        result.Outcome.Should().Be(WriteOutcome.Unknown);
        kit.Client.Retries.Count.Should().Be(0);
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.GetAsync(kit.N("k"))).Should().Be("n:v1");
        (await kit.Db.KeyTimeToLiveAsync(kit.N("k"))).Should().BeNull();
    }

    // The group moves on after the delete of L, and time passes before the call runs again under copying-back.
    [Theory]
    [InlineData(9, true)]
    [InlineData(9, false)]
    [InlineData(11, true)]
    [InlineData(11, false)]
    public async Task A_returning_set_that_runs_again_in_copying_back_keeps_its_deadline(int minutes, bool scripts)
    {
        await using var kit = await ReturningAsync(scripts);
        var moved = false;
        kit.Schedule.Hook = async (step, _) =>
        {
            if (step == SchedulePointStep.SourceSet && !moved)
            {
                moved = true;
                await kit.SetStateAsync("S3", direction: "rev");
            }

            Advance(kit, step == SchedulePointStep.SourceDelete ? TimeSpan.FromMinutes(minutes) : TimeSpan.Zero);
        };

        var result = await kit.Client.SetAsync("k", new Item("v2"), kit.Clock.GetUtcNow().AddMinutes(10), Ct);

        moved.Should().BeTrue();
        result.Outcome.Should().Be(minutes < 10 ? WriteOutcome.Committed : WriteOutcome.Unknown);
        (await kit.GetAsync(kit.L("k"))).Should().Be(minutes < 10 ? "l:v2" : null);
        (await kit.Db.KeyTimeToLiveAsync(kit.L("k")) ?? TimeSpan.Zero).Should().BeLessThanOrEqualTo(TimeSpan.FromMinutes(1));
    }

    // The deadline passes before the delete of L, of the first attempt or of a second one that follows a delete that applied.
    [Theory]
    [InlineData(false, true)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public async Task A_returning_set_whose_deadline_passed_before_its_first_step_changes_nothing(bool applied, bool scripts)
    {
        await using var kit = await ReturningAsync(scripts);
        await kit.Db.StringSetAsync(kit.N("k"), "n:v0");
        var bumps = 0;
        string? fence = null;
        kit.Schedule.Hook = async (step, _) =>
        {
            if (step == SchedulePointStep.SourceSet && applied && bumps == 1)
            {
                await kit.SetStateAsync("S1", direction: "rev");
            }

            if (step == SchedulePointStep.Bump && ++bumps == (applied ? 2 : 1))
            {
                fence = await kit.GetAsync(ReverseFence(kit, "k"));
                Advance(kit, TimeSpan.FromMinutes(1));
            }
        };

        var result = await kit.Client.SetAsync("k", new Item("v2"), kit.Clock.GetUtcNow().AddMinutes(1), Ct);

        result.Outcome.Should().Be(applied ? WriteOutcome.Unknown : WriteOutcome.NotSent);
        (await kit.GetAsync(ReverseFence(kit, "k"))).Should().Be(fence);
        (await kit.GetAsync(kit.L("k"))).Should().Be(applied ? null : "l:v1");
        (await kit.GetAsync(kit.N("k"))).Should().Be("n:v0");
    }

    // The group is off when the call sends its first or its second step, and the plain path does not send the write.
    [Theory]
    [InlineData(false, 1)]
    [InlineData(false, 2)]
    [InlineData(true, 1)]
    [InlineData(true, 2)]
    public async Task A_returning_call_that_ends_on_the_plain_path_is_refused_only_when_nothing_changed(bool delete, int refused)
    {
        await using var kit = await ReturningAsync(scripts: true);
        kit.Plain.NextWrite = WriteOutcome.NotSent;
        TurnOffAt(kit, refused);

        var result = await (delete ? RemoveAsync(kit.Client) : SetAsync(kit.Client, "v2"));

        result.Outcome.Should().Be(refused == 1 ? WriteOutcome.NotSent : WriteOutcome.Unknown);
        (kit.Plain.Sets + kit.Plain.Removes).Should().Be(1);
        (await kit.ExistsAsync(kit.L("k"))).Should().Be(refused == 1);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_returning_call_that_deleted_L_is_unknown_when_the_plain_path_throws(bool delete)
    {
        await using var kit = await ReturningAsync(scripts: true);
        kit.Plain.WriteFault = new CacheUnavailableException("closed");
        TurnOffAt(kit, 2);

        (await (delete ? RemoveAsync(kit.Client) : SetAsync(kit.Client, "v2"))).Outcome.Should().Be(WriteOutcome.Unknown);
    }

    [Fact]
    public async Task A_returning_call_that_deleted_L_still_throws_the_cancellation_of_its_caller_on_the_plain_path()
    {
        await using var kit = await ReturningAsync(scripts: true);
        using var caller = new CancellationTokenSource();
        kit.Plain.Entered = caller.Cancel;
        kit.Plain.WriteFault = new OperationCanceledException(caller.Token);
        TurnOffAt(kit, 2);

        await FluentActions.Awaiting(async () => await kit.Client.SetAsync("k", new Item("v2"), null, caller.Token)).Should().ThrowAsync<OperationCanceledException>();

        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    private static void DropConnectionAtBump(KeyMoveKit kit)
    {
        kit.Schedule.Hook = (step, _) =>
        {
            if (step == SchedulePointStep.Bump)
            {
                kit.Connected = false;
            }

            return Task.CompletedTask;
        };
    }

    private static Task ReconnectAndRunRetriesAsync(KeyMoveKit kit)
    {
        kit.Schedule.Hook = null;
        kit.Connected = true;
        return kit.Client.Retries.RunDueAsync(all: true);
    }

    private static void Advance(KeyMoveKit kit, TimeSpan by) => ((ObservedClock)kit.Clock).Manual.Advance(by);

    private static void AdvanceAt(KeyMoveKit kit, SchedulePointStep at, TimeSpan by) =>
        kit.Schedule.Hook = (step, _) =>
        {
            Advance(kit, step == at ? by : TimeSpan.Zero);
            return Task.CompletedTask;
        };

    // The move ends before the n-th write step of the call.
    private static void TurnOffAt(KeyMoveKit kit, int nth)
    {
        var steps = 0;
        kit.Schedule.Hook = (step, _) => IsWriteStep(step) && ++steps == nth ? kit.SetStateAsync(KeyMoveStates.Off) : Task.CompletedTask;
    }

    private static bool IsWriteStep(SchedulePointStep step) =>
        step is SchedulePointStep.SourceSet or SchedulePointStep.SourceDelete or SchedulePointStep.Bump;

    private static async Task<WriteResult> SetAsync(KeyMoveClient<Item> client, string value) => await client.SetAsync("k", new Item(value), null, Ct);

    private static async Task<WriteResult> RemoveAsync(KeyMoveClient<Item> client) => await client.RemoveAsync("k", Ct);

    // The connection is lost before the n-th write step of the call and is back after it.
    private static async Task LoseStepAsync(KeyMoveKit kit, int nth, Func<Task<WriteResult>> call)
    {
        var steps = 0;
        kit.Schedule.Hook = (step, _) =>
        {
            kit.Connected &= !IsWriteStep(step) || ++steps != nth;
            return Task.CompletedTask;
        };
        (await call()).Outcome.Should().Be(nth == 1 ? WriteOutcome.NotSent : WriteOutcome.Unknown);
        kit.Schedule.Hook = null;
        kit.Connected = true;
    }

    private static Task MoveOnAsync(KeyMoveKit kit, string state) =>
        state == "S1" ? Task.CompletedTask : kit.SetStateAsync(state, direction: "rev");

    // The records move to copying-back. The gate of the node moves with them, or the node reads the state only when a script refuses it.
    private static async Task CopyBackAsync(KeyMoveKit kit, bool known)
    {
        if (known)
        {
            await kit.SetStateAsync("S3", direction: "rev");
            return;
        }

        var next = kit.Ep + 1;
        await kit.AdvanceRecordsAsync("k", next, NextIdentity);
        kit.Plane.CatchingUp = () =>
        {
            kit.Learn(next, NextIdentity, "S3", "rev");
            return Task.CompletedTask;
        };
    }

    private static async Task ReadAsync(KeyMoveKit kit, List<string> reads)
    {
        var read = await kit.Client.ReadAsync("k", Ct);
        reads.Add(read.Kind == ReadOutcome.Found ? read.Value!.Name : Miss);
    }

    // Once a read returned the new value, no later read returns the older one. A miss is always allowed.
    private static void ExpectNoOlderRead(IReadOnlyList<string> reads) =>
        reads.SkipWhile(read => read != "v2").Should().NotContain("v1", "the reads were {0}", string.Join(", ", reads));

    private static string ReverseFence(KeyMoveKit kit, string key) => kit.Names.ReverseFence(kit.L(key)).ToString();

    // A group in returning, with v1 on L alone.
    private async Task<KeyMoveKit> ReturningAsync(bool scripts)
    {
        var kit = await CreateAsync(scripts);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S1", direction: "rev");
        await kit.Db.StringSetAsync(kit.L("k"), "l:v1");
        return kit;
    }

    private Task<KeyMoveKit> CreateAsync(bool scripts, bool noOrigin = false) =>
        KeyMoveKit.CreateAsync(fixture, scripts, noOrigin, inPlace: new TaggedItemCodec("l:"), standard: new TaggedItemCodec("n:"));
}
