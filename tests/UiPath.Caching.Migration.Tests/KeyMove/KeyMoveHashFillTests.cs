using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// Hash fills: a generator result on a miss is a whole-hash NX create. While preparing and switching it is FILLH on L with no fence; while copying and copied it is FILLH on N's staging key with the fence replaced; when done it is standard.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveHashFillTests(RedisFixture fixture)
{
    private static readonly Dictionary<string, string> Filled = new() { ["a"] = "1", ["b"] = "2" };
    private static readonly Dictionary<string, string> PartlyRead = new() { ["a"] = "1", ["b"] = "junk:x" };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("S1", true)]
    [InlineData("S1", false)]
    [InlineData("S2", true)]
    public async Task In_S1_and_S2_a_fill_creates_L_from_a_staging_key_with_no_fence_and_a_relative_life(string state, bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state, nPop: 0);

        var filled = await kit.Client.FillAsync("k", KeyMoveHashKit.Items(("a", "1"), ("b", "2")), Fill(kit.Kit.Clock.ToDateTimeOffset(TimeSpan.FromMinutes(5))), null, Ct);

        filled.Outcome.Should().Be(WriteOutcome.Committed);
        (await kit.AllFieldsAsync(kit.L("k"))).Should().BeEquivalentTo(Filled, "the in-place side keeps no system field");
        (await kit.Db.KeyTimeToLiveAsync(kit.L("k")))!.Value.Should().BeGreaterThan(TimeSpan.FromMinutes(4));
        (await kit.Kit.FenceAsync("k")).Should().BeNull("L has no fence to replace");
        (await StagingAsync(kit)).Should().BeEmpty();
    }

    [Fact]
    public async Task A_fill_that_loses_to_a_hash_of_L_writes_nothing_and_leaves_the_winner_in_the_box_and_no_staging_key()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S1", nPop: 0);
        await kit.SetAsync(kit.L("k"), new Dictionary<string, string> { ["w"] = "won" }, TimeSpan.FromMinutes(3));
        var box = new HashFillBox<Support.Item>();

        var filled = await kit.Client.FillAsync("k", KeyMoveHashKit.Items(("a", "1")), Fill(), box, Ct);

        filled.Outcome.Should().Be(WriteOutcome.NotSent);
        box.Lost.Should().BeTrue();
        box.Stored!.Keys.Should().BeEquivalentTo("w");
        box.StoredExpiration.Should().BeCloseTo(kit.Kit.Clock.ToDateTimeOffset(TimeSpan.FromMinutes(3)), TimeSpan.FromSeconds(30));
        (await kit.FieldsAsync(kit.L("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["w"] = "won" });
        (await StagingAsync(kit)).Should().BeEmpty("a lost fill deletes its staging key");
    }

    [Theory]
    [InlineData("S3", true)]
    [InlineData("S3", false)]
    [InlineData("S4", true)]
    public async Task In_S3_and_S4_a_fill_creates_N_from_its_staging_key_with_a_version_less_hash_and_replaces_the_fence(string state, bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state);
        var before = await kit.Kit.FenceAsync("k");

        var filled = await kit.Client.FillAsync("k", KeyMoveHashKit.Items(("a", "1"), ("b", "2")), Fill(), null, Ct);

        filled.Outcome.Should().Be(WriteOutcome.Committed);
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(Filled);
        (await kit.Db.KeyTimeToLiveAsync(kit.N("k"))).Should().BeNull("no deadline persists, whatever the staging key's life was");
        (await kit.Kit.FenceAsync("k")).Should().NotBe(before).And.NotBeNull();
        (await StagingAsync(kit)).Should().BeEmpty();
    }

    // The order of a replace of the stage: a cache with no origin has N before L goes.
    [Theory]
    [InlineData("S3", "fwd", false, true, nameof(SchedulePointStep.SourceDelete))]
    [InlineData("S5", "fwd", false, true, nameof(SchedulePointStep.SourceDelete))]
    [InlineData("S5", "fwd", true, true, nameof(SchedulePointStep.SourceDelete))]
    [InlineData("S5", "fwd", false, false, null)]
    [InlineData("S4", "fwd", false, true, nameof(SchedulePointStep.SourceDelete))]
    [InlineData("S1", "rev", false, true, nameof(SchedulePointStep.Bump))]
    [InlineData("S3", "fwd", true, true, nameof(SchedulePointStep.SourceDelete))]
    [InlineData("S3", "fwd", false, false, null)]
    [InlineData("S1", "rev", false, false, null)]
    [InlineData("S5", "fwd", false, true, null, true)]
    public async Task A_fill_sends_the_delete_of_L_only_after_a_read_that_could_not_decode_it(string state, string direction, bool noOrigin, bool unreadable, string? delete, bool swept = false)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: noOrigin);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state, swept: swept, direction: direction);
        await kit.SetAsync(kit.L("k"), PartlyRead);
        var standardAtDelete = false;
        kit.Kit.Schedule.Hook = async (step, _) =>
        {
            if (step is SchedulePointStep.SourceDelete or SchedulePointStep.Bump)
            {
                standardAtDelete = await kit.Kit.ExistsAsync(kit.N("k"));
            }
        };

        (await FillOverAsync(kit, unreadable)).Outcome.Should().Be(WriteOutcome.Committed);

        string.Join(" ", kit.Kit.Schedule.Steps).Should().Be(delete is null ? "StageHash Fill" : "StageHash Fill " + delete);
        standardAtDelete.Should().Be(noOrigin);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().Be(delete is null);
    }

    [Theory]
    [InlineData("S3", "fwd", true)]
    [InlineData("S3", "fwd", false)]
    [InlineData("S1", "rev", true)]
    [InlineData("S1", "rev", false)]
    public async Task A_fill_that_fails_after_the_delete_of_L_leaves_a_miss(string state, string direction, bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state, direction: direction);
        await kit.SetAsync(kit.L("k"), PartlyRead);
        kit.Kit.Schedule.Hook = async (step, _) =>
        {
            if (step is SchedulePointStep.SourceDelete or SchedulePointStep.Bump)
            {
                foreach (var staging in await StagingAsync(kit))
                {
                    await kit.Db.KeyDeleteAsync(staging);
                }
            }
        };

        (await FillOverAsync(kit)).Outcome.Should().Be(WriteOutcome.NotSent);

        (await kit.Client.ReadAsync("k", ["a"], Ct)).Kind.Should().Be(ReadOutcome.Absent);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_fill_whose_identity_changed_at_the_delete_of_L_runs_again_under_the_new_one(bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        await kit.SetAsync(kit.L("k"), PartlyRead);
        var moved = false;
        kit.Kit.Schedule.Hook = async (step, _) =>
        {
            if (step == SchedulePointStep.SourceDelete && !moved)
            {
                moved = true;
                await kit.Kit.SetStateAsync("S4");
            }
        };

        (await FillOverAsync(kit)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["a"] = "2" });
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await StagingAsync(kit)).Should().BeEmpty();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_NoOrigin_fill_whose_delete_of_L_fails_is_unknown_and_sends_the_delete_again(bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin: true);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        await kit.SetAsync(kit.L("k"), PartlyRead);
        kit.Kit.Schedule.Hook = (step, _) => step == SchedulePointStep.SourceDelete ? throw new TimeoutException("The command was not sent.") : Task.CompletedTask;

        (await FillOverAsync(kit)).Outcome.Should().Be(WriteOutcome.Unknown);
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["a"] = "2" });

        kit.Kit.Schedule.Hook = null;
        await kit.Client.Retries.RunDueAsync(all: true);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        kit.Client.InFlightKeys.Should().BeEmpty();
    }

    [Theory]
    [InlineData("S4", true)]
    [InlineData("S4", false)]
    [InlineData("S5", true)]
    [InlineData("S5", false)]
    public async Task A_NoOrigin_fill_that_meets_the_next_stage_at_the_delete_of_L_deletes_it_there(string next, bool scripts)
    {
        await using var kit = await StartNoOriginAsync(scripts);
        AtFirstDelete(kit, () => kit.Kit.SetStateAsync(next));

        (await FillOverAsync(kit)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["a"] = "2" });
        kit.Client.InFlightKeys.Should().BeEmpty();
    }

    // From the way back on L can be the only copy, moved back by another node.
    [Theory]
    [InlineData("S1")]
    [InlineData("S3")]
    [InlineData("S4")]
    public async Task A_NoOrigin_fill_that_meets_the_way_back_never_deletes_L_and_is_unknown(string stage)
    {
        await using var kit = await StartNoOriginAsync();
        AtFirstDelete(kit, async () =>
        {
            await kit.Kit.SetStateAsync(stage, direction: "rev");
            await MoveBackAsync(kit);
        });

        (await FillOverAsync(kit)).Outcome.Should().Be(WriteOutcome.Unknown);

        await kit.Client.Retries.RunDueAsync(all: true);
        (await kit.FieldsAsync(kit.L("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["a"] = "2" });
        kit.Client.InFlightKeys.Should().BeEmpty();
    }

    [Theory]
    [InlineData("S4", "fwd", true)]
    [InlineData("S4", "fwd", false)]
    [InlineData("S5", "fwd", true)]
    [InlineData("S3", "rev", true)]
    [InlineData("S3", "rev", false)]
    public async Task A_NoOrigin_fill_refused_under_an_identity_that_the_node_does_not_know_deletes_L_only_once_the_node_follows_it_forward(string next, string direction, bool scripts)
    {
        await using var kit = await StartNoOriginAsync(scripts);
        var ep = kit.Kit.Ep + 1;
        AtFirstDelete(kit, () => kit.Kit.AdvanceRecordsAsync("k", ep, "ahead"));

        (await FillOverAsync(kit)).Outcome.Should().Be(WriteOutcome.Unknown);
        await kit.Client.Retries.RunDueAsync(all: true);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeTrue("the node does not know what L is under that identity");
        kit.Client.InFlightKeys.Should().Equal("k");

        if (direction == "rev")
        {
            await MoveBackAsync(kit);
        }

        kit.Kit.Learn(ep, "ahead", next, direction);
        await kit.Client.Retries.RunDueAsync(all: true);

        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().Be(direction == "rev");
        kit.Client.InFlightKeys.Should().BeEmpty();
    }

    // The gate moves before the rules, which alone say what L is.
    [Fact]
    public async Task A_NoOrigin_fill_whose_node_has_the_identity_but_not_its_rules_yet_keeps_L_until_it_has_them()
    {
        await using var kit = await StartNoOriginAsync();
        AtFirstDelete(kit, kit.Kit.MoveGateAsync);

        (await FillOverAsync(kit)).Outcome.Should().Be(WriteOutcome.Unknown);
        await kit.Client.Retries.RunDueAsync(all: true);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeTrue();

        kit.Kit.ApplyRules("S4");
        await kit.Client.Retries.RunDueAsync(all: true);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        kit.Client.InFlightKeys.Should().BeEmpty();
    }

    [Theory]
    [InlineData("S4", "fwd")]
    [InlineData("S3", "rev")]
    public async Task A_waiting_delete_of_L_follows_the_stage_that_is_in_force_when_it_runs(string next, string direction)
    {
        await using var kit = await StartNoOriginAsync();
        AtFirstDelete(kit, () => throw new TimeoutException("The command was not sent."));
        (await FillOverAsync(kit)).Outcome.Should().Be(WriteOutcome.Unknown);

        await kit.Kit.SetStateAsync(next, direction: direction);
        if (direction == "rev")
        {
            await MoveBackAsync(kit);
        }

        await kit.Client.Retries.RunDueAsync(all: true);

        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().Be(direction == "rev");
        kit.Client.InFlightKeys.Should().BeEmpty();
    }

    [Theory]
    [InlineData("merge", 1)]
    [InlineData("fields", 1)]
    [InlineData("fields that fail", 2)]
    [InlineData("replace", 1)]
    [InlineData("replace with no connection", 1)]
    [InlineData("remove", 1)]
    public async Task No_write_ends_a_waiting_delete_of_L(string write, int pending)
    {
        await using var kit = await StartNoOriginAsync();
        AtFirstDelete(kit, () => throw new TimeoutException("The command was not sent."));
        (await FillOverAsync(kit)).Outcome.Should().Be(WriteOutcome.Unknown);
        kit.Kit.Connected = write != "replace with no connection";
        kit.Kit.Schedule.Hook = (step, _) =>
        {
            kit.Kit.Connected &= write != "fields that fail" || step != SchedulePointStep.HashDelete;
            return Task.CompletedTask;
        };

        _ = write switch
        {
            "merge" => await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("c", "3")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct),
            "replace" or "replace with no connection" => await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("a", "3")), Fill(), Ct),
            "remove" => await kit.Client.RemoveAsync("k", Ct),
            _ => await kit.Client.RemoveFieldsAsync("k", ["z"], Ct),
        };

        kit.Client.Retries.Count.Should().Be(pending);
        kit.Kit.Connected = true;
        kit.Kit.Schedule.Hook = null;
        await kit.Client.Retries.RunDueAsync(all: true);
        kit.Client.InFlightKeys.Should().BeEmpty();
        await kit.Db.KeyDeleteAsync(kit.N("k"));
        (await kit.Client.ReadAsync("k", ["a"], Ct)).Kind.Should().Be(ReadOutcome.Absent);
    }

    // After the way back L is written again, so the delete must not outlive its move.
    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task A_waiting_delete_of_L_never_takes_the_L_of_a_later_move(bool sameNode, bool scripts)
    {
        await using var kit = await StartNoOriginAsync(scripts);
        AtFirstDelete(kit, () => throw new TimeoutException("The command was not sent."));
        (await FillOverAsync(kit)).Outcome.Should().Be(WriteOutcome.Unknown);

        await kit.Kit.SetStateAsync("S4", direction: "rev");
        await kit.Db.KeyDeleteAsync(kit.N("k"));
        await kit.Kit.SetStateAsync("S1");
        var writer = sameNode ? kit.Client : kit.CreatePeer();
        (await writer.SetAsync("k", KeyMoveHashKit.Items(("a", "3")), Fill(), Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        await kit.Kit.SetStateAsync("S3");
        kit.Client.InFlightKeys.Should().Equal("k");

        await kit.Client.Retries.RunDueAsync(all: true);

        (await kit.FieldsAsync(kit.L("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["a"] = "3" });
        kit.Client.InFlightKeys.Should().BeEmpty();
    }

    [Fact]
    public async Task A_waiting_delete_of_L_waits_while_the_node_does_not_know_its_move()
    {
        await using var kit = await StartNoOriginAsync();
        AtFirstDelete(kit, () => throw new TimeoutException("The command was not sent."));
        (await FillOverAsync(kit)).Outcome.Should().Be(WriteOutcome.Unknown);
        var known = kit.Kit.Plane.Rules;

        kit.Kit.Plane.Rules = known with { Acting = known.Acting! with { MoveId = null } };
        await kit.Client.Retries.RunDueAsync(all: true);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeTrue();

        kit.Kit.Plane.Rules = known;
        await kit.Client.Retries.RunDueAsync(all: true);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        kit.Client.InFlightKeys.Should().BeEmpty();
    }

    // In a cluster each side has its own record, and the one of L can be ahead.
    [Theory]
    [InlineData("S3", "fwd", true)]
    [InlineData("S3", "fwd", false)]
    [InlineData("S4", "fwd", true)]
    [InlineData("S1", "rev", true)]
    public async Task A_fill_refused_at_the_delete_of_L_does_not_reach_N(string state, string direction, bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, cluster: true);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state, direction: direction);
        await kit.SetAsync(kit.L("k"), PartlyRead);
        await kit.Db.HashSetAsync(kit.Kit.Names.ControlFor(kit.Kit.Group, kit.L("k")), "id", "ahead");

        (await FillOverAsync(kit)).Outcome.Should().Be(WriteOutcome.NotSent);

        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeTrue();
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    [Fact]
    public async Task A_NoOrigin_fill_that_loses_to_a_hash_of_N_keeps_L()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        await kit.SetAsync(kit.L("k"), PartlyRead);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["w"] = "won" });

        (await FillOverAsync(kit)).Outcome.Should().Be(WriteOutcome.NotSent);

        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeTrue();
    }

    // The fill replaces the fence, so a promoter that captured before it is refused and cannot overwrite the fill.
    [Fact]
    public async Task A_promoter_that_captured_before_a_fill_is_refused_at_its_publish()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        var keys = new FencedKeys(kit.Kit.Names.ForwardFence(kit.N("k")), kit.N("k"), kit.Kit.Names.ControlFor(kit.Kit.Group, kit.N("k")));
        var capture = await kit.Kit.Scripts.CaptureAsync(keys, kit.Kit.Id, kit.Kit.Cid, MoveScripts.NewNonce(), 60_000);
        capture.Captured.Should().BeTrue();

        (await kit.Client.FillAsync("k", KeyMoveHashKit.Items(("a", "1")), Fill(), null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        var staging = kit.Kit.Names.ForwardStaging(kit.N("k"), "late");
        await kit.Db.HashSetAsync(staging, "old", "copy");
        var published = await kit.Kit.Scripts.PublishHashAsync(keys, staging, kit.Kit.Id, new Publication(capture.Token!, capture.Gate!, kit.Kit.Cid, MoveScripts.NewNonce(), 60_000, MoveScripts.NoExpiry, MoveScripts.NoExpiry, true));

        published.Should().Be(MoveScripts.FenceMoved);
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["a"] = "1" });
    }

    [Fact]
    public async Task A_fill_that_loses_to_a_hash_of_N_returns_the_winner_and_a_cached_empty_winner_is_the_answer()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, standardNulls: true);
        await kit.Kit.PrepareAsync("k", "e");
        await kit.Kit.SetStateAsync("S3");
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["w"] = "won" });
        await kit.Db.HashSetAsync(kit.N("e"), "_metadata_", string.Empty);
        var box = new HashFillBox<Support.Item>();
        var empty = new HashFillBox<Support.Item>();

        (await kit.Client.FillAsync("k", KeyMoveHashKit.Items(("a", "1")), Fill(), box, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
        (await kit.Client.FillAsync("e", KeyMoveHashKit.Items(("a", "1")), Fill(), empty, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);

        box.Stored!.Keys.Should().BeEquivalentTo("w");
        empty.Lost.Should().BeTrue();
        empty.CachedEmpty.Should().BeTrue();
        empty.Stored.Should().BeNull();
        (await StagingAsync(kit)).Should().BeEmpty();
    }

    [Fact]
    public async Task In_S5_a_fill_is_a_standard_create_that_never_replaces_a_hash()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);

        (await kit.Client.FillAsync("k", KeyMoveHashKit.Items(("a", "1")), Fill(), null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await kit.Client.FillAsync("k", KeyMoveHashKit.Items(("z", "2")), Fill(), null, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);

        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["a"] = "1" });
        (await kit.Kit.FenceAsync("k")).Should().BeNull();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_managed_fill_replaces_a_tagged_hash_under_the_existing_guard(bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);
        await kit.Db.HashSetAsync(kit.N("k"), [new("old", "1"), new("_tags_", string.Empty)]);

        (await kit.Client.FillAsync("k", KeyMoveHashKit.Items(("fresh", "2")), Fill(), null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.AllFieldsAsync(kit.N("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["fresh"] = "2" });
        (await kit.Client.ReadAsync("k", null, Ct)).Kind.Should().Be(ReadOutcome.Found);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_watched_fill_checks_the_marker_in_its_transaction_and_loses_if_the_winner_changes_type(bool changesType)
    {
        RedisKey destination = default;
        var standaloneChecks = 0;
        var watchedChecks = 0;
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, useScripts: false, interceptDb: db =>
            InterceptingProxy.Wrap(db, (method, arguments) =>
            {
                if (method.Name == nameof(IDatabase.HashExistsAsync) && arguments[0] is RedisKey key && key == destination)
                {
                    standaloneChecks++;
                }

                return method.Name == nameof(IDatabase.CreateTransaction)
                    ? InterceptingProxy.Wrap(db.CreateTransaction(), (command, args) =>
                    {
                        if (command.Name == nameof(ITransaction.AddCondition) && args[0]!.ToString()!.Contains("_tags_", StringComparison.Ordinal))
                        {
                            watchedChecks++;
                            if (changesType)
                            {
                                db.StringSet(destination, "winner");
                            }
                        }

                        return InterceptingProxy.Proceed;
                    })
                    : InterceptingProxy.Proceed;
            }));
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);
        destination = kit.N("k");
        await kit.Db.HashSetAsync(destination, "old", "1");
        if (changesType)
        {
            await kit.Db.HashSetAsync(destination, "_tags_", RedisValue.EmptyString);
        }

        var result = await kit.Client.FillAsync("k", KeyMoveHashKit.Items(("fresh", "2")), Fill(), null, Ct);

        result.Outcome.Should().Be(WriteOutcome.NotSent);
        standaloneChecks.Should().Be(0);
        watchedChecks.Should().Be(1);
        if (changesType)
        {
            (await kit.Db.StringGetAsync(destination)).ToString().Should().Be("winner");
        }
        else
        {
            (await kit.Db.HashGetAsync(destination, "old")).ToString().Should().Be("1");
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_managed_merge_clears_the_tags_marker_and_keeps_other_fields(bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);
        await kit.Db.HashSetAsync(kit.N("k"), [new("old", "1"), new("_tags_", string.Empty)]);

        (await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("fresh", "2")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.Db.HashExistsAsync(kit.N("k"), "_tags_")).Should().BeFalse();
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["old"] = "1", ["fresh"] = "2" });
    }

    [Fact]
    public async Task A_fill_with_nothing_to_store_or_no_life_left_is_not_sent_and_an_empty_hash_is_a_cached_empty_hash_where_nulls_are_cached()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");

        (await kit.Client.FillAsync("k", KeyMoveHashKit.Items(), Fill(), null, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
        (await kit.Client.FillAsync("k", KeyMoveHashKit.Items(("a", "1")), Fill(kit.Kit.Clock.ToDateTimeOffset(TimeSpan.FromSeconds(-1))), null, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();

        await using var nulls = await KeyMoveHashKit.CreateAsync(fixture, standardNulls: true);
        await nulls.Kit.PrepareAsync("k");
        await nulls.Kit.SetStateAsync("S3");
        (await nulls.Client.FillAsync("k", KeyMoveHashKit.Items(), Fill(), null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await nulls.AllFieldsAsync(nulls.N("k"))).Should().ContainKey("_metadata_");
    }

    // The deadline of a fill is an absolute time that holds to the publication: time spent staging or waiting for a new identity is not given back.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_fill_delayed_past_its_deadline_between_staging_and_publication_publishes_nothing(bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        var before = await kit.Kit.FenceAsync("k");
        kit.Kit.Schedule.Hook = (step, _) =>
        {
            if (step == SchedulePointStep.Fill)
            {
                kit.Kit.Time.Advance(TimeSpan.FromMilliseconds(1200));
            }

            return Task.CompletedTask;
        };

        var serverNow = await KeyMoveKit.ServerTimeAsync(kit.Db);
        kit.Kit.Time.UtcOffset = serverNow - kit.Kit.Clock.GetUtcNow();
        var filled = await kit.Client.FillAsync("k", KeyMoveHashKit.Items(("a", "1")), Fill(serverNow.AddMilliseconds(700)), null, Ct);

        filled.Outcome.Should().Be(WriteOutcome.NotSent);
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.Kit.FenceAsync("k")).Should().Be(before, "a fill that publishes nothing replaces nothing");
        (await StagingAsync(kit)).Should().BeEmpty();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_fill_that_reruns_for_a_new_identity_keeps_the_original_deadline_and_does_not_get_its_life_again(bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        var retryDelay = TimeSpan.FromMilliseconds(2500);
        kit.Kit.Schedule.Hook = async (step, nth) =>
        {
            if (step == SchedulePointStep.Fill && nth == 1)
            {
                kit.Kit.Time.Advance(retryDelay);
                await kit.Kit.SetStateAsync("S3");
            }
        };

        var serverNow = await KeyMoveKit.ServerTimeAsync(kit.Db);
        kit.Kit.Time.UtcOffset = serverNow - kit.Kit.Clock.GetUtcNow() - retryDelay;
        var filled = await kit.Client.FillAsync("k", KeyMoveHashKit.Items(("a", "1")), Fill(serverNow.AddMilliseconds(1500)), null, Ct);

        filled.Outcome.Should().Be(WriteOutcome.Committed);
        kit.Kit.Schedule.Steps.Count(s => s == SchedulePointStep.Fill).Should().Be(2, "the identity changed under the first attempt");
        var left = await kit.Db.KeyTimeToLiveAsync(kit.N("k"));
        left!.Value.Should().BeLessThan(TimeSpan.FromMilliseconds(2000), "the life is what is left of the first deadline, not four seconds again");
        left.Value.Should().BeGreaterThan(TimeSpan.Zero);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_fill_with_no_deadline_has_no_expiry_and_one_whose_deadline_has_passed_stages_and_sends_nothing(bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts);
        await kit.Kit.PrepareAsync("k", "late");
        await kit.Kit.SetStateAsync("S3");

        (await kit.Client.FillAsync("k", KeyMoveHashKit.Items(("a", "1")), Fill(), null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        kit.Kit.Schedule.Reset();
        var expired = await kit.Client.FillAsync("late", KeyMoveHashKit.Items(("a", "1")), Fill(kit.Kit.Clock.ToDateTimeOffset(TimeSpan.FromMilliseconds(-5))), null, Ct);

        (await kit.Db.KeyTimeToLiveAsync(kit.N("k"))).Should().BeNull();
        expired.Outcome.Should().Be(WriteOutcome.NotSent);
        kit.Kit.Schedule.Steps.Should().NotContain(SchedulePointStep.StageHash);
        (await kit.Kit.ExistsAsync(kit.N("late"))).Should().BeFalse();
    }

    // The script itself refuses a deadline that passed on the server's clock, and the transaction fallback sets the expiry as an absolute time.
    [Fact]
    public async Task The_fill_script_refuses_a_deadline_that_has_passed_and_deletes_the_staging_key_and_one_in_time_keeps_the_absolute_expiry()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k", "late");
        await kit.Kit.SetStateAsync("S3");
        var names = kit.Kit.Names;
        var inTime = names.ForwardStaging(kit.N("k"), "t1");
        var tooLate = names.ForwardStaging(kit.N("late"), "t2");
        await kit.Db.HashSetAsync(inTime, "a", "1");
        await kit.Db.HashSetAsync(tooLate, "a", "1");
        var deadline = kit.Kit.Clock.ToDateTimeOffset(TimeSpan.FromMinutes(5));

        var published = await kit.Kit.Scripts.FillHashUntilAsync(kit.N("k"), names.ControlFor(kit.Kit.Group, kit.N("k")), inTime, kit.Kit.Id, deadline.ToUnixTimeMilliseconds(), null);
        var late = await kit.Kit.Scripts.FillHashUntilAsync(kit.N("late"), names.ControlFor(kit.Kit.Group, kit.N("late")), tooLate, kit.Kit.Id, kit.Kit.Clock.ToDateTimeOffset(TimeSpan.FromSeconds(-1)).ToUnixTimeMilliseconds(), null);

        published.Should().Be(MoveScripts.Published);
        await RedisFixture.AssertExpiryAsync(kit.Db, kit.N("k"), deadline);
        late.Should().Be(MoveScripts.Late);
        (await kit.Kit.ExistsAsync(kit.N("late"))).Should().BeFalse();
        (await kit.Db.KeyExistsAsync(tooLate)).Should().BeFalse("a refused fill leaves no staging key");
    }

    // The library hash of a key that has moved can hold metadata; the older in-place format cannot, so a write of it is refused where it would be stored there.
    [Fact]
    public async Task A_fill_that_carries_metadata_is_refused_in_S1_where_L_cannot_hold_it_and_stored_where_L_can()
    {
        var metadata = new Dictionary<string, string?> { ["owner"] = "me" };
        await using var plain = await KeyMoveHashKit.CreateAsync(fixture);
        await plain.Kit.PrepareAsync("k");
        await plain.Kit.SetStateAsync("S1", nPop: 0);
        await using var library = await KeyMoveHashKit.CreateAsync(fixture, inPlace: new ItemHashCodec(false, true));
        await library.Kit.PrepareAsync("k");
        await library.Kit.SetStateAsync("S1", nPop: 0);

        using var meters = new MeterCollector(plain.Kit.Cid);

        var refused = async () => await plain.Client.FillAsync("k", KeyMoveHashKit.Items(("a", "1")), new HashWriteOptions(HashCacheSetOption.KeyReplace, null, metadata), null, Ct);
        var stored = await library.Client.FillAsync("k", KeyMoveHashKit.Items(("a", "1")), new HashWriteOptions(HashCacheSetOption.KeyReplace, null, metadata), null, Ct);

        await refused.Should().ThrowAsync<CacheUnavailableException>();
        meters.Count(RouterTelemetry.KeyMoveMemberRefused, "reason", RouterTelemetry.RefusedHashMetadata).Should().Be(1);
        (await plain.Kit.ExistsAsync(plain.L("k"))).Should().BeFalse("nothing is stored by a refused write");
        stored.Outcome.Should().Be(WriteOutcome.Committed);
        (await library.AllFieldsAsync(library.L("k"))).Keys.Should().Contain("_metadata_");
    }

    private static async Task<List<StackExchange.Redis.RedisKey>> StagingAsync(KeyMoveHashKit kit)
    {
        await Task.CompletedTask;
        return [.. kit.Kit.Mux.GetServers().Where(s => !s.IsReplica).SelectMany(s => s.Keys(pattern: $"*{kit.Kit.Unique}*:stg:*").Concat(s.Keys(pattern: $"*{kit.Kit.Unique}*:s:*")))];
    }

    private static void AtFirstDelete(KeyMoveHashKit kit, Func<Task> act)
    {
        var acted = false;
        kit.Kit.Schedule.Hook = async (step, _) =>
        {
            if (step == SchedulePointStep.SourceDelete && !acted)
            {
                acted = true;
                await act();
            }
        };
    }

    private static async Task MoveBackAsync(KeyMoveHashKit kit)
    {
        await kit.Db.KeyDeleteAsync([kit.L("k"), kit.N("k")]);
        await kit.SetAsync(kit.L("k"), new Dictionary<string, string> { ["a"] = "2" });
    }

    private static async Task<WriteResult> FillOverAsync(KeyMoveHashKit kit, bool unreadable = true) =>
        await kit.Client.FillAsync("k", KeyMoveHashKit.Items(("a", "2")), Fill(), new HashFillBox<Support.Item> { ObservedUnreadable = unreadable }, Ct);

    private static HashWriteOptions Fill(DateTimeOffset? deadline = null) => new(HashCacheSetOption.KeyReplace, deadline);

    private async Task<KeyMoveHashKit> StartNoOriginAsync(bool scripts = true)
    {
        var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin: true);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        await kit.SetAsync(kit.L("k"), PartlyRead);
        return kit;
    }
}
