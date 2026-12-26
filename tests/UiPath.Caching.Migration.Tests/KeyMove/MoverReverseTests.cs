using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The reverse mover: a scan of N that moves every owned key back to L under GL.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class MoverReverseTests(RedisFixture fixture)
{
    private static readonly TimeSpan Hour = TimeSpan.FromHours(1);
    private static readonly TimeSpan Minute = TimeSpan.FromMinutes(1);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_reverse_pass_moves_every_key_of_N_to_L_short_ones_included_and_records_its_pass()
    {
        await using var kit = await MoverKit.CreateAsync(fixture, groupMin: Hour);
        await kit.SeedStandardAsync(new Dictionary<string, (string, TimeSpan?)>
        {
            ["ok"] = ("v", null),
            ["ttl"] = ("v2", Hour),
            ["short"] = ("v3", TimeSpan.FromMinutes(1)),
        });

        await kit.RunOnePassAsync(kit.Host(state: () => kit.State(direction: "rev")), "rev");

        foreach (var (key, value) in new[] { ("ok", "v"), ("ttl", "v2"), ("short", "v3") })
        {
            (await kit.Kit.GetAsync(kit.Kit.L(key))).Should().Be(value);
            (await kit.Kit.ExistsAsync(kit.Kit.N(key))).Should().BeFalse();
        }

        (await kit.Db.KeyTimeToLiveAsync(kit.Kit.L("ttl")))!.Value.Should().BeGreaterThan(TimeSpan.FromMinutes(59));
        (await kit.Kit.ExistsAsync(kit.Kit.Names.ReverseFence(kit.Kit.L("ok")).ToString())).Should().BeTrue();
        (await kit.ProgressAsync()).Should().BeEquivalentTo(new Dictionary<string, long> { ["moved"] = 3 });
        (await kit.PassedAsync("fwd")).Should().BeFalse("a reverse pass records under its own direction");
    }

    [Fact]
    public async Task A_reverse_pass_replaces_an_older_copy_in_L_because_N_is_the_authority()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedStandardAsync(new Dictionary<string, (string, TimeSpan?)> { ["k"] = ("new", null) });
        await kit.Db.StringSetAsync(kit.Kit.L("k"), "old");

        await kit.RunOnePassAsync(kit.Host(state: () => kit.State(direction: "rev")), "rev");

        (await kit.Kit.GetAsync(kit.Kit.L("k"))).Should().Be("new");
        (await kit.Kit.ExistsAsync(kit.Kit.N("k"))).Should().BeFalse();
    }

    // Reads go past a null that the standard format does not store, so what is beside it on L is the value of the key.
    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task A_standard_null_that_reads_go_past_moves_back_as_a_delete_and_leaves_the_value_beside_it(bool inPlaceNulls, bool useScripts)
    {
        await using var kit = await MoverKit.CreateAsync(fixture, noOrigin: true, inPlaceCodec: new ItemCodec(inPlaceNulls ? "null:"u8.ToArray() : null), useScripts: useScripts);
        await kit.SeedStandardAsync(new Dictionary<string, (string, TimeSpan?)> { ["k"] = ("null:", null) });
        await kit.Db.StringSetAsync(kit.Kit.L("k"), "served");

        await kit.RunOnePassAsync(kit.Host(state: () => kit.State(direction: "rev")), "rev");

        (await kit.Kit.GetAsync(kit.Kit.L("k"))).Should().Be("served");
        (await kit.Kit.ExistsAsync(kit.Kit.N("k"))).Should().BeFalse();
        (await kit.ProgressAsync()).Should().BeEmpty("nothing was copied and nothing was skipped, as for a hash");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_standard_null_that_reads_stop_at_replaces_an_older_copy_in_L(bool useScripts)
    {
        var codec = new ItemCodec("null:"u8.ToArray());
        await using var kit = await MoverKit.CreateAsync(fixture, noOrigin: true, standardCodec: codec, inPlaceCodec: codec, useScripts: useScripts);
        await kit.SeedStandardAsync(new Dictionary<string, (string, TimeSpan?)> { ["k"] = ("null:", null) });
        await kit.Db.StringSetAsync(kit.Kit.L("k"), "older");

        await kit.RunOnePassAsync(kit.Host(state: () => kit.State(direction: "rev")), "rev");

        (await kit.Kit.GetAsync(kit.Kit.L("k"))).Should().Be("null:");
        (await kit.Kit.ExistsAsync(kit.Kit.N("k"))).Should().BeFalse();
        (await kit.ProgressAsync()).Should().BeEquivalentTo(new Dictionary<string, long> { ["moved"] = 1 });
    }

    // The in-place format stores no nulls, so the null stays on N until N ends. Reads must not go on to the older L that it hid.
    [Theory]
    [InlineData("sweep", false, true)]
    [InlineData("sweep", false, false)]
    [InlineData("expiry", false, true)]
    [InlineData("expiry", true, true)]
    [InlineData("expiry", true, false)]
    public async Task A_standard_null_that_stays_never_ends_as_the_older_in_place_value(string end, bool noOrigin, bool useScripts)
    {
        await using var kit = await MoverKit.CreateAsync(fixture, noOrigin: noOrigin, standardCodec: new ItemCodec("null:"u8.ToArray()), useScripts: useScripts);
        await kit.SeedStandardAsync(new Dictionary<string, (string, TimeSpan?)> { ["k"] = ("null:", null) });
        await kit.Db.StringSetAsync(kit.Kit.L("k"), "older");

        await kit.RunOnePassAsync(kit.Host(state: () => kit.State(direction: "rev")), "rev");

        (await kit.ProgressAsync()).Should().BeEquivalentTo(new Dictionary<string, long> { ["skipped:null_not_cached"] = 1 });
        (await kit.Kit.GetAsync(kit.Kit.N("k"))).Should().Be("null:");
        (await kit.Kit.Client.ReadAsync("k", Ct)).Stops.Should().BeTrue("the null is still the answer");

        await EndStandardAsync(kit, end, useScripts);

        (await kit.Kit.Client.ReadAsync("k", Ct)).Should().Be(PathRead<Item>.Of(ReadOutcome.Absent));
    }

    [Theory]
    [InlineData("junk:current", "unreadable", true)]
    [InlineData("junk:current", "unreadable", false)]
    [InlineData(TaggedItemCodec.Unencodable, "encode_failed", true)]
    [InlineData(TaggedItemCodec.Unencodable, "encode_failed", false)]
    public async Task A_standard_value_that_cannot_move_back_never_ends_as_the_older_in_place_value(string stored, string reason, bool useScripts)
    {
        await using var kit = await MoverKit.CreateAsync(fixture, noOrigin: true, inPlaceCodec: new TaggedItemCodec("l:"), useScripts: useScripts);
        await kit.SeedStandardAsync(new Dictionary<string, (string, TimeSpan?)> { ["k"] = (stored, null) });
        await kit.Db.StringSetAsync(kit.Kit.L("k"), "l:older");

        (await kit.Target.MoveBackAsync("k", kit.Kit.Id, AlwaysOwned.Instance, Ct)).Should().Be(MoveResult.Skip(reason));

        (await kit.Kit.GetAsync(kit.Kit.N("k"))).Should().Be(stored);
        (await kit.Kit.Client.ReadAsync("k", Ct)).FallsThrough.Should().BeFalse("a read stops at the standard key while it is there");

        await EndStandardAsync(kit, "expiry", useScripts);

        (await kit.Kit.Client.ReadAsync("k", Ct)).Should().Be(PathRead<Item>.Of(ReadOutcome.Absent));
    }

    // The server refuses the publish because the life of N is over, and no later pass finds N.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_standard_value_whose_life_ends_before_its_publish_never_ends_as_the_older_in_place_value(bool gone)
    {
        var before = () => Task.CompletedTask;
        await using var kit = await MoverKit.CreateAsync(fixture, noOrigin: true, interceptDb: db => PastDeadline(db, () => before()));
        before = () => gone ? EndStandardAfterAsync(kit.Kit, Minute) : Task.CompletedTask;
        await kit.SeedStandardAsync(new Dictionary<string, (string, TimeSpan?)> { ["k"] = ("current", Minute) });
        await kit.Db.StringSetAsync(kit.Kit.L("k"), "older");

        (await kit.Target.MoveBackAsync("k", kit.Kit.Id, AlwaysOwned.Instance, Ct)).Should().Be(MoveResult.Skip("expiring"));

        await EndStandardAsync(kit, "expiry", useScripts: true);

        (await kit.Kit.Client.ReadAsync("k", Ct)).Should().Be(PathRead<Item>.Of(ReadOutcome.Absent));
    }

    // The deadline of a publish counts from its capture, so it can pass before the life of N does. A copy that another node made lives until then.
    [Fact]
    public async Task A_publish_past_its_deadline_leaves_the_copy_of_another_node_that_has_life_left()
    {
        var before = () => Task.CompletedTask;
        await using var kit = await MoverKit.CreateAsync(fixture, noOrigin: true, interceptDb: db => PastDeadline(db, () => before()));
        before = () => EndStandardAfterAsync(kit.Kit, TimeSpan.FromSeconds(59));
        await kit.SeedStandardAsync(new Dictionary<string, (string, TimeSpan?)> { ["k"] = ("current", Minute) });
        await kit.Db.StringSetAsync(kit.Kit.L("k"), "current");

        (await kit.Target.MoveBackAsync("k", kit.Kit.Id, AlwaysOwned.Instance, Ct)).Should().Be(MoveResult.Skip("duplicate"));

        (await kit.Kit.GetAsync(kit.Kit.L("k"))).Should().Be("current");
    }

    // The value ends by its own TTL between its read and the delete of the older copy, and no later pass finds it. The time that the read took counts too.
    [Theory]
    [InlineData("big:current", "too_large", true, false)]
    [InlineData("big:current", "too_large", false, false)]
    [InlineData("junk:current", "unreadable", true, false)]
    [InlineData("junk:current", "unreadable", false, false)]
    [InlineData("big:current", "too_large", true, true)]
    [InlineData("junk:current", "unreadable", false, true)]
    public async Task A_standard_value_that_ends_after_its_read_never_ends_as_the_older_in_place_value(string stored, string reason, bool useScripts, bool cluster)
    {
        var schedule = new RecordingSchedule();
        await using var kit = await MoverKit.CreateAsync(fixture, noOrigin: true, schedule: schedule, useScripts: useScripts, cluster: cluster);
        await kit.SeedStandardAsync(new Dictionary<string, (string, TimeSpan?)> { ["k"] = (stored, Minute) });
        await kit.Db.StringSetAsync(kit.Kit.L("k"), "older");
        schedule.Hook = async (step, _) =>
        {
            if (step == SchedulePointStep.ReadSource)
            {
                kit.Kit.Time.Manual.Advance(TimeSpan.FromSeconds(10));
            }
            else if (step == SchedulePointStep.Publish)
            {
                await EndStandardAfterAsync(kit.Kit, TimeSpan.FromSeconds(50));
            }
        };

        (await kit.Target.MoveBackAsync("k", kit.Kit.Id, AlwaysOwned.Instance, Ct)).Should().Be(MoveResult.Skip(reason));

        (await kit.Kit.Client.ReadAsync("k", Ct)).Should().Be(PathRead<Item>.Of(ReadOutcome.Absent));
    }

    // It did not end by itself, so another node moved it and L is that copy.
    [Theory]
    [InlineData(60, 59, true, false)]
    [InlineData(60, 59, false, false)]
    [InlineData(60, 59, true, true)]
    [InlineData(null, 3600, true, false)]
    [InlineData(null, 3600, false, false)]
    public async Task A_standard_value_that_is_gone_before_its_life_is_over_leaves_the_copy_in_L(int? lifeSeconds, int elapsedSeconds, bool useScripts, bool cluster)
    {
        var schedule = new RecordingSchedule();
        await using var kit = await MoverKit.CreateAsync(fixture, noOrigin: true, schedule: schedule, useScripts: useScripts, cluster: cluster);
        await kit.SeedStandardAsync(new Dictionary<string, (string, TimeSpan?)> { ["k"] = ("junk:current", lifeSeconds is { } life ? TimeSpan.FromSeconds(life) : null) });
        await kit.Db.StringSetAsync(kit.Kit.L("k"), "current");
        schedule.Hook = (step, _) => step == SchedulePointStep.Publish ? EndStandardAfterAsync(kit.Kit, TimeSpan.FromSeconds(elapsedSeconds)) : Task.CompletedTask;

        (await kit.Target.MoveBackAsync("k", kit.Kit.Id, AlwaysOwned.Instance, Ct)).Should().Be(MoveResult.Skip("duplicate"));

        (await kit.Kit.GetAsync(kit.Kit.L("k"))).Should().Be("current");
    }

    [Fact]
    public async Task A_forward_pass_leaves_standard_only_keys_in_N()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync("fwd");
        await kit.Db.StringSetAsync(kit.Kit.N("back"), "n");

        await kit.RunOnePassAsync(kit.Host());

        (await kit.Kit.GetAsync(kit.Kit.N("back"))).Should().Be("n", "a forward pass scans L only");
        (await kit.Kit.ExistsAsync(kit.Kit.L("back"))).Should().BeFalse();
    }

    [Fact]
    public async Task A_reverse_pass_preserves_in_place_only_keys_while_moving_standard_keys()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedStandardAsync(new Dictionary<string, (string, TimeSpan?)> { ["standard-only"] = ("standard", null) });
        await kit.Kit.PrepareAsync("in-place-only");
        await kit.Db.StringSetAsync(kit.Kit.L("in-place-only"), "in-place");

        await kit.RunOnePassAsync(kit.Host(state: () => kit.State(direction: "rev")), "rev");

        (await kit.Kit.GetAsync(kit.Kit.L("in-place-only"))).Should().Be("in-place");
        (await kit.Kit.GetAsync(kit.Kit.L("standard-only"))).Should().Be("standard");
        (await kit.Kit.ExistsAsync(kit.Kit.N("standard-only"))).Should().BeFalse();
    }

    [Fact]
    public async Task A_reverse_pass_does_not_start_while_the_node_acts_under_the_other_direction()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedStandardAsync(new Dictionary<string, (string, TimeSpan?)> { ["k"] = ("v", null) });
        var stateRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var host = kit.Host(state: () =>
        {
            stateRead.TrySetResult();
            return kit.State();
        });

        host.Start();
        try
        {
            await stateRead.Task.WaitAsync(Ct);
            await kit.PollClock(host).NextTimerAsync(Ct);

            host.GetRunningUnits().Should().BeEmpty();
            (await kit.PassedAsync("fwd")).Should().BeFalse();
            (await kit.PassedAsync("rev")).Should().BeFalse();
        }
        finally
        {
            await host.StopAsync();
        }

        (await kit.Kit.GetAsync(kit.Kit.N("k"))).Should().Be("v");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_oversized_standard_value_clears_its_in_place_copy_and_reads_as_a_miss_after_the_release_sweep(bool useScripts)
    {
        await using var kit = await MoverKit.CreateAsync(fixture, useScripts: useScripts);
        await kit.SeedStandardAsync(new Dictionary<string, (string, TimeSpan?)> { ["k"] = ("big:current", null) });
        var inPlace = kit.Kit.L("k");
        var fence = kit.Kit.Names.ReverseFence(inPlace);
        await kit.Db.StringSetAsync(inPlace, "old");
        await kit.Db.StringSetAsync(fence, "before");

        await kit.RunOnePassAsync(kit.Host(state: () => kit.State(direction: "rev")), "rev");

        (await kit.ProgressAsync()).Should().BeEquivalentTo(new Dictionary<string, long> { ["skipped:too_large"] = 1 });
        (await kit.Kit.GetAsync(kit.Kit.N("k"))).Should().Be("big:current");
        (await kit.Kit.ExistsAsync(inPlace)).Should().BeFalse();
        ((string?)await kit.Db.StringGetAsync(fence)).Should().NotBeNullOrEmpty().And.NotBe("before");

        await SweepReleasedStandardAsync(kit, useScripts);

        (await kit.Kit.ExistsAsync(kit.Kit.N("k"))).Should().BeFalse();
        (await kit.Kit.Client.ReadAsync("k", Ct)).Kind.Should().Be(ReadOutcome.Absent);
    }

    [Theory]
    [InlineData("big:current")]
    [InlineData("junk:current")]
    [InlineData("null:")]
    public async Task A_standard_snapshot_that_cannot_move_does_not_delete_a_newer_fenced_reverse_write(string stored)
    {
        var schedule = new PausingSchedule(SchedulePointStep.Publish);
        await using var kit = await MoverKit.CreateAsync(fixture, schedule: schedule, standardCodec: new ItemCodec("null:"u8.ToArray()));
        await kit.SeedStandardAsync(new Dictionary<string, (string, TimeSpan?)> { ["k"] = (stored, null) });
        await kit.Db.StringSetAsync(kit.Kit.L("k"), "old");

        var moving = kit.Target.MoveBackAsync("k", kit.Kit.Id, AlwaysOwned.Instance, Ct).AsTask();
        try
        {
            (await Task.WhenAny(schedule.ReachedAsync, moving)).Should().NotBeSameAs(moving, "the older copy is deleted under the fence");
            (await kit.Kit.Client.SetAsync("k", new Item("new"), null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        }
        finally
        {
            schedule.Release();
        }

        (await moving).SkipReason.Should().Be("duplicate");
        (await kit.Kit.GetAsync(kit.Kit.L("k"))).Should().Be("new");
    }

    // One node reads the value and moves it back while the mover of another, which cannot read it, clears the older copy. Neither delete may take the last copy.
    [Theory]
    [InlineData(nameof(SchedulePointStep.ConfirmDestination), false, true)]
    [InlineData(nameof(SchedulePointStep.CompareDelete), false, true)]
    [InlineData(nameof(SchedulePointStep.CompareDelete), false, false)]
    [InlineData(nameof(SchedulePointStep.CompareDelete), true, true)]
    [InlineData(nameof(SchedulePointStep.CompareDelete), true, false)]
    public async Task A_value_is_kept_when_a_mover_that_cannot_read_it_clears_the_copy_that_another_node_just_moved_back(string step, bool byMover, bool useScripts)
    {
        await using var kit = await StartWithStandardAsync(useScripts);
        MoveResult? other = null;
        kit.Schedule.Hook = async (at, _) =>
        {
            if (at.ToString() == step && other is null)
            {
                other = await MoverThatCannotRead(kit, NoSchedulePoint.Instance).MoveBackAsync("k", kit.Id, AlwaysOwned.Instance, Ct);
            }
        };

        if (byMover)
        {
            await new KeyMover<Item>(kit.Client.Parts).MoveBackAsync("k", kit.Id, AlwaysOwned.Instance, Ct);
        }
        else
        {
            (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(new Item("current"));
        }

        other.Should().Be(MoveResult.Skip("unreadable"));
        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(new Item("current"));
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_mover_that_cannot_read_a_value_leaves_the_copy_in_L_once_another_node_has_moved_it_back(bool useScripts, bool cluster)
    {
        await using var kit = await StartWithStandardAsync(useScripts, cluster);
        var pause = new PausingSchedule(SchedulePointStep.Publish);
        Task<MoveResult>? other = null;
        kit.Schedule.Hook = async (at, _) =>
        {
            if (at == SchedulePointStep.ConfirmDestination && other is null)
            {
                other = MoverThatCannotRead(kit, pause).MoveBackAsync("k", kit.Id, AlwaysOwned.Instance, Ct).AsTask();
                await Task.WhenAny(pause.ReachedAsync, other);
            }
        };

        try
        {
            (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(new Item("current"));
            (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        }
        finally
        {
            pause.Release();
        }

        (await other!).Should().Be(MoveResult.Skip("duplicate"));
        (await kit.GetAsync(kit.L("k"))).Should().Be("current");
    }

    // Another node removes the copy before the delete of N, so N stays and the key has not moved.
    [Theory]
    [InlineData(nameof(SchedulePointStep.CompareDelete), true, false)]
    [InlineData(nameof(SchedulePointStep.CompareDelete), false, false)]
    [InlineData(nameof(SchedulePointStep.ConfirmDestination), true, true)]
    [InlineData(nameof(SchedulePointStep.ConfirmDestination), false, true)]
    public async Task A_move_back_whose_copy_is_gone_before_the_delete_of_N_is_not_counted_as_moved(string step, bool useScripts, bool cluster)
    {
        await using var kit = await StartWithStandardAsync(useScripts, cluster);
        kit.Schedule.Hook = (at, _) => at.ToString() == step ? kit.Db.KeyDeleteAsync(kit.L("k")) : Task.CompletedTask;
        var mover = new KeyMover<Item>(kit.Client.Parts);

        (await mover.MoveBackAsync("k", kit.Id, AlwaysOwned.Instance, Ct)).Should().Be(MoveResult.Skip("refused"));
        (await kit.GetAsync(kit.N("k"))).Should().Be("current");

        kit.Schedule.Hook = null;
        (await mover.MoveBackAsync("k", kit.Id, AlwaysOwned.Instance, Ct)).Moved.Should().BeTrue();
        (await kit.GetAsync(kit.L("k"))).Should().Be("current");
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task A_move_back_whose_copy_was_gone_once_tries_again(bool bothSides, bool useScripts)
    {
        await using var kit = await StartWithStandardAsync(useScripts);
        List<RedisKey> gone = [kit.L("k")];
        if (bothSides)
        {
            gone.Add(kit.N("k"));
        }

        kit.Schedule.Hook = (at, nth) => at == SchedulePointStep.CompareDelete && nth == 1 ? kit.Db.KeyDeleteAsync([.. gone]) : Task.CompletedTask;

        var result = await new KeyMover<Item>(kit.Client.Parts).MoveBackAsync("k", kit.Id, AlwaysOwned.Instance, Ct);

        result.Moved.Should().Be(!bothSides);
        result.Should().NotBe(MoveResult.Skip("refused"));
        (await kit.GetAsync(kit.L("k"))).Should().Be(bothSides ? null : "current");
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_forward_move_whose_copy_is_gone_before_the_delete_of_L_still_counts_as_moved(bool useScripts)
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture, useScripts);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3");
        await kit.Db.StringSetAsync(kit.L("k"), "current");
        kit.Schedule.Hook = (at, _) => at == SchedulePointStep.CompareDelete ? kit.Db.KeyDeleteAsync(kit.N("k")) : Task.CompletedTask;

        (await new KeyMover<Item>(kit.Client.Parts).MoveAsync("k", TimeSpan.Zero, kit.Id, AlwaysOwned.Instance, null, Ct)).Moved.Should().BeTrue();

        (await kit.GetAsync(kit.L("k"))).Should().Be("current");
    }

    // Only the time since the read of N was sent counts against the life that the read gave.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_slow_capture_is_not_taken_from_the_life_of_a_standard_value(bool useScripts)
    {
        await using var kit = await StartWithStandardAsync(useScripts);
        await kit.Db.StringSetAsync(kit.N("k"), "current", Minute);
        await kit.Db.StringSetAsync(kit.L("k"), "current");
        var schedule = new RecordingSchedule
        {
            Hook = async (step, _) =>
            {
                if (step == SchedulePointStep.Capture)
                {
                    kit.Time.Manual.Advance(TimeSpan.FromMinutes(2));
                }
                else if (step == SchedulePointStep.Publish)
                {
                    await kit.Db.KeyDeleteAsync(kit.N("k"));
                }
            },
        };

        (await MoverThatCannotRead(kit, schedule).MoveBackAsync("k", kit.Id, AlwaysOwned.Instance, Ct)).Should().Be(MoveResult.Skip("duplicate"));

        (await kit.GetAsync(kit.L("k"))).Should().Be("current");
    }

    // The bound on the capture guards a publish. A key that cannot move is not read faster by the next pass, so it must not hold the step.
    [Theory]
    [InlineData("junk:current", "unreadable")]
    [InlineData("null:", "null_not_cached")]
    [InlineData("big:current", "too_large")]
    public async Task A_slow_read_of_a_standard_value_that_cannot_move_back_keeps_its_skip_reason_and_the_pass(string stored, string reason)
    {
        var schedule = new RecordingSchedule();
        await using var kit = await MoverKit.CreateAsync(fixture, noOrigin: true, schedule: schedule, standardCodec: new ItemCodec("null:"u8.ToArray()));
        schedule.Hook = (step, _) =>
        {
            if (step == SchedulePointStep.ReadSource)
            {
                kit.Kit.Time.Manual.Advance(TimeSpan.FromMilliseconds(600));
            }

            return Task.CompletedTask;
        };
        await kit.SeedStandardAsync(new Dictionary<string, (string, TimeSpan?)> { ["k"] = (stored, null) });
        await kit.Db.StringSetAsync(kit.Kit.L("k"), "older");

        await kit.RunOnePassAsync(kit.Host(state: () => kit.State(direction: "rev")), "rev");

        (await kit.ProgressAsync()).Should().BeEquivalentTo(new Dictionary<string, long> { ["skipped:" + reason] = 1 });
        (await kit.PassedAsync("rev")).Should().BeTrue();
        (await kit.Kit.GetAsync(kit.Kit.N("k"))).Should().Be(stored);
        (await kit.Kit.ExistsAsync(kit.Kit.L("k"))).Should().BeFalse();
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    public async Task A_reverse_pass_moves_every_key_of_a_cache_without_an_origin(bool useScripts, bool cluster)
    {
        await using var kit = await MoverKit.CreateAsync(fixture, noOrigin: true, groupMin: Hour, useScripts: useScripts, cluster: cluster);
        await kit.SeedStandardAsync(new Dictionary<string, (string, TimeSpan?)>
        {
            ["endless"] = ("v", null),
            ["short"] = ("v2", TimeSpan.FromMinutes(1)),
            ["both"] = ("new", Hour),
        });
        await kit.Db.StringSetAsync(kit.Kit.L("both"), "old");

        await kit.RunOnePassAsync(kit.Host(state: () => kit.State(direction: "rev")), "rev");

        foreach (var (key, value) in new[] { ("endless", "v"), ("short", "v2"), ("both", "new") })
        {
            (await kit.Kit.GetAsync(kit.Kit.L(key))).Should().Be(value);
            (await kit.Kit.ExistsAsync(kit.Kit.N(key))).Should().BeFalse();
        }

        (await kit.Db.KeyTimeToLiveAsync(kit.Kit.L("endless"))).Should().BeNull();
        (await kit.Db.KeyTimeToLiveAsync(kit.Kit.L("short")))!.Value.Should().BeLessThanOrEqualTo(TimeSpan.FromMinutes(1));
        (await kit.ProgressAsync()).Should().BeEquivalentTo(new Dictionary<string, long> { ["moved"] = 3 });
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_move_back_writes_nothing_once_the_group_is_copied_back(bool noOrigin)
    {
        await using var kit = await MoverKit.CreateAsync(fixture, noOrigin: noOrigin);
        await kit.SeedStandardAsync(new Dictionary<string, (string, TimeSpan?)> { ["k"] = ("standard", null) });
        await kit.Kit.SetStateAsync("S4", direction: "rev");
        await kit.Db.StringSetAsync(kit.Kit.L("k"), "in-place");
        await kit.Kit.AdvanceRecordsAsync("k", kit.Kit.Ep + 1, "newer");

        var result = await kit.Target.MoveBackAsync("k", kit.Kit.Id, AlwaysOwned.Instance, Ct);

        result.Moved.Should().BeFalse();
        (await kit.Kit.GetAsync(kit.Kit.L("k"))).Should().Be("in-place");
        (await kit.Kit.GetAsync(kit.Kit.N("k"))).Should().Be("standard");
    }

    [Theory]
    [InlineData(nameof(SchedulePointStep.Capture), false)]
    [InlineData(nameof(SchedulePointStep.Capture), true)]
    [InlineData(nameof(SchedulePointStep.ReadSource), false)]
    [InlineData(nameof(SchedulePointStep.ReadSource), true)]
    [InlineData(nameof(SchedulePointStep.Publish), false)]
    [InlineData(nameof(SchedulePointStep.Publish), true)]
    [InlineData(nameof(SchedulePointStep.CompareDelete), false)]
    [InlineData(nameof(SchedulePointStep.CompareDelete), true)]
    public async Task A_write_of_a_cache_without_an_origin_during_its_move_back_is_what_every_later_read_returns(string step, bool delete)
    {
        var schedule = new PausingSchedule(Enum.Parse<SchedulePointStep>(step));
        await using var kit = await MoverKit.CreateAsync(fixture, noOrigin: true, schedule: schedule);
        await kit.SeedStandardAsync(new Dictionary<string, (string, TimeSpan?)> { ["k"] = ("standard", null) });
        await kit.Db.StringSetAsync(kit.Kit.L("k"), "old");
        var expected = delete ? null : "new";

        var moving = kit.Target.MoveBackAsync("k", kit.Kit.Id, AlwaysOwned.Instance, Ct).AsTask();
        try
        {
            (await Task.WhenAny(schedule.ReachedAsync, moving)).Should().Be(schedule.ReachedAsync, "the move reaches the step");
            var write = delete ? kit.Kit.Client.RemoveAsync("k", Ct) : kit.Kit.Client.SetAsync("k", new Item("new"), null, Ct);
            (await write).Outcome.Should().Be(WriteOutcome.Committed);
            (await kit.Kit.Client.ReadAsync("k", Ct)).Value?.Name.Should().Be(expected);
        }
        finally
        {
            schedule.Release();
        }

        _ = await moving;

        (await kit.Kit.Client.ReadAsync("k", Ct)).Value?.Name.Should().Be(expected);
        (await kit.Kit.GetAsync(kit.Kit.L("k"))).Should().Be(expected);
        (await kit.Kit.ExistsAsync(kit.Kit.N("k"))).Should().BeFalse();
    }

    [Fact]
    public async Task A_target_with_no_reverse_move_leaves_the_key_in_N_and_its_pass_is_no_pass()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedStandardAsync(new Dictionary<string, (string, TimeSpan?)> { ["k"] = ("v", null) });
        var host = kit.Host(state: () => kit.State(direction: "rev"), wrap: inner => new CountingTarget(inner));

        host.Start();
        try
        {
            await kit.WaitPassAttemptAsync(host);
            (await kit.ProgressAsync()).Should().ContainKey("skipped:no_reverse");
        }
        finally
        {
            await host.StopAsync();
        }

        (await kit.Kit.GetAsync(kit.Kit.N("k"))).Should().Be("v");
        (await kit.PassedAsync("rev")).Should().BeFalse("a key that could not be moved back fails the pass");
    }

    [Fact]
    public async Task A_finished_reverse_pass_is_the_evidence_of_S3_rev_and_not_of_the_forward_move()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedStandardAsync(new Dictionary<string, (string, TimeSpan?)> { ["k"] = ("v", null) });
        var reverse = kit.State(direction: "rev");
        var passes = new MoverPasses(kit.Units, kit.Db, kit.Kit.Names, kit.Space, (_, _) => Task.FromResult<StateRecord?>(reverse));

        (await passes.FinishedAfterAckAsync(kit.Kit.Group, "rev", Ct)).Should().BeFalse("no pass has run");
        await kit.RunOnePassAsync(kit.Host(state: () => reverse), "rev");

        (await passes.FinishedAfterAckAsync(kit.Kit.Group, "rev", Ct)).Should().BeTrue();
        (await passes.FinishedAfterAckAsync(kit.Kit.Group, "fwd", Ct)).Should().BeFalse();
        (await passes.FinishedAfterAckAsync(kit.Kit.Group, "other", Ct)).Should().BeFalse();
    }

    private static KeyMover<Item> MoverThatCannotRead(KeyMoveKit kit, ISchedulePoint schedule) =>
        new(kit.Client.Parts with { Standard = new TaggedItemCodec("n:"), Schedule = schedule });

    private static async Task EndStandardAfterAsync(KeyMoveKit kit, TimeSpan elapsed)
    {
        kit.Time.Manual.Advance(elapsed);
        await kit.Db.KeyDeleteAsync(kit.N("k"));
    }

    // The server answers that the publish is past its deadline.
    private static IDatabase PastDeadline(IDatabase database, Func<Task> before)
    {
        return InterceptingProxy.Wrap(database, (method, args) =>
            method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args.OfType<RedisValue[]>().Any(values => values is [_, _, _, var operation, ..] && operation == "set")
                ? RefuseAsync()
                : InterceptingProxy.Proceed);

        async Task<RedisResult> RefuseAsync()
        {
            await before();
            return RedisResult.Create((RedisValue)MoveScripts.PastDeadline);
        }
    }

    private static Task EndStandardAsync(MoverKit mover, string end, bool useScripts) =>
        end == "sweep" ? SweepReleasedStandardAsync(mover, useScripts) : mover.Db.KeyExpireAsync(mover.Kit.N("k"), TimeSpan.Zero);

    private static async Task SweepReleasedStandardAsync(MoverKit mover, bool useScripts)
    {
        var kit = mover.Kit;
        await kit.SetStateAsync("S4", direction: "rev");
        await kit.Db.HashSetAsync(kit.Names.State(kit.Group),
        [
            new(StateFields.State, "S4"),
            new(StateFields.Direction, "rev"),
            new(StateFields.Ep, kit.Ep),
            new(StateFields.Id, kit.Id),
            new(StateFields.Durable, "1"),
            new(StateFields.Caches, kit.Cid),
        ]);

        var topology = new MultiplexerTopology(kit.Mux, string.Empty, useScripts, kit.Mux.GetServers().Single().Version, 0);
        var store = new StateStore(kit.Db, kit.Names, kit.Scripts, new ControlSampler(kit.Db, kit.Names, topology), kit.Clock);
        var scanner = new MasterScanner(() => kit.Mux.GetServers(), topology, kit.Db.Database, string.Empty, kit.Clock, TimeSpan.Zero);
        var data = new GroupDataOps(scanner, mover.Space, store, kit.Scripts, kit.Scripts, kit.Names);
        await data.PurgeStandardAsync(kit.Group, new DataGuard(kit.Id, null), Ct);
    }

    private async Task<KeyMoveKit> StartWithStandardAsync(bool useScripts, bool cluster = false)
    {
        var kit = await KeyMoveKit.CreateAsync(fixture, useScripts, noOrigin: true, cluster);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3", direction: "rev");
        await kit.Db.StringSetAsync(kit.N("k"), "current");
        return kit;
    }
}
