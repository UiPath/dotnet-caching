using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The mover's copy of one hash from its standard key back to its in-place key, alone and against a writer that changes the hash between two of its steps.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class HashMoverReverseTests(RedisFixture fixture)
{
    private static readonly Dictionary<string, string> Original = new() { ["a"] = "1", ["b"] = "2", ["c"] = "3" };

    private static readonly SchedulePointStep[] MoveSteps =
    [
        SchedulePointStep.Capture,
        SchedulePointStep.ReadSource,
        SchedulePointStep.StageHash,
        SchedulePointStep.Publish,
        SchedulePointStep.ConfirmDestination,
        SchedulePointStep.CompareDelete,
    ];

    public static TheoryData<bool, bool, bool> Servers => new()
    {
        { false, true, false },
        { false, false, false },
        { true, true, false },
        { true, false, false },
        { false, true, true },
        { true, false, true },
    };

    public static TheoryData<string, string, bool> Interleavings
    {
        get
        {
            var rows = new TheoryData<string, string, bool>();
            foreach (var step in MoveSteps)
            {
                foreach (var write in new[] { "merge", "delete field", "delete every field", "replace", "delete" })
                {
                    rows.Add(step.ToString(), write, false);
                    rows.Add(step.ToString(), write, true);
                }
            }

            return rows;
        }
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [MemberData(nameof(Servers))]
    public async Task A_standard_hash_moves_back_with_every_field_and_its_life_and_without_the_system_fields(bool noOrigin, bool scripts, bool cluster)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin, cluster);
        await StartAsync(kit);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string>(Original) { ["_version_"] = "7", ["_metadata_"] = "{\"owner\":\"me\"}" }, TimeSpan.FromMinutes(10));
        await kit.SetAsync(kit.L("k"), new Dictionary<string, string> { ["old"] = "0" });

        var result = await MoveBackAsync(kit);

        result.Should().Match<MoveResult>(r => r.Moved && r.SkipReason == null);
        result.Bytes.Should().Be(6);
        (await kit.AllFieldsAsync(kit.L("k"))).Should().BeEquivalentTo(Original);
        (await kit.Db.KeyTimeToLiveAsync(kit.L("k")))!.Value.Should().BeGreaterThan(TimeSpan.FromMinutes(9)).And.BeLessThanOrEqualTo(TimeSpan.FromMinutes(10));
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.Kit.ExistsAsync(ReverseFence(kit))).Should().BeTrue();
        (await kit.Kit.FenceAsync("k")).Should().BeNull("a move back never touches the forward fence");
        (await LeftStagingAsync(kit)).Should().BeEmpty();
    }

    [Theory]
    [MemberData(nameof(Servers))]
    public async Task A_standard_hash_without_an_expiry_moves_back_without_one(bool noOrigin, bool scripts, bool cluster)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin, cluster);
        await StartAsync(kit);
        await kit.SetAsync(kit.N("k"), Original);

        (await MoveBackAsync(kit)).Moved.Should().BeTrue();

        (await kit.AllFieldsAsync(kit.L("k"))).Should().BeEquivalentTo(Original);
        (await kit.Db.KeyTimeToLiveAsync(kit.L("k"))).Should().BeNull();
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public async Task An_oversized_standard_hash_stays_and_clears_its_older_in_place_copy(bool noOrigin, bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin, maxFields: 2);
        await StartAsync(kit);
        var large = new Dictionary<string, string>(Original) { ["d"] = "4", ["e"] = "5" };
        await kit.SetAsync(kit.N("k"), large);
        await kit.SetAsync(kit.L("k"), new Dictionary<string, string> { ["old"] = "0" });
        await kit.Db.StringSetAsync(ReverseFence(kit), "before");

        (await MoveBackAsync(kit)).SkipReason.Should().Be("too_large");

        (await kit.AllFieldsAsync(kit.N("k"))).Should().BeEquivalentTo(large);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse("the release sweep of the standard key would expose the older copy");
        ((string?)await kit.Db.StringGetAsync(ReverseFence(kit))).Should().NotBeNullOrEmpty().And.NotBe("before");
    }

    // The hash is too large by its bytes only, which the inventory cannot see, so the mover of a cache with an origin deletes both copies, the older one first.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_mover_whose_lease_ends_between_its_two_deletes_keeps_the_standard_hash_and_says_so(bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, options: new KeyMoveOptions { MaxValueBytes = 4 });
        await StartAsync(kit);
        await kit.SetAsync(kit.N("k"), Original);
        await kit.SetAsync(kit.L("k"), new Dictionary<string, string> { ["old"] = "0" });
        var lease = new Lease();
        OnFirst(kit, SchedulePointStep.SourceDelete, () =>
        {
            lease.StillHeld = false;
            return Task.CompletedTask;
        });

        (await Target(kit).MoveBackAsync("k", kit.Kit.Id, lease, Ct)).SkipReason.Should().Be(MoveResult.OwnershipLost);

        lease.StillHeld.Should().BeFalse();
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.AllFieldsAsync(kit.N("k"))).Should().BeEquivalentTo(Original, "the next owner of the unit decides about it");
    }

    // Reads go past a hash of the library's own fields, so what another node stored beside it is the value of the key.
    [Fact]
    public async Task A_standard_hash_that_reads_go_past_moves_back_as_a_delete_and_leaves_the_hash_beside_it()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true);
        await StartAsync(kit);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["_version_"] = "5" });
        (await kit.Client.FillAsync("k", KeyMoveHashKit.Items(("x", "9")), new HashWriteOptions(HashCacheSetOption.KeyReplace, null), null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await MoveBackAsync(kit)).Should().Be(MoveResult.Drain);

        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        await ExpectReadAsync(kit, new Dictionary<string, string> { ["x"] = "9" });
    }

    // The in-place format has a field of its own for a hash without fields, which would replace the hash that reads go on to.
    [Theory]
    [InlineData("_version_", "5", false)]
    [InlineData("_version_", "5", true)]
    [InlineData("_metadata_", "", false)]
    [InlineData("_metadata_", "{\"owner\":\"me\"}", true)]
    public async Task A_standard_hash_that_reads_go_past_is_never_published_in_a_format_that_stores_empty_hashes(string field, string stored, bool noOrigin)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: noOrigin, inPlace: new ItemHashCodec(cachesNulls: true, systemFields: true));
        await StartAsync(kit);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { [field] = stored });
        (await kit.Client.FillAsync("k", KeyMoveHashKit.Items(("x", "9")), new HashWriteOptions(HashCacheSetOption.KeyReplace, null), null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await MoveBackAsync(kit)).Should().Be(MoveResult.Drain);

        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        await ExpectReadAsync(kit, new Dictionary<string, string> { ["x"] = "9" });
    }

    // The library adds two fields of its own, and the limit is about the caller's fields.
    [Theory]
    [InlineData(false, true)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public async Task A_standard_hash_at_the_field_limit_moves_back_whatever_fields_the_library_added(bool noOrigin, bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin, maxFields: Original.Count);
        await StartAsync(kit);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string>(Original) { ["_version_"] = "7", ["_metadata_"] = "{\"owner\":\"me\"}" });

        (await MoveBackAsync(kit)).SkipReason.Should().BeNull();

        (await kit.AllFieldsAsync(kit.L("k"))).Should().BeEquivalentTo(Original);
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    [Fact]
    public async Task An_oversized_standard_hash_does_not_clear_a_newer_in_place_write()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, maxFields: 2);
        await StartAsync(kit);
        await kit.SetAsync(kit.N("k"), Original);
        await kit.SetAsync(kit.L("k"), new Dictionary<string, string> { ["old"] = "0" });
        OnFirst(kit, SchedulePointStep.Publish, async () => (await ReplaceAsync(kit)).Outcome.Should().Be(WriteOutcome.Committed));

        (await MoveBackAsync(kit)).SkipReason.Should().BeNull();

        (await kit.AllFieldsAsync(kit.L("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["x"] = "9" });
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    [Theory]
    [InlineData(false, "b", "junk:x")]
    [InlineData(true, "b", "junk:x")]
    [InlineData(false, "_tags_", "")]
    [InlineData(true, "_tags_", "")]
    public async Task An_unreadable_standard_hash_is_left_as_it_is_under_its_own_reason(bool noOrigin, string field, string stored)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: noOrigin);
        await StartAsync(kit);
        var broken = new Dictionary<string, string>(Original) { [field] = stored };
        await kit.SetAsync(kit.N("k"), broken);

        (await MoveBackAsync(kit)).SkipReason.Should().Be("unreadable");

        (await kit.AllFieldsAsync(kit.N("k"))).Should().BeEquivalentTo(broken);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_standard_hash_whose_key_cannot_be_mapped_is_left_as_it_is_under_its_own_reason(bool noOrigin)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: noOrigin, mappable: _ => false);
        await StartAsync(kit);
        await kit.SetAsync(kit.N("k"), Original);

        (await MoveBackAsync(kit)).SkipReason.Should().Be("unmappable");

        (await kit.AllFieldsAsync(kit.N("k"))).Should().BeEquivalentTo(Original);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public async Task A_standard_hash_the_in_place_format_stores_nothing_of_moves_back_as_a_delete(bool noOrigin, bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin, standardNulls: true);
        await StartAsync(kit);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["a"] = string.Empty });
        await kit.SetAsync(kit.L("k"), new Dictionary<string, string> { ["old"] = "0" });

        (await MoveBackAsync(kit)).Should().Be(MoveResult.Drain);

        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse("a copy older than the deleted hash is never served");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_read_beside_a_move_back_that_is_a_delete_never_returns_the_older_in_place_copy(bool noOrigin)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: noOrigin, standardNulls: true);
        await StartAsync(kit);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["a"] = string.Empty });
        await kit.SetAsync(kit.L("k"), new Dictionary<string, string> { ["old"] = "0" });
        var read = new List<string>();
        var reading = false;
        kit.Kit.Schedule.Hook = async (_, _) =>
        {
            if (!reading)
            {
                reading = true;
                read.AddRange((await kit.Client.ReadAsync("k", null, Ct)).Fields?.Keys ?? []);
                reading = false;
            }
        };

        (await MoveBackAsync(kit)).Should().Be(MoveResult.Drain);

        read.Should().Contain("a").And.NotContain("old");
    }

    [Fact]
    public async Task A_mover_that_holds_another_identity_moves_nothing_back()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await StartAsync(kit);
        await kit.SetAsync(kit.N("k"), Original);

        (await Target(kit).MoveBackAsync("k", "older", AlwaysOwned.Instance, Ct)).SkipReason.Should().Be("identity");

        (await kit.AllFieldsAsync(kit.N("k"))).Should().BeEquivalentTo(Original);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public async Task A_move_back_whose_publish_answer_was_lost_is_finished_by_the_next_pass(bool noOrigin, bool scripts)
    {
        var lost = 0;
        var publishing = false;
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin, interceptDb: db => InterceptingProxy.Wrap(db, (method, args) => (publishing, method.Name) switch
        {
            (true, nameof(IDatabase.ScriptEvaluateAsync)) => LoseAsync<RedisResult>((Task)method.Invoke(db, args)!),
            (true, nameof(IDatabase.CreateTransaction)) => LoseCommit(db.CreateTransaction()),
            _ => InterceptingProxy.Proceed,
        }));
        await StartAsync(kit);
        await kit.SetAsync(kit.N("k"), Original, TimeSpan.FromMinutes(10));
        kit.Kit.Schedule.Hook = (step, _) =>
        {
            publishing = lost == 0 && step == SchedulePointStep.Publish;
            return Task.CompletedTask;
        };

        (await MoveBackAsync(kit)).SkipReason.Should().Be("timeout");
        lost.Should().Be(1);
        (await kit.AllFieldsAsync(kit.L("k"))).Should().BeEquivalentTo(Original, "the publish landed and only its answer was lost");
        (await kit.AllFieldsAsync(kit.N("k"))).Should().BeEquivalentTo(Original);
        (await MergeAsync(kit)).Outcome.Should().Be(WriteOutcome.Committed);

        (await MoveBackAsync(kit)).SkipReason.Should().BeNull();

        (await kit.AllFieldsAsync(kit.L("k"))).Should().BeEquivalentTo(new Dictionary<string, string>(Original) { ["b"] = "9", ["d"] = "4" });
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await LeftStagingAsync(kit)).Should().BeEmpty();

        async Task<TReply> LoseAsync<TReply>(Task sent)
        {
            publishing = false;
            lost++;
            await sent;
            throw new TimeoutException("The answer was lost.");
        }

        ITransaction LoseCommit(ITransaction transaction) => InterceptingProxy.Wrap(transaction, (method, _) =>
            method.Name == nameof(ITransaction.ExecuteAsync) ? LoseAsync<bool>(transaction.ExecuteAsync(CommandFlags.DemandMaster)) : InterceptingProxy.Proceed);
    }

    [Theory]
    [MemberData(nameof(Interleavings))]
    public async Task A_write_between_two_steps_of_a_move_back_is_what_every_later_read_returns(string step, string write, bool noOrigin)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: noOrigin);
        await StartAsync(kit);
        await kit.SetAsync(kit.N("k"), Original);
        await kit.SetAsync(kit.L("k"), new Dictionary<string, string> { ["old"] = "0" });
        var (run, expected) = Write(kit, write);
        OnFirst(kit, Enum.Parse<SchedulePointStep>(step), async () =>
        {
            (await run()).Outcome.Should().Be(WriteOutcome.Committed);
            await ExpectReadAsync(kit, expected);
        });

        var first = await MoveBackAsync(kit);
        await ExpectReadAsync(kit, expected);
        (await MoveBackAsync(kit)).SkipReason.Should().BeNull();

        first.SkipReason.Should().BeNull();
        await ExpectReadAsync(kit, expected);
        (await kit.AllFieldsAsync(kit.L("k"))).Should().BeEquivalentTo(expected);
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await LeftStagingAsync(kit)).Should().BeEmpty();
    }

    private static string ReverseFence(KeyMoveHashKit kit) => kit.Kit.Names.ReverseFence(kit.L("k")).ToString();

    private static HashMover<Item> Target(KeyMoveHashKit kit) => new(kit.Client.Parts, kit.Client.Promotion, kit.Client.ReversePromotion);

    private static ValueTask<MoveResult> MoveBackAsync(KeyMoveHashKit kit) => Target(kit).MoveBackAsync("k", kit.Kit.Id, AlwaysOwned.Instance, Ct);

    private static async Task StartAsync(KeyMoveHashKit kit)
    {
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(KeyMoveStates.Copying, direction: MoverPasses.Reverse);
    }

    // Runs once, at the mover's first visit of the step: the write inside visits the same steps.
    private static void OnFirst(KeyMoveHashKit kit, SchedulePointStep at, Func<Task> run)
    {
        var ran = false;
        kit.Kit.Schedule.Hook = async (step, _) =>
        {
            if (step == at && !ran)
            {
                ran = true;
                await run();
            }
        };
    }

    private static (Func<Task<WriteResult>> Run, Dictionary<string, string> Expected) Write(KeyMoveHashKit kit, string write) => write switch
    {
        "merge" => (() => MergeAsync(kit), new Dictionary<string, string>(Original) { ["b"] = "9", ["d"] = "4" }),
        "delete field" => (async () => await kit.Client.RemoveFieldsAsync("k", ["b"], Ct), new Dictionary<string, string> { ["a"] = "1", ["c"] = "3" }),
        "delete every field" => (async () => await kit.Client.RemoveFieldsAsync("k", [.. Original.Keys], Ct), []),
        "replace" => (() => ReplaceAsync(kit), new Dictionary<string, string> { ["x"] = "9" }),
        _ => (async () => await kit.Client.RemoveAsync("k", Ct), []),
    };

    private static async Task<WriteResult> MergeAsync(KeyMoveHashKit kit) =>
        await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("b", "9"), ("d", "4")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct);

    private static async Task<WriteResult> ReplaceAsync(KeyMoveHashKit kit) =>
        await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("x", "9")), new HashWriteOptions(HashCacheSetOption.KeyReplace, null), Ct);

    private static async Task ExpectReadAsync(KeyMoveHashKit kit, Dictionary<string, string> expected)
    {
        var read = await kit.Client.ReadAsync("k", null, Ct);
        read.Kind.Should().Be(expected.Count == 0 ? ReadOutcome.Absent : ReadOutcome.Found);
        (read.Fields ?? new Dictionary<string, Item?>()).ToDictionary(f => f.Key, f => f.Value!.Name).Should().BeEquivalentTo(expected);
    }

    private static async Task<List<string>> LeftStagingAsync(KeyMoveHashKit kit)
    {
        var left = new List<string>();
        foreach (var server in kit.Kit.Mux.GetServers().Where(s => !s.IsReplica))
        {
            await foreach (var key in server.KeysAsync(pattern: kit.Kit.Names.ReverseStaging(kit.L("k"), "*").ToString()).WithCancellation(Ct))
            {
                left.Add(key.ToString());
            }
        }

        return left;
    }

    private sealed class Lease : IMoveOwnership
    {
        public bool StillHeld { get; set; } = true;

        public ValueTask<bool> HoldsAsync(CancellationToken cancellationToken) => ValueTask.FromResult(StillHeld);

        public void Published(long bytes)
        {
        }
    }
}
