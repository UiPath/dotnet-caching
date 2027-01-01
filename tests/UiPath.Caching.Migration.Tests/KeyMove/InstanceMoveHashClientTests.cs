using System.Reflection;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveHashClientTests(TwoServerFixture fixture)
{
    private const string Key = "k";
    private const string Transaction = nameof(IDatabase.CreateTransaction);
    private const string LegalNamedSuccessor = "LegalNamedSuccessor";
    private const string NoDirection = "none";

    private static readonly HashWriteOptions Replace = new(HashCacheSetOption.KeyReplace, null);
    private static readonly HashWriteOptions Merge = new(HashCacheSetOption.HashReplace, null);

    // The stages where a field write lands on the copy it is sent to, not as a key delete.
    public static TheoryData<string, bool> ApplyingStages
    {
        get
        {
            var data = new TheoryData<string, bool>();
            foreach (var row in InstanceMoveClientTests.Stages)
            {
                var (stage, reverse) = row.Data;
                if (!DeletesOnFieldWrite(stage, reverse))
                {
                    data.Add(stage, reverse);
                }
            }

            return data;
        }
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [MemberData(nameof(InstanceMoveClientTests.Stages), MemberType = typeof(InstanceMoveClientTests))]
    public async Task A_hash_replaced_merged_and_trimmed_through_the_client_reads_back_in_every_state(string stage, bool reverse)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var client = rig.HashClient;

        (await client.SetAsync(Key, Fields(("a", "1"), ("b", "2")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await ReadAsync(rig)).Should().BeEquivalentTo(Names(("a", "1"), ("b", "2")));
        (await client.SetAsync(Key, Fields(("c", "3")), Merge, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await client.RemoveFieldsAsync(Key, ["a"], Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        if (DeletesOnFieldWrite(stage, reverse))
        {
            (await client.ReadAsync(Key, null, Ct)).Kind.Should().Be(ReadOutcome.Absent);
        }
        else
        {
            (await ReadAsync(rig)).Should().BeEquivalentTo(Names(("b", "2"), ("c", "3")));
        }

        (await client.RemoveAsync(Key, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await client.ReadAsync(Key, null, Ct)).Kind.Should().Be(ReadOutcome.Absent);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_field_write_while_copying_promotes_the_source_hash_without_an_origin_and_deletes_the_key_with_one(bool noOrigin)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { NoOrigin = noOrigin, Durable = noOrigin });
        await WrittenOffAsync(rig);
        await rig.UseAsync(KeyMoveStates.Copying);

        (await rig.HashClient.SetAsync(Key, Fields(("c", "3")), Merge, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await rig.HashClient.RemoveFieldsAsync(Key, ["a"], Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await rig.Raw(RecordSide.Src).KeyExistsAsync(rig.Data(RecordSide.Src, Key))).Should().BeFalse();
        if (noOrigin)
        {
            (await ReadAsync(rig)).Should().BeEquivalentTo(Names(("b", "2"), ("c", "3")));
            (await rig.Raw(RecordSide.Dst).HashGetAsync(rig.Data(RecordSide.Dst, Key), "b")).Should().Be((RedisValue)"2");
        }
        else
        {
            (await rig.Raw(RecordSide.Dst).KeyExistsAsync(rig.Data(RecordSide.Dst, Key))).Should().BeFalse();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_field_write_once_copied_with_a_source_hash_left_deletes_the_key_with_an_origin_and_is_refused_without_one(bool noOrigin)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { NoOrigin = noOrigin, Durable = noOrigin });
        await WrittenOffAsync(rig);
        await rig.UseAsync(KeyMoveStates.Copied);
        var outcome = noOrigin ? WriteOutcome.NotSent : WriteOutcome.Committed;

        (await rig.HashClient.SetAsync(Key, Fields(("c", "3")), Merge, Ct)).Outcome.Should().Be(outcome);
        (await rig.HashClient.RemoveFieldsAsync(Key, ["a"], Ct)).Outcome.Should().Be(outcome);

        (await rig.Raw(RecordSide.Src).HashLengthAsync(rig.Data(RecordSide.Src, Key))).Should().Be(noOrigin ? 3 : 0, "two fields and the count, or nothing");
        (await rig.Raw(RecordSide.Dst).KeyExistsAsync(rig.Data(RecordSide.Dst, Key))).Should().BeFalse();
    }

    // A promotion that refuses, for a hold or a size over the cap, leaves the write to the probe of the copy it would fork from.
    [Theory]
    [InlineData(false, "none")]
    [InlineData(false, "hold")]
    [InlineData(false, "size")]
    [InlineData(true, "none")]
    [InlineData(true, "hold")]
    [InlineData(true, "size")]
    public async Task A_field_write_without_an_origin_whose_promotion_is_refused_commits_with_no_copy_to_fork_and_is_refused_otherwise(bool reverse, string copy)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse, new InstanceMoveRig.RigOptions { NoOrigin = true, Durable = true });
        var (forking, landing) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        var length = await ForkingCopyAsync(rig, reverse, copy switch { "size" => InstancePromotionOptions.DefaultMaxHashFields + 1, "hold" => 2, _ => 0 });
        var copying = await rig.UseAsync(KeyMoveStates.Copying, reverse);
        rig.Runtime.Current = copying with { HoldOp = copy == "size" ? "" : StateRecovery.QuarantineHold };
        var outcome = copy != "none" ? WriteOutcome.NotSent : WriteOutcome.Committed;

        (await rig.HashClient.SetAsync(Key, Fields(("c", "3")), Merge, Ct)).Outcome.Should().Be(outcome);
        (await rig.HashClient.RemoveFieldsAsync(Key, ["f0"], Ct)).Outcome.Should().Be(outcome);

        (await rig.Raw(forking).HashLengthAsync(rig.Data(forking, Key))).Should().Be(outcome == WriteOutcome.NotSent ? length : 0);
        var landed = await rig.Raw(landing).HashGetAllAsync(rig.Data(landing, Key));
        landed.Select(entry => entry.Name.ToString()).Where(name => name != KnownFieldNames.VersionKey).Should().BeEquivalentTo(copy == "none" ? ["c"] : []);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_field_write_on_copied_back_without_an_origin_probes_the_destination_copy(bool copy)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse: true, new InstanceMoveRig.RigOptions { NoOrigin = true, Durable = true });
        var length = await ForkingCopyAsync(rig, reverse: true, copy ? 2 : 0);
        await rig.UseAsync(KeyMoveStates.Copied, reverse: true);
        var outcome = copy ? WriteOutcome.NotSent : WriteOutcome.Committed;

        (await rig.HashClient.SetAsync(Key, Fields(("c", "3")), Merge, Ct)).Outcome.Should().Be(outcome);

        (await rig.Raw(RecordSide.Dst).HashLengthAsync(rig.Data(RecordSide.Dst, Key))).Should().Be(length);
        (await rig.Raw(RecordSide.Src).HashExistsAsync(rig.Data(RecordSide.Src, Key), "c")).Should().Be(!copy);
    }

    [Fact]
    public async Task The_states_beside_copying_and_copying_back_are_closed_for_a_cache_without_an_origin()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        var state = await rig.UseAsync(KeyMoveStates.Switching);

        InstanceWritePrograms.Of(state, noOrigin: true, delete: false).Should().Be(InstanceWriteProgram.Closed);
        InstanceWritePrograms.Of(state with { State = KeyMoveStates.Preparing, Direction = MoverPasses.Reverse }, noOrigin: true, delete: false).Should().Be(InstanceWriteProgram.Closed);
    }

    // The field write rule pairs copying with preparing or switching, and copying-back with returning. No move enters reverse switching.
    [Fact]
    public void The_states_the_field_write_rule_names_are_the_ones_the_move_steps_between()
    {
        var legal = typeof(InstanceTransitionSequence).GetMethod(LegalNamedSuccessor, BindingFlags.NonPublic | BindingFlags.Static)!;
        bool Legal(string from, string fromDirection, string to, string toDirection) =>
            (bool)legal.Invoke(null, [new StateTarget(to, toDirection, 0, 2, "id-2", StateRecord.FormatPrev(from, fromDirection, 0, 1, "id-1"), 1)])!;

        Legal(KeyMoveStates.Preparing, MoverPasses.Forward, KeyMoveStates.Copying, MoverPasses.Forward).Should().BeTrue();
        Legal(KeyMoveStates.Switching, MoverPasses.Forward, KeyMoveStates.Copying, MoverPasses.Forward).Should().BeTrue();
        Legal(KeyMoveStates.Preparing, MoverPasses.Reverse, KeyMoveStates.Copying, MoverPasses.Reverse).Should().BeTrue();
        var named = new[] { KeyMoveStates.Off, KeyMoveStates.Preparing, KeyMoveStates.Switching, KeyMoveStates.Copying, KeyMoveStates.Copied, KeyMoveStates.Done };
        foreach (var from in named)
        {
            foreach (var direction in new[] { NoDirection, MoverPasses.Forward, MoverPasses.Reverse })
            {
                Legal(from, direction, KeyMoveStates.Switching, MoverPasses.Reverse).Should().Be(from == KeyMoveStates.Switching && direction == MoverPasses.Reverse, $"{from}:{direction}");
            }
        }
    }

    [Fact]
    public async Task A_whole_write_on_preparing_that_lands_during_a_merge_while_copying_is_not_lost_to_a_partial_hash()
    {
        InstanceMoveRig? opened = null;
        StateRecord? copying = null;
        var landed = 0;
        var options = new InstanceMoveRig.RigOptions
        {
            EffectsOnSrc = database => DatabaseHooks.BeforeFirst(database, async () =>
            {
                if (copying is null || Interlocked.Exchange(ref landed, 1) == 1)
                {
                    return;
                }

                // A node still on preparing writes the whole hash to the source before the merge's first source command.
                opened!.Runtime.Current = copying! with { State = KeyMoveStates.Preparing };
                (await opened.HashClient.SetAsync(Key, Fields(("a", "1"), ("b", "2")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
                opened.Runtime.Current = copying;
            }),
        };
        await using var rig = opened = await InstanceMoveRig.OpenAsync(fixture, options: options);
        copying = await rig.UseAsync(KeyMoveStates.Copying);

        (await rig.HashClient.SetAsync(Key, Fields(("c", "3")), Merge, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        await NoForkAsync(rig);
    }

    [Fact]
    public async Task A_whole_write_on_returning_that_lands_during_a_merge_while_copying_back_is_not_lost_to_a_partial_hash()
    {
        InstanceMoveRig? opened = null;
        StateRecord? copyingBack = null;
        var landed = 0;
        var options = new InstanceMoveRig.RigOptions
        {
            EffectsOnDst = database => DatabaseHooks.BeforeFirst(database, async () =>
            {
                if (copyingBack is null || Interlocked.Exchange(ref landed, 1) == 1)
                {
                    return;
                }

                // A node still on returning writes the whole hash to the destination before the merge's first destination command.
                opened!.Runtime.Current = copyingBack with { State = KeyMoveStates.Preparing };
                (await opened.HashClient.SetAsync(Key, Fields(("a", "1"), ("b", "2")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
                opened.Runtime.Current = copyingBack;
            }),
        };
        await using var rig = opened = await InstanceMoveRig.OpenAsync(fixture, reverse: true, options);
        copyingBack = await rig.UseAsync(KeyMoveStates.Copying, reverse: true);

        (await rig.HashClient.SetAsync(Key, Fields(("c", "3")), Merge, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        await NoForkAsync(rig);
    }

    [Fact]
    public async Task A_field_write_turned_into_a_delete_after_the_fence_moved_replaces_the_fence_as_a_key_delete_does()
    {
        const string Moved = "moved";
        InstanceMoveRig? opened = null;
        var armed = 0;
        var options = new InstanceMoveRig.RigOptions
        {
            // Between the probe, on the read connection, and the delete's first effect.
            EffectsOnSrc = database => DatabaseHooks.BeforeFirst(database, async () =>
            {
                if (Interlocked.Exchange(ref armed, 0) == 1)
                {
                    await opened!.Raw(RecordSide.Dst).StringSetAsync(opened.Records(RecordSide.Dst, Key).Effect.Fence, Moved);
                }
            }),
        };
        await using var rig = opened = await InstanceMoveRig.OpenAsync(fixture, options: options);
        await WrittenOffAsync(rig);
        await rig.UseAsync(KeyMoveStates.Copied);
        armed = 1;

        (await rig.HashClient.SetAsync(Key, Fields(("c", "3")), Merge, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await rig.Raw(RecordSide.Src).KeyExistsAsync(rig.Data(RecordSide.Src, Key))).Should().BeFalse();
        (await rig.Raw(RecordSide.Dst).KeyExistsAsync(rig.Data(RecordSide.Dst, Key))).Should().BeFalse();
        var fence = await rig.Raw(RecordSide.Dst).StringGetAsync(rig.Records(RecordSide.Dst, Key).Effect.Fence);
        fence.Should().NotBe((RedisValue)Moved, "the delete's second step bumps the fence it found");
    }

    [Theory]
    [InlineData(KeyMoveStates.Preparing, true)]
    [InlineData(KeyMoveStates.Done, false)]
    public async Task The_origin_cap_counts_while_the_hash_cache_reads_a_source_that_is_down(string stage, bool counts)
    {
        var breaker = new InstanceSourceBreaker(new InstanceSourceBreakerOptions { SrcDownBreaker = 1, SrcDownOriginCap = 1 }, new ManualTimeProvider(DateTimeOffset.UnixEpoch), _ => Task.CompletedTask);
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { Breaker = breaker });
        await rig.UseAsync(stage);
        var client = rig.HashClient;
        client.TryEnterOrigin(out var whileAdmitted).Should().BeTrue();
        breaker.Failed();

        var first = client.TryEnterOrigin(out var counted);
        var second = client.TryEnterOrigin(out _);

        (whileAdmitted, first, counted, second).Should().Be((false, true, counts, !counts));
    }

    [Theory]
    [MemberData(nameof(ApplyingStages))]
    public async Task A_replace_over_an_existing_hash_keeps_only_its_own_fields_and_the_count(string stage, bool reverse)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);

        (await rig.HashClient.SetAsync(Key, Fields(("a", "1"), ("b", "2"), ("c", "3")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await rig.HashClient.SetAsync(Key, Fields(("d", "4")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await ReadAsync(rig)).Should().BeEquivalentTo(Names(("d", "4")));
        (await LandedAsync(rig)).Select(entry => entry.Name.ToString()).Should().BeEquivalentTo("d", KnownFieldNames.VersionKey);
    }

    [Theory]
    [MemberData(nameof(ApplyingStages))]
    public async Task A_merge_with_a_deadline_sets_the_life_and_a_merge_without_one_clears_it(string stage, bool reverse)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var deadline = rig.Kit.Time.GetUtcNow() + TimeSpan.FromMinutes(30);
        (await rig.HashClient.SetAsync(Key, Fields(("a", "1")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await rig.HashClient.SetAsync(Key, Fields(("b", "2")), Merge with { Deadline = deadline }, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        var side = await LandedSideAsync(rig);
        (await rig.Raw(side).KeyTimeToLiveAsync(rig.Data(side, Key)))!.Value.Should().BeGreaterThan(TimeSpan.FromMinutes(29));
        (await rig.HashClient.SetAsync(Key, Fields(("c", "3")), Merge, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        side = await LandedSideAsync(rig);
        (await rig.Raw(side).KeyTimeToLiveAsync(rig.Data(side, Key))).Should().BeNull();
        (await LandedAsync(rig)).Select(entry => entry.Name.ToString()).Should().BeEquivalentTo("a", "b", "c", KnownFieldNames.VersionKey);
    }

    [Theory]
    [MemberData(nameof(ApplyingStages))]
    public async Task A_field_delete_of_every_field_leaves_no_hash(string stage, bool reverse)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        (await rig.HashClient.SetAsync(Key, Fields(("a", "1"), ("b", "2")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await rig.HashClient.RemoveFieldsAsync(Key, ["a", "b"], Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await rig.HashClient.ReadAsync(Key, null, Ct)).Kind.Should().Be(ReadOutcome.Absent);
        (await rig.Raw(RecordSide.Src).KeyExistsAsync(rig.Data(RecordSide.Src, Key))).Should().BeFalse();
        (await rig.Raw(RecordSide.Dst).KeyExistsAsync(rig.Data(RecordSide.Dst, Key))).Should().BeFalse();
    }

    [Fact]
    public async Task A_read_while_copying_takes_the_destination_hash_and_a_destination_delete_reads_absent()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(KeyMoveStates.Copying);
        var client = rig.HashClient;
        var source = rig.Data(RecordSide.Src, Key);

        (await client.SetAsync(Key, Fields(("a", "dst")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        await rig.Raw(RecordSide.Src).HashSetAsync(source, "a", "src");
        (await ReadAsync(rig)).Should().BeEquivalentTo(Names(("a", "dst")));

        (await client.RemoveAsync(Key, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        await rig.Raw(RecordSide.Src).HashSetAsync(source, "a", "src");
        (await client.ReadAsync(Key, null, Ct)).Kind.Should().Be(ReadOutcome.Absent);
    }

    [Fact]
    public async Task A_hash_written_with_a_life_reads_back_with_its_expiration_from_both_copies()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(KeyMoveStates.Copying);
        var deadline = rig.Kit.Time.GetUtcNow() + TimeSpan.FromMinutes(30);

        (await rig.HashClient.SetAsync(Key, Fields(("a", "1")), Replace with { Deadline = deadline }, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        var read = await rig.HashClient.ReadAsync(Key, null, Ct);
        read.Expiration.Should().NotBeNull();
        read.Expiration!.Value.Should().BeCloseTo(deadline, TimeSpan.FromSeconds(5));
        (await rig.Raw(RecordSide.Dst).KeyTimeToLiveAsync(rig.Data(RecordSide.Dst, Key)))!.Value.Should().BeGreaterThan(TimeSpan.FromMinutes(29));
    }

    [Theory]
    [InlineData(KeyMoveStates.Off)]
    [InlineData(InstanceMoveRig.DoneSwept)]
    public async Task A_hit_on_the_side_that_holds_the_cache_is_one_transaction(string stage)
    {
        var calls = new List<string>();
        var recording = new InstanceMoveRig.RigOptions
        {
            ReadsOnSrc = database => Recording(database, calls),
            ReadsOnDst = database => Recording(database, calls),
        };
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: recording);
        await rig.UseAsync(stage);
        (await rig.HashClient.SetAsync(Key, Fields(("a", "1")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        calls.Clear();

        var read = await rig.HashClient.ReadAsync(Key, null, Ct);

        read.Kind.Should().Be(ReadOutcome.Found);
        calls.Should().Equal(Transaction);
    }

    [Theory]
    [InlineData(KeyMoveStates.Off)]
    [InlineData(InstanceMoveRig.DoneSwept)]
    public async Task A_fill_on_the_side_that_holds_the_cache_writes_an_absent_hash_and_keeps_the_winner_of_a_lost_one(string stage)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(stage);
        var box = new HashFillBox<Item>();

        (await rig.HashClient.FillAsync(Key, Fields(("a", "1")), Replace, null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await rig.HashClient.FillAsync(Key, Fields(("a", "2")), Replace, box, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);

        box.Lost.Should().BeTrue();
        box.Stored!.ToDictionary(field => field.Key, field => field.Value?.Name).Should().BeEquivalentTo(Names(("a", "1")));
    }

    [Theory]
    [InlineData(KeyMoveStates.Off)]
    [InlineData(InstanceMoveRig.DoneSwept)]
    public async Task A_refresh_on_the_side_that_holds_the_cache_sets_the_life_and_clears_the_metadata(string stage)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(stage);
        var side = stage == KeyMoveStates.Off ? RecordSide.Src : RecordSide.Dst;
        var metadata = new Dictionary<string, string?> { ["m"] = "x" };
        (await rig.HashClient.SetAsync(Key, Fields(("a", "1")), Replace with { Metadata = metadata }, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await rig.HashClient.RefreshAsync(Key, CacheExpiry.After(TimeSpan.FromMinutes(5)), null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await rig.HashClient.ReadAsync(Key, null, Ct)).Metadata.Should().BeNull();
        (await rig.Raw(side).KeyTimeToLiveAsync(rig.Data(side, Key)))!.Value.Should().BeGreaterThan(TimeSpan.FromMinutes(4));
        (await rig.HashClient.RefreshAsync("absent", CacheExpiry.After(TimeSpan.FromMinutes(5)), Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
    }

    [Fact]
    public async Task A_state_that_is_not_known_reads_unavailable_and_writes_nothing()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        rig.Runtime.Current = null;
        var client = rig.HashClient;
        var contains = async () => await client.ContainsAsync(Key, Ct);

        (await client.ReadAsync(Key, null, Ct)).Kind.Should().Be(ReadOutcome.Unavailable);
        await contains.Should().ThrowAsync<CacheUnavailableException>();
        (await client.ExpireTimeAsync(Key, Ct)).Should().BeNull();
        (await client.SetAsync(Key, Fields(("a", "1")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
        (await client.FillAsync(Key, Fields(("a", "1")), Replace, null, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
        (await client.RefreshAsync(Key, CacheExpiry.After(TimeSpan.FromMinutes(1)), Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
    }

    [Fact]
    public async Task A_write_with_no_fields_or_past_its_deadline_removes_the_key_or_changes_nothing()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await WrittenOffAsync(rig);
        var client = rig.HashClient;
        var passed = Replace with { Deadline = rig.Kit.Time.GetUtcNow().AddSeconds(-1) };

        (await client.SetAsync(Key, Fields(), Merge, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await ReadAsync(rig)).Should().BeEquivalentTo(Names(("a", "1"), ("b", "2")));
        (await client.FillAsync("other", Fields(("a", "1")), passed, null, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
        (await client.FillAsync("other", Fields(), Replace, null, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
        (await client.ContainsAsync("other", Ct)).Should().BeFalse();
        (await client.SetAsync(Key, Fields(), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await client.ContainsAsync(Key, Ct)).Should().BeFalse();
        await WrittenOffAsync(rig);
        (await client.SetAsync(Key, Fields(("c", "3")), passed, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await client.ContainsAsync(Key, Ct)).Should().BeFalse();
    }

    [Fact]
    public async Task A_refresh_sets_the_life_and_the_metadata_it_is_given_and_one_with_no_life_left_is_not_sent()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await WrittenOffAsync(rig);
        var client = rig.HashClient;
        var now = rig.Kit.Time.GetUtcNow();
        var metadata = new Dictionary<string, string?> { ["m"] = "y" };

        (await client.RefreshAsync(Key, CacheExpiry.Default, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
        (await client.RefreshAsync(Key, CacheExpiry.At(now.AddSeconds(-1)), Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
        (await client.ExpireTimeAsync(Key, Ct)).Should().BeNull();
        (await client.RefreshAsync(Key, CacheExpiry.At(now.AddMinutes(5)), metadata, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await client.ReadAsync(Key, null, Ct)).Metadata.Should().BeEquivalentTo(metadata);
        (await client.ExpireTimeAsync(Key, Ct)).Should().BeCloseTo(now.AddMinutes(5), TimeSpan.FromSeconds(5));
        (await client.ContainsAsync(Key, Ct)).Should().BeTrue();
    }

    [Fact]
    public async Task A_key_of_another_type_reads_unreadable_and_counts_as_present()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(KeyMoveStates.Off);
        await rig.Raw(RecordSide.Src).StringSetAsync(rig.Data(RecordSide.Src, Key), "text");

        (await rig.HashClient.ReadAsync(Key, null, Ct)).Kind.Should().Be(ReadOutcome.Unreadable);
        (await rig.HashClient.ContainsAsync(Key, Ct)).Should().BeTrue();
    }

    [Fact]
    public async Task A_source_that_does_not_answer_leaves_a_read_unavailable_the_life_unknown_and_a_probed_field_write_not_sent()
    {
        var down = false;
        var options = new InstanceMoveRig.RigOptions
        {
            NoOrigin = true,
            Durable = true,
            ReadsOnSrc = database => down ? DatabaseHooks.Failing(database, DatabaseHooks.Down) : database,
        };
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: options);
        await WrittenOffAsync(rig);
        var client = rig.HashClient;
        var contains = async () => await client.ContainsAsync(Key, Ct);
        down = true;

        (await client.ReadAsync(Key, null, Ct)).Kind.Should().Be(ReadOutcome.Unavailable);
        await contains.Should().ThrowAsync<CacheUnavailableException>();
        (await client.ExpireTimeAsync(Key, Ct)).Should().BeNull();
        await rig.UseAsync(KeyMoveStates.Copying);
        (await client.ReadAsync(Key, null, Ct)).Kind.Should().Be(ReadOutcome.Unavailable);
        await rig.UseAsync(KeyMoveStates.Copied);
        (await client.SetAsync(Key, Fields(("c", "3")), Merge, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
        (await rig.Raw(RecordSide.Src).HashLengthAsync(rig.Data(RecordSide.Src, Key))).Should().Be(3, "two fields and the count");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_open_breaker_makes_a_hash_source_read_a_miss_with_an_origin_and_no_answer_without_one_and_sends_no_refresh(bool noOrigin)
    {
        var breaker = new InstanceSourceBreaker(new InstanceSourceBreakerOptions { SrcDownBreaker = 1 }, new ManualTimeProvider(DateTimeOffset.UnixEpoch), _ => Task.CompletedTask);
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { NoOrigin = noOrigin, Durable = noOrigin, Breaker = breaker });
        await WrittenOffAsync(rig);
        var client = rig.HashClient;
        var miss = noOrigin ? ReadOutcome.Unavailable : ReadOutcome.Absent;
        breaker.Failed();

        var held = await client.ReadAsync(Key, null, Ct);
        (held.Kind, held.NotAsked).Should().Be((miss, !noOrigin), "a miss that nobody read says so");
        (await client.ExpireTimeAsync(Key, Ct)).Should().BeNull();
        (await client.RefreshAsync(Key, CacheExpiry.After(TimeSpan.FromMinutes(1)), Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
        await rig.UseAsync(KeyMoveStates.Copying);
        held = await client.ReadAsync(Key, null, Ct);
        (held.Kind, held.NotAsked).Should().Be((miss, !noOrigin));
    }

    // A command that could not have left is not sent; one that may have landed is unknown and keeps its unit counted.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_refresh_or_fill_that_fails_on_the_source_is_not_sent_when_it_could_not_leave_and_unknown_otherwise(bool lost)
    {
        var failing = false;
        Exception Failure() => lost
            ? new TimeoutException("The reply was lost.")
            : new RedisTimeoutException(CommandFlags.None, "The command was never sent.", CommandStatus.WaitingToBeSent);
        var options = new InstanceMoveRig.RigOptions
        {
            EffectsOnSrc = database => failing ? DatabaseHooks.Failing(database, Failure) : database,
        };
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: options);
        await WrittenOffAsync(rig);
        var client = rig.HashClient;
        var outcome = lost ? WriteOutcome.Unknown : WriteOutcome.NotSent;
        failing = true;

        (await client.RefreshAsync(Key, CacheExpiry.After(TimeSpan.FromMinutes(1)), Ct)).Outcome.Should().Be(outcome);
        (await client.FillAsync("other", Fields(("a", "1")), Replace, null, Ct)).Outcome.Should().Be(outcome);
        failing = false;
        (await ReadAsync(rig)).Should().BeEquivalentTo(Names(("a", "1"), ("b", "2")));
    }

    // The failover loses every write after the first one, and with them the tokens whose witnesses on the other side show the loss. A field write over the older hash keeps its other fields.
    [Theory]
    [InlineData(false, false, false)]
    [InlineData(true, false, false)]
    [InlineData(false, true, false)]
    [InlineData(true, true, false)]
    [InlineData(false, false, true)]
    [InlineData(true, false, true)]
    public async Task A_field_write_over_a_side_that_fails_over_before_the_effect_never_makes_an_older_field_readable(bool reverse, bool noOrigin, bool remove)
    {
        Func<Task>? failover = null;
        var side = reverse ? RecordSide.Src : RecordSide.Dst;
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse, new InstanceMoveRig.RigOptions
        {
            NoOrigin = noOrigin,
            Durable = noOrigin,
            EffectsOnSrc = database => reverse ? FailingOver(database) : database,
            EffectsOnDst = database => reverse ? database : FailingOver(database),
        });
        await rig.UseAsync(KeyMoveStates.Copied, reverse);
        var client = rig.HashClient;
        await ReplaceAsync("old");
        var image = await new InstanceFillKey(rig, hash: true, Key).ImageAsync(side);
        for (var write = 1; write < MoveScripts.CompactAt; write++)
        {
            await ReplaceAsync("new");
        }

        failover = image;
        var result = remove ? await client.RemoveFieldsAsync(Key, ["b"], Ct) : await client.SetAsync(Key, Fields(("b", "2")), Merge, Ct);

        failover.Should().BeNull("the failover came before the effect");
        result.Outcome.Should().BeOneOf(WriteOutcome.Committed, WriteOutcome.Unknown);
        (await client.ReadAsync(Key, null, Ct)).Fields?["a"]?.Name.Should().NotBe("old");

        async Task ReplaceAsync(string value) =>
            (await client.SetAsync(Key, Fields(("a", value), ("b", "1")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        IDatabase FailingOver(IDatabase database) => InterceptingProxy.Wrap(database, (method, args) =>
            method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args is [string script, RedisKey[] keys, RedisValue[] values, CommandFlags flags] &&
            script.Contains("local hash_op = ARGV", StringComparison.Ordinal) && Interlocked.Exchange(ref failover, null) is { } fail
                ? AfterAsync(fail, () => database.ScriptEvaluateAsync(script, keys, values, flags))
                : InterceptingProxy.Proceed);

        static async Task<RedisResult> AfterAsync(Func<Task> work, Func<Task<RedisResult>> send)
        {
            await work();
            return await send();
        }
    }

    private static Dictionary<string, Item?> Fields(params (string Name, string Value)[] fields) =>
        fields.ToDictionary(field => field.Name, field => (Item?)new Item(field.Value));

    private static Dictionary<string, string> Names(params (string Name, string Value)[] fields) =>
        fields.ToDictionary(field => field.Name, field => field.Value);

    private static async Task<Dictionary<string, string?>> ReadAsync(InstanceMoveRig rig)
    {
        var read = await rig.HashClient.ReadAsync(Key, null, Ct);
        read.Kind.Should().Be(ReadOutcome.Found);
        return read.Fields!.ToDictionary(field => field.Key, field => field.Value?.Name);
    }

    // Copying and copying-back run beside a state that writes the copy a field write forks from, and returning lands on that copy.
    private static bool DeletesOnFieldWrite(string stage, bool reverse) =>
        reverse ? stage is KeyMoveStates.Preparing or KeyMoveStates.Copying : stage == KeyMoveStates.Copying;

    // The key ends deleted, or holds only the lagging whole write: never the merge forked from no hash.
    private static async Task NoForkAsync(InstanceMoveRig rig)
    {
        var read = await rig.HashClient.ReadAsync(Key, null, Ct);
        if (read.Kind != ReadOutcome.Absent)
        {
            read.Fields!.Keys.Should().BeEquivalentTo("a", "b");
        }
    }

    // Writes a hash of the given number of fields, none for zero, on the copy a field write in the reverse or forward copying state forks from.
    private static async Task<long> ForkingCopyAsync(InstanceMoveRig rig, bool reverse, int fields)
    {
        if (fields == 0)
        {
            return 0;
        }

        var forking = reverse ? RecordSide.Dst : RecordSide.Src;
        var entries = Enumerable.Range(0, fields).Select(field => new HashEntry($"f{field}", "v")).ToArray();
        await rig.Raw(forking).HashSetAsync(rig.Data(forking, Key), [.. entries, new HashEntry(KnownFieldNames.VersionKey, 1)]);
        return fields + 1;
    }

    private static async Task<RecordSide> LandedSideAsync(InstanceMoveRig rig)
    {
        var src = await rig.Raw(RecordSide.Src).KeyExistsAsync(rig.Data(RecordSide.Src, Key));
        var dst = await rig.Raw(RecordSide.Dst).KeyExistsAsync(rig.Data(RecordSide.Dst, Key));
        (src ^ dst).Should().BeTrue("a whole write leaves one copy");
        return src ? RecordSide.Src : RecordSide.Dst;
    }

    private static async Task<HashEntry[]> LandedAsync(InstanceMoveRig rig)
    {
        var side = await LandedSideAsync(rig);
        return await rig.Raw(side).HashGetAllAsync(rig.Data(side, Key));
    }

    private static async Task WrittenOffAsync(InstanceMoveRig rig)
    {
        await rig.UseAsync(KeyMoveStates.Off);
        (await rig.HashClient.SetAsync(Key, Fields(("a", "1"), ("b", "2")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
    }

    private static IDatabase Recording(IDatabase database, List<string> calls) =>
        InterceptingProxy.Wrap(database, (method, _) =>
        {
            lock (calls)
            {
                calls.Add(method.Name);
            }

            return InterceptingProxy.Proceed;
        });
}
