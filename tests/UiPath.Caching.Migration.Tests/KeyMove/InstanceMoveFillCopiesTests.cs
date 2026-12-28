using System.Collections.Concurrent;
using System.Reflection;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;
using UiPath.Caching.Tests.Redis;
using static UiPath.Caching.Migration.Tests.KeyMove.InstanceFillKey;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>The fill of a state with two copies: one conditional command that stores the value only while the key is as the read before the generator saw it.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveFillCopiesTests(TwoServerFixture fixture)
{
    private const string Made = "made";
    private const string Newer = "newer";
    private const string Old = "old";
    private const string OldFence = "f0";
    private const string Dead = "w/dead";
    private const string Overtaken = "overtaken";
    private const string StageChanged = "stage_changed";
    private const string NoEvidence = "no_evidence";

    // One more than a write takes out of the proven set at once, so some deletes retire the tokens of the ones before.
    private const int Deletes = 70;

    private static readonly TimeSpan Life = TimeSpan.FromSeconds(30);

    private static readonly Dictionary<string, Func<InstanceMoveRig, InstanceFillKey, RecordSide, Task>> Changes = new()
    {
        ["write"] = static (_, key, _) => key.SetAsync(Newer),
        ["delete"] = static (_, key, _) => key.RemoveAsync(),
        ["write and delete"] = static async (_, key, _) =>
        {
            await key.SetAsync(Newer);
            await key.RemoveAsync();
        },
        ["deletes that retire tokens"] = static (_, key, _) => DeletedAsync(key),
        ["fill"] = static async (_, key, _) => (await key.FillAsync(await key.MissAsync(), Newer)).Outcome.Should().Be(WriteOutcome.Committed),
        ["marker"] = static (rig, key, side) => rig.Raw(side).StringSetAsync(key.On(side).Effect.Marker, "w/marked"),
    };

    public static TheoryData<string, bool, bool> TwoCopies => Stages();

    public static TheoryData<string, bool> StringStages
    {
        get
        {
            var rows = new TheoryData<string, bool>();
            foreach (var row in Stages(withHash: false))
            {
                rows.Add(row.Data.Item1, row.Data.Item2);
            }

            return rows;
        }
    }

    public static TheoryData<string, string, bool, bool, bool> ChangedStages
    {
        get
        {
            var rows = new TheoryData<string, string, bool, bool, bool>();
            foreach (var change in Changes.Keys)
            {
                foreach (var row in Stages())
                {
                    rows.Add(change, row.Data.Item1, row.Data.Item2, row.Data.Item3, true);
                    if (!row.Data.Item3)
                    {
                        rows.Add(change, row.Data.Item1, row.Data.Item2, false, false);
                    }
                }
            }

            return rows;
        }
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [MemberData(nameof(TwoCopies))]
    public async Task A_fill_stores_the_value_where_the_state_puts_one_and_leaves_no_record(string stage, bool reverse, bool hash)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var key = new InstanceFillKey(rig, hash);
        var side = SideOf(stage, reverse);
        var before = await KeysAsync(rig);

        var filled = await key.FillAsync(await key.MissAsync(), Made, rig.Kit.Time.GetUtcNow() + Life);

        filled.Should().Be(new Filled(WriteOutcome.Committed, null, false, null));
        (await KeysAsync(rig)).Except(before).Should().Equal($"{side}:{key.Data(side)}");
        (await rig.Raw(side).KeyTimeToLiveAsync(key.Data(side)))!.Value.Should().BeGreaterThan(TimeSpan.Zero).And.BeLessThanOrEqualTo(Life);
        (await key.ReadAsync()).Should().Be(Made);
    }

    [Theory]
    [MemberData(nameof(StringStages))]
    public async Task A_fill_without_scripts_stores_the_value_with_no_expiry_and_leaves_no_record(string stage, bool reverse)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse, new InstanceMoveRig.RigOptions { Scripts = false });
        await rig.UseAsync(stage, reverse);
        var key = new InstanceFillKey(rig, hash: false);
        var side = SideOf(stage, reverse);
        var before = await KeysAsync(rig);

        (await key.FillAsync(await key.MissAsync(), Made)).Outcome.Should().Be(WriteOutcome.Committed);

        (await KeysAsync(rig)).Except(before).Should().Equal($"{side}:{key.Data(side)}");
        (await rig.Raw(side).KeyTimeToLiveAsync(key.Data(side))).Should().BeNull();
        (await key.ReadAsync()).Should().Be(Made);
    }

    [Theory]
    [MemberData(nameof(ChangedStages))]
    public async Task A_change_of_the_key_after_the_read_wins_over_the_fill(string change, string stage, bool reverse, bool hash, bool scripts)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse, new InstanceMoveRig.RigOptions { Scripts = scripts });
        await rig.UseAsync(stage, reverse);
        var key = new InstanceFillKey(rig, hash);
        var side = SideOf(stage, reverse);
        await key.RemoveAsync();
        var evidence = await key.MissAsync();
        await Changes[change](rig, key, side);
        var left = await key.ReadAsync();
        left.Should().Be(change is "write" or "fill" ? Newer : null);

        var filled = await key.FillAsync(evidence, Made);

        filled.Should().Be(new Filled(WriteOutcome.NotSent, Overtaken, true, left));
        (await key.ReadAsync()).Should().Be(left);
        (await key.HeldAsync(side)).Should().Be(left);
    }

    // Only the two copying states move values.
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task A_value_that_was_moved_and_expired_since_the_read_refuses_the_fill(bool reverse, bool hash)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        var state = await rig.UseAsync(KeyMoveStates.Copying, reverse);
        var key = new InstanceFillKey(rig, hash);
        var side = SideOf(KeyMoveStates.Copying, reverse);
        var evidence = await key.MissAsync();
        await key.PutAsync(Other(side), Old);
        (await rig.Runtime.Witness.PromoteAsync(rig.Kit.Group, rig.Kit.LibraryPrefix + "m", hash ? KeyMoveKind.Hash : KeyMoveKind.String, state, rig.Runtime.Promotion, Ct)).Should().Be(InstancePromotionOutcome.Moved);
        await rig.Raw(side).KeyDeleteAsync(key.Data(side));

        (await key.FillAsync(evidence, Made)).Reason.Should().Be(Overtaken);
        (await key.HeldAsync(side)).Should().BeNull();
    }

    // The failover brings back the token set the read saw, so the condition holds. The delete is still witnessed on the other side.
    [Theory]
    [MemberData(nameof(TwoCopies))]
    public async Task A_delete_wins_over_the_fill_also_when_the_filled_side_fails_over_to_an_image_without_it(string stage, bool reverse, bool hash)
    {
        foreach (var deletes in new[] { 1, Deletes })
        {
            await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
            await rig.UseAsync(stage, reverse);
            var key = new InstanceFillKey(rig, hash);
            var side = SideOf(stage, reverse);
            await key.RemoveAsync();
            var evidence = await key.MissAsync();
            var failover = await key.ImageAsync(side);
            for (var i = 0; i < deletes; i++)
            {
                await key.RemoveAsync();
            }

            await failover();

            (await key.FillAsync(evidence, Made)).Outcome.Should().Be(WriteOutcome.Committed);
            (await key.HeldAsync(side)).Should().Be(Made);
            (await key.ReadAsync()).Should().BeNull();
        }
    }

    [Theory]
    [MemberData(nameof(TwoCopies))]
    public async Task A_control_that_changed_or_is_fenced_refuses_a_fill_of_a_node_that_has_not_seen_it(string stage, bool reverse, bool hash)
    {
        foreach (var fenced in new[] { false, true })
        {
            await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
            var state = await rig.UseAsync(stage, reverse);
            var key = new InstanceFillKey(rig, hash);
            var side = SideOf(stage, reverse);
            var evidence = await key.MissAsync();
            await rig.Raw(side).HashSetAsync(key.On(side).Effect.Control, fenced ? MoveScripts.ExitFenceEpochField : StateFields.Id, fenced ? state.Ep + 1 : "next");

            (await key.FillAsync(evidence, Made)).Should().Be(new Filled(WriteOutcome.NotSent, StageChanged, false, null));
            (await key.HeldAsync(side)).Should().BeNull();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_control_that_changed_or_is_fenced_refuses_a_fill_without_scripts(bool fenced)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { Scripts = false });
        var state = await rig.UseAsync(KeyMoveStates.Copying);
        var key = new InstanceFillKey(rig, hash: false);
        var evidence = await key.MissAsync();
        await rig.Raw(RecordSide.Dst).HashSetAsync(key.On(RecordSide.Dst).Effect.Control, fenced ? MoveScripts.ExitFenceEpochField : StateFields.Id, fenced ? state.Ep + 1 : "next");

        (await key.FillAsync(evidence, Made)).Reason.Should().Be(StageChanged);
        (await key.HeldAsync(RecordSide.Dst)).Should().BeNull();
    }

    // A removal in a state with one copy adds no token, so the token set still fits the read. Only the identity tells the fill that the move has ended.
    [Theory]
    [InlineData(false, KeyMoveStates.Done, false, true)]
    [InlineData(false, KeyMoveStates.Done, false, false)]
    [InlineData(false, KeyMoveStates.Done, true, true)]
    [InlineData(false, InstanceMoveRig.DoneSwept, false, true)]
    [InlineData(false, InstanceMoveRig.DoneSwept, false, false)]
    [InlineData(false, InstanceMoveRig.DoneSwept, true, true)]
    [InlineData(true, KeyMoveStates.Off, false, true)]
    [InlineData(true, KeyMoveStates.Off, false, false)]
    [InlineData(true, KeyMoveStates.Off, true, true)]
    public async Task A_removal_after_the_move_has_ended_wins_over_a_fill_whose_read_ran_before_the_end(bool reverse, string end, bool hash, bool scripts)
    {
        foreach (var seen in new[] { false, true })
        {
            await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse, new InstanceMoveRig.RigOptions { Scripts = scripts });
            var copied = await rig.UseAsync(KeyMoveStates.Copied, reverse);
            var key = new InstanceFillKey(rig, hash);
            var side = SideOf(KeyMoveStates.Copied, reverse);
            if (end != InstanceMoveRig.DoneSwept)
            {
                // The sweep retires the records of the key, so there the key has none.
                await key.RemoveAsync();
            }

            var evidence = (await key.MissAsync())!;
            var ended = InstanceMoveRig.At(copied with { Id = "ended" }, end);
            foreach (var ends in new[] { RecordSide.Src, RecordSide.Dst })
            {
                await rig.Raw(ends).HashSetAsync(key.On(ends).Effect.Control, StateFields.Id, ended.Id);
            }

            rig.Runtime.Current = ended;
            await key.SetAsync(Newer);
            (await key.HeldAsync(side)).Should().Be(Newer);
            await key.RemoveAsync();
            (await rig.Raw(side).SetLengthAsync(key.On(side).Effect.Tokens)).Should().Be(evidence.Tokens);

            rig.Runtime.Current = seen ? ended : copied;
            (await key.FillAsync(evidence, Made)).Should().Be(new Filled(WriteOutcome.NotSent, StageChanged, false, null));

            (await key.HeldAsync(RecordSide.Src)).Should().BeNull();
            (await key.HeldAsync(RecordSide.Dst)).Should().BeNull();
        }
    }

    // The state the node has adopted decides before a path is chosen, so no plain command is sent either.
    [Theory]
    [InlineData(KeyMoveStates.Copied, false, InstanceMoveRig.DoneSwept, false)]
    [InlineData(KeyMoveStates.Copied, false, KeyMoveStates.Done, false)]
    [InlineData(KeyMoveStates.Copied, true, KeyMoveStates.Off, false)]
    [InlineData(KeyMoveStates.Copying, false, KeyMoveStates.Preparing, false)]
    [InlineData(KeyMoveStates.Copying, false, KeyMoveStates.Switching, false)]
    [InlineData(KeyMoveStates.Preparing, true, KeyMoveStates.Copying, true)]
    [InlineData(KeyMoveStates.Off, false, KeyMoveStates.Copying, false)]
    [InlineData(KeyMoveStates.Preparing, false, KeyMoveStates.Copying, false)]
    [InlineData(KeyMoveStates.Switching, false, KeyMoveStates.Copying, false)]
    [InlineData(KeyMoveStates.Off, false, KeyMoveStates.Preparing, true)]
    public async Task A_fill_whose_read_ran_in_another_state_is_not_stored(string readIn, bool readReverse, string filledIn, bool filledReverse)
    {
        foreach (var hash in new[] { false, true })
        {
            await using var rig = await InstanceMoveRig.OpenAsync(fixture, readReverse || filledReverse);
            var state = await rig.UseAsync(readIn, readReverse);
            rig.Runtime.Current = state with { Direction = readReverse ? MoverPasses.Reverse : MoverPasses.Forward };
            var key = new InstanceFillKey(rig, hash);
            var evidence = await key.MissAsync();
            rig.Runtime.Current = InstanceMoveRig.At(state, filledIn) with { Direction = filledReverse ? MoverPasses.Reverse : MoverPasses.Forward };

            (await key.FillAsync(evidence, Made)).Should().Be(new Filled(WriteOutcome.NotSent, StageChanged, false, null));
            (await key.HeldAsync(RecordSide.Src)).Should().BeNull();
            (await key.HeldAsync(RecordSide.Dst)).Should().BeNull();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_fill_under_a_later_identity_of_the_same_state_is_not_stored(bool hash)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        var state = await rig.UseAsync(KeyMoveStates.Copying);
        var key = new InstanceFillKey(rig, hash);
        var evidence = await key.MissAsync();
        (await rig.Kit.RunAsync(state, TwoServerKit.Target(state, KeyMoveStates.Copied) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
        rig.Runtime.Current = await rig.Kit.ReadStateAsync();

        (await key.FillAsync(evidence, Made)).Reason.Should().Be(StageChanged);
        (await key.HeldAsync(RecordSide.Dst)).Should().BeNull();
        (await key.FillAsync(await key.MissAsync(), Made)).Outcome.Should().Be(WriteOutcome.Committed);
    }

    // A writer died between its delete and the proof of it: a failover of that side could bring its old value back with nothing to tell it from a current one.
    [Theory]
    [MemberData(nameof(TwoCopies))]
    public async Task A_delete_of_the_other_side_that_was_never_proven_is_proven_before_the_fill(string stage, bool reverse, bool hash)
    {
        var sent = new ConcurrentQueue<RecordSide>();
        var options = new InstanceMoveRig.RigOptions
        {
            EffectsOnSrc = database => DatabaseHooks.Counting(database, () => sent.Enqueue(RecordSide.Src)),
            EffectsOnDst = database => DatabaseHooks.Counting(database, () => sent.Enqueue(RecordSide.Dst)),
        };
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse, options);
        await rig.UseAsync(stage, reverse);
        var key = new InstanceFillKey(rig, hash);
        var side = SideOf(stage, reverse);
        var other = Other(side);
        await key.PutAsync(other, Old);
        await rig.Raw(other).SetAddAsync(key.On(other).Effect.Tokens, Dead);
        var failover = await key.ImageAsync(other);
        await rig.Raw(other).KeyDeleteAsync(key.Data(other));

        (await key.FillAsync(await key.MissAsync(), Made)).Outcome.Should().Be(WriteOutcome.Committed);

        // The room for one more token, the delete and its check on the other side, its witness here, and the fill last.
        sent.Should().Equal(other, other, side, other, side);
        await failover();
        (await key.HeldAsync(other)).Should().Be(Old);
        (await key.ReadAsync()).Should().Be(Made);
    }

    [Theory]
    [MemberData(nameof(TwoCopies))]
    public async Task A_fill_that_cannot_reach_a_source_it_needs_is_not_sent(string stage, bool reverse, bool hash)
    {
        var side = SideOf(stage, reverse);
        foreach (var unproven in new[] { false, true })
        {
            var breaker = new InstanceSourceBreaker(new InstanceSourceBreakerOptions { SrcDownBreaker = 1 }, new ManualTimeProvider(DateTimeOffset.UnixEpoch), _ => Task.CompletedTask);
            await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse, new InstanceMoveRig.RigOptions { Breaker = breaker });
            await rig.UseAsync(stage, reverse);
            var key = new InstanceFillKey(rig, hash);
            if (unproven)
            {
                await rig.Raw(Other(side)).SetAddAsync(key.On(Other(side)).Effect.Tokens, Dead);
            }

            var evidence = await key.MissAsync();
            breaker.Failed();
            var filled = await key.FillAsync(evidence, Made);

            // A forward fill needs the source only for the delete that has no proof.
            var needed = side == RecordSide.Src || unproven;
            filled.Should().Be(new Filled(needed ? WriteOutcome.NotSent : WriteOutcome.Committed, null, false, null));
            (await key.HeldAsync(side)).Should().Be(needed ? null : Made);
        }
    }

    [Theory]
    [MemberData(nameof(TwoCopies))]
    public async Task A_fence_that_is_there_is_replaced_for_the_life_of_a_fence(string stage, bool reverse, bool hash)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var key = new InstanceFillKey(rig, hash);
        var side = SideOf(stage, reverse);
        await rig.Raw(side).StringSetAsync(key.On(side).Effect.Fence, OldFence);

        (await key.FillAsync(await key.MissAsync(), Made)).Outcome.Should().Be(WriteOutcome.Committed);

        (await rig.Raw(side).StringGetAsync(key.On(side).Effect.Fence)).Should().NotBe((RedisValue)OldFence).And.NotBe(RedisValue.Null);
        (await rig.Raw(side).KeyTimeToLiveAsync(key.On(side).Effect.Fence))!.Value.Should().BeGreaterThan(TimeSpan.Zero).And.BeLessThanOrEqualTo(InstanceWriter.FenceLife);
    }

    // The promotion has read an old value that came back on the other side, and its fence is there when the fill lands.
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task A_promotion_that_was_in_flight_when_the_fill_landed_finds_its_fence_moved(bool reverse, bool hash)
    {
        var side = SideOf(KeyMoveStates.Copying, reverse);
        Func<Task>? fill = null;
        IDatabase Hooked(IDatabase database) => InterceptingProxy.Wrap(database, (method, args) =>
            fill is { } due && IsPublish(method, args) ? FillThenPublishAsync(database, args, due) : InterceptingProxy.Proceed);
        async Task<RedisResult> FillThenPublishAsync(IDatabase database, object?[] args, Func<Task> due)
        {
            fill = null;
            await due();
            return await database.ScriptEvaluateAsync((string)args[0]!, (RedisKey[]?)args[1], (RedisValue[]?)args[2], (CommandFlags)args[3]!);
        }

        var options = side == RecordSide.Src ? new InstanceMoveRig.RigOptions { ReadsOnSrc = Hooked } : new InstanceMoveRig.RigOptions { ReadsOnDst = Hooked };
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse, options);
        var state = await rig.UseAsync(KeyMoveStates.Copying, reverse);
        var key = new InstanceFillKey(rig, hash);
        var evidence = await key.MissAsync();
        await key.PutAsync(Other(side), Old);
        fill = async () => (await key.FillAsync(evidence, Made)).Outcome.Should().Be(WriteOutcome.Committed);

        var outcome = await rig.Runtime.Witness.PromoteAsync(rig.Kit.Group, rig.Kit.LibraryPrefix + "m", hash ? KeyMoveKind.Hash : KeyMoveKind.String, state, rig.Runtime.Promotion, Ct);

        fill.Should().BeNull("the promotion reached its publish");
        outcome.Should().Be(InstancePromotionOutcome.FenceMoved);
        (await key.HeldAsync(side)).Should().Be(Made);
    }

    // A set changed by a write the scripts did not see has no digest, so the read fetches the members and the fill names them.
    [Theory]
    [MemberData(nameof(TwoCopies))]
    public async Task A_fill_names_the_members_of_a_token_set_that_has_no_digest(string stage, bool reverse, bool hash)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var side = SideOf(stage, reverse);
        foreach (var replaced in new[] { false, true })
        {
            var key = new InstanceFillKey(rig, hash, "m" + replaced);
            await key.RemoveAsync();
            var records = key.On(side);
            await rig.Raw(side).KeyDeleteAsync(records.TokenDigest);
            var evidence = await key.MissAsync();
            evidence!.Members.Should().ContainSingle();
            evidence.Digest.Should().BeNull();
            if (replaced)
            {
                await rig.Raw(side).SetRemoveAsync(records.Effect.Tokens, evidence.Members);
                await rig.Raw(side).SetAddAsync(records.Effect.Tokens, "w/other");
            }

            (await key.FillAsync(evidence, Made)).Reason.Should().Be(replaced ? Overtaken : null);
            (await key.HeldAsync(side)).Should().Be(replaced ? null : Made);
        }
    }

    [Theory]
    [MemberData(nameof(TwoCopies))]
    public async Task A_token_set_of_the_same_size_with_other_members_refuses_a_fill_that_names_its_digest(string stage, bool reverse, bool hash)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var key = new InstanceFillKey(rig, hash);
        var side = SideOf(stage, reverse);
        await key.RemoveAsync();
        var evidence = await key.MissAsync();
        evidence!.Digest.Should().NotBeNull();
        await rig.Raw(side).HashIncrementAsync(key.On(side).TokenDigest, "s", 1);

        (await key.FillAsync(evidence, Made)).Reason.Should().Be(Overtaken);
        (await key.HeldAsync(side)).Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(TwoCopies))]
    public async Task A_miss_that_does_not_prove_both_copies_absent_stores_nothing(string stage, bool reverse, bool hash)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        var state = await rig.UseAsync(stage, reverse);
        var side = SideOf(stage, reverse);

        // Tokens that neither a digest nor the members name.
        var unnamed = new InstanceFillKey(rig, hash, "unnamed");
        await rig.Raw(side).SetAddAsync(unnamed.On(side).Effect.Tokens, Dead);
        await RefusedAsync(unnamed);

        // The filled side lost the token of an acknowledged delete.
        var rolled = new InstanceFillKey(rig, hash, "rolled");
        await rolled.RemoveAsync();
        await rig.Raw(side).KeyDeleteAsync([rolled.On(side).Effect.Tokens, rolled.On(side).TokenDigest]);
        await RefusedAsync(rolled);

        // The other side holds an old copy that the read did not return: a token without a value hides it on the destination, and a lost token hides it in reverse.
        var hidden = new InstanceFillKey(rig, hash, "hidden");
        await hidden.RemoveAsync();
        var other = Other(side);
        await hidden.PutAsync(other, Old);
        if (reverse)
        {
            await rig.Raw(other).KeyDeleteAsync([hidden.On(other).Effect.Tokens, hidden.On(other).TokenDigest]);
        }

        await RefusedAsync(hidden);

        async Task RefusedAsync(InstanceFillKey key)
        {
            var evidence = await key.MissAsync();
            evidence.Should().Match<FillEvidence>(seen => !seen.Usable && seen.Id == state.Id && seen.Side == side);
            (await key.FillAsync(evidence, Made)).Should().Be(new Filled(WriteOutcome.NotSent, NoEvidence, false, null));
            (await key.HeldAsync(side)).Should().BeNull();
        }
    }

    [Theory]
    [InlineData("null:", true)]
    [InlineData("exp:", true)]
    [InlineData("junk:", false)]
    public async Task An_entry_that_is_there_but_gives_no_value_is_not_absent(string bytes, bool absent)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(KeyMoveStates.Copying);
        var key = new InstanceFillKey(rig, hash: false);
        await key.PutAsync(RecordSide.Dst, bytes);

        var read = await rig.Client.ReadAsync("m", Ct);

        read.Kind.Should().Be(absent ? ReadOutcome.Absent : ReadOutcome.Unreadable);
        (await key.FillAsync(read.Evidence, Made)).Reason.Should().Be(NoEvidence);
        (await key.HeldAsync(RecordSide.Dst)).Should().Be(bytes);
    }

    // Each sample finds a witness the source has not taken yet, so no round of the read settles which copy is current.
    [Fact]
    public async Task A_read_that_runs_out_of_confirmations_gives_no_evidence()
    {
        InstanceMoveRig? opened = null;
        var samples = 0;
        IDatabase Unsettled(IDatabase database) => DatabaseHooks.Counting(database, () =>
        {
            if (opened is { } rig)
            {
                var witnesses = rig.Records(RecordSide.Dst, "m").PeerWitnesses;
                rig.Kit.RawDst.KeyDelete(witnesses);
                rig.Kit.RawDst.SetAdd(witnesses, "w/" + ++samples);
            }
        });
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { ReadsOnDst = Unsettled });
        await rig.UseAsync(KeyMoveStates.Copying);
        var key = new InstanceFillKey(rig, hash: false);
        opened = rig;

        var evidence = await key.MissAsync();

        opened = null;
        samples.Should().BeGreaterThan(3);
        (await key.FillAsync(evidence, Made)).Reason.Should().Be(NoEvidence);
        (await key.HeldAsync(RecordSide.Dst)).Should().BeNull();
    }

    // The unit of a fill that may still land stays counted, as it does for a write.
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task A_fill_whose_reply_is_lost_is_unknown_and_holds_its_unit_and_one_that_never_left_is_not_sent(bool reverse, bool hash)
    {
        foreach (var lost in new[] { true, false })
        {
            var failing = false;
            IDatabase Hooked(IDatabase database) => InterceptingProxy.Wrap(database, (_, _) => failing
                ? throw (lost ? new TimeoutException("The reply was lost.") : new RedisTimeoutException(CommandFlags.None, "The command was never sent.", CommandStatus.WaitingToBeSent))
                : InterceptingProxy.Proceed);
            var options = reverse ? new InstanceMoveRig.RigOptions { EffectsOnSrc = Hooked } : new InstanceMoveRig.RigOptions { EffectsOnDst = Hooked };
            await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse, options);
            var state = await rig.UseAsync(KeyMoveStates.Copying, reverse);
            var key = new InstanceFillKey(rig, hash);
            var evidence = await key.MissAsync();
            failing = true;

            (await key.FillAsync(evidence, Made)).Should().Be(new Filled(lost ? WriteOutcome.Unknown : WriteOutcome.NotSent, null, false, null));

            rig.Runtime.Gate.Switch(rig.Kit.Group, state.Ep + 1, "next");
            rig.Runtime.Gate.OlderUnits(rig.Kit.Group).Should().Be(lost ? 1 : 0);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_fill_that_was_cancelled_before_it_was_sent_stores_nothing(bool hash)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(KeyMoveStates.Copying);
        var key = new InstanceFillKey(rig, hash);

        (await key.FillAsync(await key.MissAsync(), Made, token: new CancellationToken(canceled: true))).Should().Be(new Filled(WriteOutcome.NotSent, null, false, null));
        (await key.HeldAsync(RecordSide.Dst)).Should().BeNull();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_fill_of_a_durable_cache_waits_for_the_replica(bool confirmed)
    {
        var waits = new List<RecordSide>();
        var options = new InstanceMoveRig.RigOptions
        {
            Durable = true,
            ReplicaWait = (side, _, _) =>
            {
                waits.Add(side);
                return Task.FromResult(confirmed);
            },
        };
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: options);
        await rig.UseAsync(KeyMoveStates.Copying);
        var key = new InstanceFillKey(rig, hash: false);

        (await key.FillAsync(await key.MissAsync(), Made)).Outcome.Should().Be(confirmed ? WriteOutcome.Committed : WriteOutcome.Unknown);
        waits.Should().Equal(RecordSide.Dst);
    }

    // What a call sends: two samples for a hit and for a miss, and one command for the fill.
    [Theory]
    [MemberData(nameof(TwoCopies))]
    public async Task A_hit_and_a_miss_send_one_sample_to_each_side_and_a_fill_sends_one_command(string stage, bool reverse, bool hash)
    {
        var reads = 0;
        var effects = 0;
        IDatabase Reads(IDatabase database) => DatabaseHooks.Counting(database, () => Interlocked.Increment(ref reads));
        IDatabase Effects(IDatabase database) => DatabaseHooks.Counting(database, () => Interlocked.Increment(ref effects));
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse, new InstanceMoveRig.RigOptions { ReadsOnSrc = Reads, ReadsOnDst = Reads, EffectsOnSrc = Effects, EffectsOnDst = Effects });
        await rig.UseAsync(stage, reverse);
        var key = new InstanceFillKey(rig, hash);

        var evidence = await key.MissAsync();
        (reads, effects).Should().Be((2, 0));
        await key.FillAsync(evidence, Made);
        (reads, effects).Should().Be((2, 1));
        (await key.ReadAsync()).Should().Be(Made);
        (reads, effects).Should().Be((4, 1));
    }

    // A read of a hit makes no evidence, and one of a state with one copy never does.
    [Theory]
    [InlineData(KeyMoveStates.Copying, Made)]
    [InlineData(KeyMoveStates.Preparing, null)]
    [InlineData(InstanceMoveRig.DoneSwept, null)]
    public async Task A_hit_and_a_read_of_one_copy_make_no_evidence(string stage, string? value)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(stage);
        if (value is not null)
        {
            await new InstanceFillKey(rig, hash: false).SetAsync(value);
        }

        var read = await rig.Client.ReadAsync("m", Ct);

        read.Value?.Name.Should().Be(value);
        read.Evidence.Should().BeNull();
    }

    private static async Task DeletedAsync(InstanceFillKey key)
    {
        for (var i = 0; i < Deletes; i++)
        {
            await key.RemoveAsync();
        }
    }

    private static bool IsPublish(MethodInfo method, object?[] args) =>
        method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args[0] is string script && script.Contains("local function bounded()", StringComparison.Ordinal);

    // Every key of the test on both servers, a new record of the move included.
    private static async Task<HashSet<string>> KeysAsync(InstanceMoveRig rig)
    {
        var keys = new HashSet<string>(StringComparer.Ordinal);
        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            var prefix = side == RecordSide.Src ? rig.Kit.SrcPrefix : string.Empty;
            var multiplexer = rig.ReadsOn(side).Multiplexer;
            var server = multiplexer.GetServer(multiplexer.GetEndPoints()[0]);
            await foreach (var name in server.KeysAsync(pattern: prefix + "*").WithCancellation(Ct))
            {
                keys.Add($"{side}:{name.ToString()[prefix.Length..]}");
            }
        }

        return keys;
    }
}
