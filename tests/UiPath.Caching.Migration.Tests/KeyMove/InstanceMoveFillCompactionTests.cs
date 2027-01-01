using System.Collections.Concurrent;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;
using static UiPath.Caching.Migration.Tests.KeyMove.InstanceFillKey;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>The token sets of a key that is only filled while the side a fill does not write has a token with no witness.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveFillCompactionTests(TwoServerFixture fixture)
{
    private const string Made = "made";
    private const string Old = "old";

    public static TheoryData<string, bool, bool> TwoCopies => Stages();

    public static TheoryData<string, bool, bool, bool> Forms
    {
        get
        {
            var rows = new TheoryData<string, bool, bool, bool>();
            foreach (var row in Stages())
            {
                rows.Add(row.Data.Item1, row.Data.Item2, row.Data.Item3, true);
                if (!row.Data.Item3)
                {
                    rows.Add(row.Data.Item1, row.Data.Item2, false, false);
                }
            }

            return rows;
        }
    }

    [Theory]
    [MemberData(nameof(Forms))]
    public async Task The_delete_of_a_fill_retires_the_proven_tokens_of_its_side_and_no_other(string stage, bool reverse, bool hash, bool scripts)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse, new InstanceMoveRig.RigOptions { Scripts = scripts });
        await rig.UseAsync(stage, reverse);
        var key = new InstanceFillKey(rig, hash);
        var side = SideOf(stage, reverse);
        var other = Other(side);
        var unproven = await key.UnprovenAsync(other);
        await DeletedAsync(key, MoveScripts.CompactAt);
        var proven = await key.ProvenAsync(other);
        proven.Should().HaveCount(MoveScripts.CompactAt);
        var own = await key.TokensAsync(side);

        (await key.FillAsync(await key.MissAsync(), Made)).Outcome.Should().Be(WriteOutcome.Committed);

        var left = await key.TokensAsync(other);
        left.Should().HaveCount(2).And.Contain(unproven).And.NotIntersectWith(proven);
        (await key.WitnessesAsync(other)).Should().BeEquivalentTo(left.Except([unproven]));
        (await key.ProvenAsync(other)).Should().BeEquivalentTo(left.Except([unproven]));
        (await key.TokensAsync(side)).Should().BeEquivalentTo(own);
        await key.ShouldDigestAsync();
        (await key.ReadAsync()).Should().Be(Made);
    }

    // A fill proves nothing newer on its own side, so a proof it took there would be lost for a failover of that side.
    [Theory]
    [MemberData(nameof(Forms))]
    public async Task A_fill_takes_no_token_of_its_own_side(string stage, bool reverse, bool hash, bool scripts)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse, new InstanceMoveRig.RigOptions { Scripts = scripts });
        await rig.UseAsync(stage, reverse);
        var key = new InstanceFillKey(rig, hash);
        var side = SideOf(stage, reverse);
        await key.UnprovenAsync(Other(side));
        await DeletedAsync(key, MoveScripts.CompactAt - 1);
        var (tokens, proven) = (await key.TokensAsync(side), await key.ProvenAsync(side));
        proven.Should().HaveCount(MoveScripts.CompactAt);

        (await key.FillAsync(await key.MissAsync(), Made)).Outcome.Should().Be(WriteOutcome.Committed);

        (await key.TokensAsync(side)).Should().BeEquivalentTo(tokens);
        (await key.ProvenAsync(side)).Should().BeEquivalentTo(proven);
        (await key.WitnessesAsync(side)).Should().BeEquivalentTo(tokens);
    }

    [Theory]
    [MemberData(nameof(Forms))]
    public async Task A_failover_of_the_other_side_to_an_image_from_before_the_delete_of_a_fill_shows_no_older_value(string stage, bool reverse, bool hash, bool scripts)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse, new InstanceMoveRig.RigOptions { Scripts = scripts });
        await rig.UseAsync(stage, reverse);
        var key = new InstanceFillKey(rig, hash);
        var side = SideOf(stage, reverse);
        var other = Other(side);
        await key.UnprovenAsync(other);
        await DeletedAsync(key, MoveScripts.CompactAt);
        await key.PutAsync(other, Old);
        var failover = await key.ImageAsync(other);
        await rig.Raw(other).KeyDeleteAsync(key.Data(other));
        (await key.FillAsync(await key.MissAsync(), Made)).Outcome.Should().Be(WriteOutcome.Committed);
        (await key.TokensAsync(other)).Should().HaveCount(2);

        await failover();
        (await key.HeldAsync(other)).Should().Be(Old);
        (await key.ReadAsync()).Should().Be(Made);

        // The filled value has expired: the older one stays hidden.
        await rig.Raw(side).KeyDeleteAsync(key.Data(side));
        (await key.ReadAsync()).Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(TwoCopies))]
    public async Task A_key_that_is_only_filled_keeps_a_small_token_set_and_takes_a_delete(string stage, bool reverse, bool hash)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var key = new InstanceFillKey(rig, hash);
        var side = SideOf(stage, reverse);
        var other = Other(side);
        var unproven = await key.UnprovenAsync(other);

        for (var i = 0; i < (3 * MoveScripts.CompactAt) + 8; i++)
        {
            (await key.FillAsync(await key.MissAsync(), Made)).Outcome.Should().Be(WriteOutcome.Committed);
            await rig.Raw(side).KeyDeleteAsync(key.Data(side));
        }

        (await key.TokensAsync(other)).Length.Should().BeLessThan(MoveScripts.CompactAt + 2);
        (await key.TokensAsync(other)).Should().Contain(unproven, "nothing has proven it");
        (await key.TokensAsync(side)).Should().ContainSingle();
        await key.ShouldDigestAsync();
        await key.RemoveAsync();
        (await key.ReadAsync()).Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(Forms))]
    public async Task A_full_token_set_on_the_other_side_refuses_the_fill_and_sends_its_own_side_nothing(string stage, bool reverse, bool hash, bool scripts)
    {
        var sent = new ConcurrentQueue<RecordSide>();
        var options = new InstanceMoveRig.RigOptions
        {
            Scripts = scripts,
            EffectsOnSrc = database => DatabaseHooks.Counting(database, () => sent.Enqueue(RecordSide.Src)),
            EffectsOnDst = database => DatabaseHooks.Counting(database, () => sent.Enqueue(RecordSide.Dst)),
        };
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse, options);
        await rig.UseAsync(stage, reverse);
        var key = new InstanceFillKey(rig, hash);
        var side = SideOf(stage, reverse);
        var other = Other(side);
        await rig.Raw(other).SetAddAsync(key.On(other).Effect.Tokens, [.. Enumerable.Range(0, MoveScripts.WitnessTokenLimit).Select(i => (RedisValue)$"w/{i}")]);
        var evidence = (await key.MissAsync())!;
        using var full = new KeyMoveMeterRecorder("uipath.caching.keymove.witness_busy", rig.Kit.Group);

        (await key.WriterFillAsync(evidence, Made)).Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Busy, CheckedMoveResult.TokenCapacity));

        full.Measured.Should().ContainSingle().Which.Tags["reason"].Should().Be(CheckedMoveResult.TokenCapacity);
        sent.Should().NotContain(side);
        (await key.TokensAsync(other)).Should().HaveCount(MoveScripts.WitnessTokenLimit);
        (await key.FillAsync(evidence, Made)).Outcome.Should().Be(WriteOutcome.NotSent);
        (await key.HeldAsync(side)).Should().BeNull();
    }

    // The delete of a fill is the first and only effect of its side, so it keeps the room check of a first effect.
    [Fact]
    public async Task A_full_witness_set_on_the_other_side_refuses_the_fill()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(KeyMoveStates.Copying);
        var key = new InstanceFillKey(rig, hash: false);
        await key.UnprovenAsync(RecordSide.Src);
        await rig.Raw(RecordSide.Src).SetAddAsync(key.On(RecordSide.Src).PeerWitnesses, [.. Enumerable.Range(0, MoveScripts.WitnessTokenLimit).Select(i => (RedisValue)$"w/{i}")]);
        var evidence = (await key.MissAsync())!;

        (await key.WriterFillAsync(evidence, Made)).Should().Be(new InstanceWriteResult(InstanceWriteOutcome.Busy, CheckedMoveResult.TokenCapacity));

        (await key.HeldAsync(RecordSide.Dst)).Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(TwoCopies))]
    public async Task A_delete_that_is_not_proven_gives_back_the_tokens_it_took_and_stops_the_fill(string stage, bool reverse, bool hash)
    {
        var side = SideOf(stage, reverse);
        var other = Other(side);
        var armed = false;
        var sent = 0;

        // The first command is the delete, which takes the tokens, and the second is its proof.
        IDatabase Failing(IDatabase database) => DatabaseHooks.Counting(database, () =>
        {
            if (armed && ++sent == 2)
            {
                throw DatabaseHooks.Down();
            }
        });
        var options = other == RecordSide.Src ? new InstanceMoveRig.RigOptions { EffectsOnSrc = Failing } : new InstanceMoveRig.RigOptions { EffectsOnDst = Failing };
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse, options);
        await rig.UseAsync(stage, reverse);
        var key = new InstanceFillKey(rig, hash);
        await key.UnprovenAsync(other);
        await DeletedAsync(key, MoveScripts.CompactAt);
        var (tokens, proven) = (await key.TokensAsync(other), await key.ProvenAsync(other));
        var evidence = await key.MissAsync();
        armed = true;

        (await key.FillAsync(evidence, Made)).Outcome.Should().NotBe(WriteOutcome.Committed);

        sent.Should().BeGreaterThan(2, "the tokens go back");
        (await key.TokensAsync(other)).Should().Contain(tokens).And.HaveCount(tokens.Length + 1, "the token of the delete is there and not proven");
        (await key.ProvenAsync(other)).Should().BeEquivalentTo(proven).And.HaveCount(MoveScripts.CompactAt);
        (await key.HeldAsync(side)).Should().BeNull();
    }

    // The identity and the fence of the other side are checked before its tokens are taken.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_control_of_the_other_side_that_changed_or_is_fenced_refuses_the_fill(bool fenced)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        var state = await rig.UseAsync(KeyMoveStates.Copying);
        var key = new InstanceFillKey(rig, hash: false);
        await key.UnprovenAsync(RecordSide.Src);
        var evidence = await key.MissAsync();
        await rig.Raw(RecordSide.Src).HashSetAsync(key.On(RecordSide.Src).Effect.Control, fenced ? MoveScripts.ExitFenceEpochField : StateFields.Id, fenced ? state.Ep + 1 : "next");

        (await key.FillAsync(evidence, Made)).Should().Be(new Filled(WriteOutcome.NotSent, "stage_changed", false, null));

        (await key.HeldAsync(RecordSide.Dst)).Should().BeNull();
    }

    // A fill waits for the replica of the side it writes, and of the other side only when it deletes there.
    [Theory]
    [MemberData(nameof(TwoCopies))]
    public async Task A_replica_wait_known_to_fail_on_the_other_side_stops_only_a_fill_that_deletes_there(string stage, bool reverse, bool hash)
    {
        var side = SideOf(stage, reverse);
        var other = Other(side);
        foreach (var proven in new[] { false, true })
        {
            var (failing, sent) = (false, 0);
            var options = new InstanceMoveRig.RigOptions
            {
                Durable = true,
                ReplicaWaitFails = asked => failing && asked == other,
                EffectsOnSrc = database => DatabaseHooks.Counting(database, () => sent++),
                EffectsOnDst = database => DatabaseHooks.Counting(database, () => sent++),
            };
            await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse, options);
            await rig.UseAsync(stage, reverse);
            var key = new InstanceFillKey(rig, hash);
            await (proven ? key.RemoveAsync() : key.UnprovenAsync(other));
            var evidence = (await key.MissAsync())!;
            (failing, sent) = (true, 0);

            (await key.WriterFillAsync(evidence, Made)).Should().Be(
                proven ? InstanceWriteResult.Applied : new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.ReplicaUnavailable));

            sent.Should().Be(proven ? 1 : 0);
            (await key.HeldAsync(side)).Should().Be(proven ? Made : null);
        }
    }

    private static async Task DeletedAsync(InstanceFillKey key, int count)
    {
        for (var i = 0; i < count; i++)
        {
            await key.RemoveAsync();
        }
    }
}
