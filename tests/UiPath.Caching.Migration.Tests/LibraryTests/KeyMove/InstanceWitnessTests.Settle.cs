using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;
using InstanceWitness = UiPath.Caching.Migration.KeyMove.InstanceWitness;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceWitnessTests
{
    [Fact]
    public async Task Settle_finds_effects_that_a_cluster_source_indexes_outside_the_first_slot()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var placement = ClusterPlacement(kit, srcCluster: true, dstCluster: true);
        var onSrc = kit.LibraryPrefix + "from-src";
        var onDst = kit.LibraryPrefix + "from-dst";
        var witness = placement.Witnesses(kit.Generations, kit.Time);
        await InstallControlIdsAsync(kit, placement, state.Id, onSrc, onDst);
        (await EffectAsync(witness, kit, state.Id, onSrc, RecordSide.Src, RedisValue.Null, "src-value")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        (await EffectAsync(witness, kit, state.Id, onDst, RecordSide.Dst, RedisValue.Null, "dst-value")).Outcome.Should().Be(CheckedMoveOutcome.Applied);

        // Each peer lost its proof and its index entry, so only the side that made the effect can lead Settle to the key.
        var names = placement.Names(RecordSide.Dst);
        var srcNames = placement.Names(RecordSide.Src);
        var dstPeer = placement.Names(RecordSide.Dst).WitnessRecords(RecordSide.Dst, kit.Group, onSrc).PeerWitnesses;
        var srcPeer = srcNames.WitnessRecords(RecordSide.Src, kit.Group, onDst).PeerWitnesses;
        await kit.RawDst.KeyDeleteAsync([dstPeer, names.WitnessIndex(kit.Group, names.SlotOfContractKey(onSrc))]);
        await kit.RawSrc.KeyDeleteAsync([srcPeer, srcNames.WitnessIndex(kit.Group, srcNames.SlotOfContractKey(onDst))]);

        (await witness.SettleAsync(kit.Group, state.Id, () => true, Ct)).Should().BeTrue();
        (await kit.RawDst.SetLengthAsync(dstPeer)).Should().Be(1);
        (await kit.RawSrc.SetLengthAsync(srcPeer)).Should().Be(1);
    }

    [Fact]
    public async Task A_shard_walk_over_no_slots_is_not_a_success()
    {
        (await InstanceWitness.EveryShardAsync([], _ => Task.FromResult(true), Ct)).Should().BeFalse();
        (await InstanceWitness.EveryShardAsync([1, 2], slot => Task.FromResult(slot == 1), Ct)).Should().BeFalse();
        (await InstanceWitness.EveryShardAsync([1, 2], _ => Task.FromResult(true), Ct)).Should().BeTrue();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_failover_during_the_pass_leaves_the_settle_unfinished(bool onSource)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        foreach (var key in Enumerable.Range(0, 3).Select(i => kit.LibraryPrefix + "failover" + i))
        {
            (await EffectAsync(witness, kit, state.Id, key, RecordSide.Dst, RedisValue.Null, "value")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        }

        (await witness.SettleAsync(kit.Group, state.Id, () => true, Ct)).Should().BeTrue();
        var changed = 0;
        var moving = InterceptingProxy.Wrap(onSource ? kit.RawSrc : kit.RawDst, (method, _) =>
        {
            if (method.Name == nameof(IDatabase.ScriptEvaluateAsync) && Interlocked.Increment(ref changed) == 2)
            {
                kit.Generations.Change(onSource ? RecordSide.Src : RecordSide.Dst);
            }

            return InterceptingProxy.Proceed;
        });
        var observed = onSource ? WithDatabases(kit, moving, kit.RawDst) : WithDatabases(kit, kit.RawSrc, moving);

        (await observed.SettleAsync(kit.Group, state.Id, () => true, Ct)).Should().BeFalse();
        (await observed.SettleAsync(kit.Group, state.Id, () => true, Ct)).Should().BeTrue();
    }

    [Fact]
    public async Task An_unreadable_generation_leaves_the_settle_unfinished()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        kit.Generations.Unknown(RecordSide.Dst, true);

        (await witness.SettleAsync(kit.Group, state.Id, () => true, Ct)).Should().BeFalse();
    }

    [Fact]
    public async Task Settle_skips_peer_witness_writes_when_both_sides_already_cover_each_other()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        string[] srcKeys = [kit.LibraryPrefix + "covered-src-0", kit.LibraryPrefix + "covered-src-1"];
        string[] dstKeys = [kit.LibraryPrefix + "covered-dst-0", kit.LibraryPrefix + "covered-dst-1"];
        foreach (var key in srcKeys)
        {
            (await EffectAsync(witness, kit, state.Id, key, RecordSide.Src, RedisValue.Null, "src-v")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        }

        foreach (var key in dstKeys)
        {
            (await EffectAsync(witness, kit, state.Id, key, RecordSide.Dst, RedisValue.Null, "dst-v")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        }

        var witnessWrites = 0;
        var observed = WithDatabases(kit, CountWitnessWrites(kit.RawSrc), CountWitnessWrites(kit.RawDst));

        (await observed.SettleAsync(kit.Group, state.Id, () => true, Ct)).Should().BeTrue();
        witnessWrites.Should().Be(0, "every token is already present in its peer witness set");

        IDatabase CountWitnessWrites(IDatabase database) => InterceptingProxy.Wrap(database, (method, args) =>
        {
            if (method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args[0] is string script && script.Contains("track_added", StringComparison.Ordinal))
            {
                Interlocked.Increment(ref witnessWrites);
            }

            return InterceptingProxy.Proceed;
        });
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Completing_a_pass_retires_each_slot_batch_in_one_operation_per_side(bool scripts)
    {
        InstanceWitness.DefaultDedupeLimit.Should().BeGreaterThanOrEqualTo(1_000_000);
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var keys = Enumerable.Range(0, 40).Select(i => kit.LibraryPrefix + "retire-batch-" + i).ToArray();
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        foreach (var key in keys)
        {
            (await EffectAsync(witness, kit, state.Id, key, RecordSide.Dst, RedisValue.Null, "v")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        }

        var srcRetires = 0;
        var dstRetires = 0;
        var observed = WithDatabases(
            kit,
            CountRetires(kit.RawSrc, () => Interlocked.Increment(ref srcRetires)),
            CountRetires(kit.RawDst, () => Interlocked.Increment(ref dstRetires)));

        (await observed.CompleteAsync(kit.Group, state.Id, () => true, Ct)).Should().BeTrue();

        srcRetires.Should().Be(2, "40 keys in one control slot retire in two batches of at most 32");
        dstRetires.Should().Be(2, "40 keys in one control slot retire in two batches of at most 32");
        foreach (var key in keys)
        {
            (await kit.RawSrc.KeyExistsAsync(EvidenceKeys(kit, RecordSide.Src, key))).Should().Be(0);
            (await kit.RawDst.KeyExistsAsync(EvidenceKeys(kit, RecordSide.Dst, key))).Should().Be(0);
        }

        IDatabase CountRetires(IDatabase database, Action count) => InterceptingProxy.Wrap(database, (method, args) =>
        {
            if (scripts && method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args[0] is string script && script.Contains("-- retire witness", StringComparison.Ordinal))
            {
                count();
            }
            else if (!scripts && method.Name == nameof(IDatabase.CreateTransaction))
            {
                return CountTransactionDelete(database.CreateTransaction(), count);
            }

            return InterceptingProxy.Proceed;
        });

        static ITransaction CountTransactionDelete(ITransaction transaction, Action count)
        {
            var retiring = false;
            return InterceptingProxy.Wrap(transaction, (method, _) =>
            {
                retiring |= method.Name == nameof(ITransaction.SetRemoveAsync);
                if (retiring && method.Name == nameof(ITransaction.ExecuteAsync))
                {
                    count();
                }

                return InterceptingProxy.Proceed;
            });
        }
    }

    [Fact]
    public async Task In_a_cluster_a_retire_batch_holds_the_keys_of_one_slot_and_every_slot_is_retired()
    {
        const int Slots = 2;
        const int PerSlot = 3;
        const string RetireBatch = "-- retire witness batch";
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var placement = ClusterPlacement(kit, srcCluster: true, dstCluster: true);
        var keys = KeysSharingSlots(kit, placement.Names(RecordSide.Dst), Slots, PerSlot);
        await InstallControlIdsAsync(kit, placement, state.Id, keys);

        // The settled mark of the pass sits on the control of slot 0 of each side.
        await kit.RawSrc.HashSetAsync(placement.Names(RecordSide.Src).Control(kit.Group, 0), StateFields.Id, state.Id);
        await kit.RawDst.HashSetAsync(placement.Names(RecordSide.Dst).Control(kit.Group, 0), StateFields.Id, state.Id);
        var writer = placement.Witnesses(kit.Generations, kit.Time);
        foreach (var key in keys)
        {
            (await EffectAsync(writer, kit, state.Id, key, RecordSide.Dst, RedisValue.Null, "v")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        }

        var batches = new System.Collections.Concurrent.ConcurrentBag<(RecordSide Side, int Members, int KeySlots)>();
        var observed = WithDatabases(kit, Count(kit.RawSrc, kit.SrcMux, RecordSide.Src), Count(kit.RawDst, kit.DstMux, RecordSide.Dst), placement: placement);

        (await observed.CompleteAsync(kit.Group, state.Id, () => true, Ct)).Should().BeTrue();

        // How the keys of a slot split into batches follows the witness index scan, so only the totals and the one-slot rule are fixed.
        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            batches.Where(batch => batch.Side == side).Sum(batch => batch.Members).Should().Be(Slots * PerSlot, $"every key retires once on the {side} side");
        }

        batches.Should().OnlyContain(batch => batch.KeySlots == 1, "a script of a cluster may only name keys of one slot");
        foreach (var key in keys)
        {
            foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
            {
                var names = placement.Names(side);
                var database = side == RecordSide.Src ? kit.RawSrc : kit.RawDst;
                var records = names.WitnessRecords(side, kit.Group, key);
                (await database.KeyExistsAsync([records.Effect.Tokens, records.PeerWitnesses, records.Effect.Fence])).Should().Be(0);
                (await database.SetContainsAsync(names.WitnessIndex(kit.Group, names.SlotOfContractKey(key)), key)).Should().BeFalse();
            }
        }

        IDatabase Count(IDatabase database, IConnectionMultiplexer mux, RecordSide side) => InterceptingProxy.Wrap(database, (method, args) =>
        {
            if (method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args is [string script, RedisKey[] scriptKeys, RedisValue[] values, ..] && script.Contains(RetireBatch, StringComparison.Ordinal))
            {
                // ARGV is the identity then the members of the batch.
                batches.Add((side, values.Length - 1, scriptKeys.Select(mux.HashSlot).Distinct().Count()));
            }

            return InterceptingProxy.Proceed;
        });
    }

    [Fact]
    public void The_visited_set_visits_each_key_once_up_to_its_limit_and_lets_later_keys_through_again()
    {
        var visited = new InstanceWitness.VisitedKeys(2);

        visited.TryVisit("a").Should().BeTrue();
        visited.TryVisit("b").Should().BeTrue();
        visited.TryVisit("a").Should().BeFalse();
        visited.TryVisit("b").Should().BeFalse();
        visited.TryVisit("c").Should().BeTrue();
        visited.TryVisit("c").Should().BeTrue("a key past the limit is not remembered, and a visit is idempotent");
    }

    [Fact]
    public void The_visited_set_tells_apart_a_hundred_thousand_distinct_keys_including_long_and_non_ascii_names()
    {
        var visited = new InstanceWitness.VisitedKeys(InstanceWitness.DefaultDedupeLimit);
        var names = Enumerable.Range(0, 100_000).Select(i => "app:cache:" + i).Append(new string('x', 500)).Append(new string('x', 501)).Append("clé-\u00e9").Append("clé-\u00e8");

        foreach (var name in names)
        {
            visited.TryVisit(name).Should().BeTrue(name);
        }

        foreach (var name in names)
        {
            visited.TryVisit(name).Should().BeFalse(name);
        }
    }

    // Names that share a hash slot, per slot, so a batch of a slot has several keys.
    private static string[] KeysSharingSlots(TwoServerKit kit, MoveKeyNames names, int slots, int perSlot)
    {
        var bySlot = new Dictionary<int, List<string>>();
        for (var i = 0; i < 100_000; i++)
        {
            var key = kit.LibraryPrefix + "slot-" + i;
            var slot = names.SlotOfContractKey(key);
            if (!bySlot.TryGetValue(slot, out var bucket))
            {
                bySlot[slot] = bucket = [];
            }

            bucket.Add(key);
            if (bySlot.Values.Count(keys => keys.Count >= perSlot) >= slots)
            {
                return [.. bySlot.Values.Where(keys => keys.Count >= perSlot).Take(slots).SelectMany(keys => keys.Take(perSlot))];
            }
        }

        throw new InvalidOperationException("No names share a slot.");
    }

    private static MovePlacement ClusterPlacement(TwoServerKit kit, bool srcCluster, bool dstCluster) =>
        new(kit.Views, TwoServerKit.App, kit.LibraryPrefix, kit.SrcCapabilities, kit.DstCapabilities, dstCluster, srcCluster);

    private static async Task InstallControlIdsAsync(TwoServerKit kit, MovePlacement placement, string id, params string[] logical)
    {
        foreach (var key in logical)
        {
            await kit.RawSrc.HashSetAsync(placement.Names(RecordSide.Src).ControlFor(kit.Group, key), StateFields.Id, id);
            await kit.RawDst.HashSetAsync(placement.Names(RecordSide.Dst).ControlFor(kit.Group, key), StateFields.Id, id);
        }
    }
}
