using System.Collections.Concurrent;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;
using InstanceWitness = UiPath.Caching.Migration.KeyMove.InstanceWitness;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed partial class InstanceWitnessTests(TwoServerFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(true, true, true)]
    [InlineData(true, false, false)]
    [InlineData(false, true, true)]
    [InlineData(false, false, false)]
    public async Task A_resurrected_delete_stays_rolled_even_when_a_later_effect_replaces_the_token_count(bool srcScripts, bool dstScripts, bool source)
    {
        await using var kit = await OpenAsync(srcScripts, dstScripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "value";
        var side = source ? RecordSide.Src : RecordSide.Dst;
        var db = source ? kit.RawSrc : kit.RawDst;
        var records = Records(kit, side, logical);
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        await db.StringSetAsync(records.Effect.Data, "old");

        (await EffectAsync(witness, kit, state.Id, logical, side, "old", RedisValue.Null)).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        (await db.KeyTimeToLiveAsync(records.Effect.Tokens)).Should().BeNull();
        (await db.SetLengthAsync(records.Effect.Tokens)).Should().Be(1);

        // A failover restores the old value and loses the tombstone.
        await db.KeyDeleteAsync(records.Effect.Tokens);
        await db.StringSetAsync(records.Effect.Data, "old");
        (await EffectAsync(witness, kit, state.Id, logical, side, "old", "new")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        (await db.SetLengthAsync(records.Effect.Tokens)).Should().Be(1);
        (await witness.ReadAsync(kit.Group, logical, state, Ct)).IsNull.Should().BeTrue();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_delete_persists_a_previously_expiring_token_set(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "value";
        var records = Records(kit, RecordSide.Src, logical);
        await kit.RawSrc.StringSetAsync(records.Effect.Data, "value");
        await kit.RawSrc.SetAddAsync(records.Effect.Tokens, "prior");
        (await kit.RawSrc.KeyExpireAsync(records.Effect.Tokens, TimeSpan.FromHours(1))).Should().BeTrue();

        (await EffectAsync(kit.Placement.Witnesses(kit.Generations, kit.Time), kit, state.Id, logical, RecordSide.Src, "value", RedisValue.Null)).Outcome
            .Should().Be(CheckedMoveOutcome.Applied);
        (await kit.RawSrc.SetLengthAsync(records.Effect.Tokens)).Should().Be(2);
        (await kit.RawSrc.KeyTimeToLiveAsync(records.Effect.Tokens)).Should().BeNull();
    }

    [Theory]
    [InlineData(true, true, false)]
    [InlineData(false, false, false)]
    [InlineData(true, false, true)]
    [InlineData(false, true, true)]
    public async Task A_writer_reads_its_token_back_after_witnessing_it(bool srcScripts, bool dstScripts, bool source)
    {
        await using var kit = await OpenAsync(srcScripts, dstScripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "value";
        var side = source ? RecordSide.Src : RecordSide.Dst;
        var local = source ? kit.RawSrc : kit.RawDst;
        var peer = source ? kit.RawDst : kit.RawSrc;
        var records = Records(kit, side, logical);
        var witnesses = Records(kit, source ? RecordSide.Dst : RecordSide.Src, logical).PeerWitnesses;
        var cut = 0;
        var db = InterceptingProxy.Wrap(local, (method, _) =>
        {
            if (method.Name is nameof(IDatabase.ScriptEvaluateAsync) or nameof(IDatabase.CreateTransaction) && Interlocked.Increment(ref cut) == 2)
            {
                peer.SetLength(witnesses).Should().Be(1);
                local.KeyDelete(records.Effect.Tokens);
            }

            return InterceptingProxy.Proceed;
        });
        var reported = new List<(string Group, string Key, RecordSide Side)>();
        var witness = WithDatabases(kit, source ? db : peer, source ? peer : db, (group, key, rolled) => reported.Add((group, key, rolled)));
        (await EffectAsync(witness, kit, state.Id, logical, side, RedisValue.Null, "value")).Outcome.Should().Be(CheckedMoveOutcome.Unknown);
        reported.Should().ContainSingle().Which.Should().Be((kit.Group, logical, side));
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task The_read_refuses_a_different_identity_on_either_instance(bool scripts, bool source)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "value";
        await kit.RawDst.StringSetAsync(logical, "stale");
        await kit.RawSrc.StringSetAsync(logical, "also stale");
        var db = source ? kit.RawSrc : kit.RawDst;
        await db.HashSetAsync(source ? kit.SrcRecord : kit.DstRecord, StateFields.Id, "after-repair");

        (await kit.Placement.Witnesses(kit.Generations, kit.Time).ReadAsync(kit.Group, logical, state, Ct)).IsNull.Should().BeTrue();
    }

    [Fact]
    public async Task A_witnessed_effect_retries_a_watch_abort_on_the_injected_clock()
    {
        await using var kit = await OpenAsync(scripts: false);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "value";
        await using var abort = await WatchAbortHarness.CreateAsync(kit.RawDst, TwoServerFixture.Dst!, kit.DstRecord, 1);
        var clock = new ManualTimeProvider();
        var witness = WithDatabases(kit, kit.RawSrc, abort.Database, time: clock);
        var effect = EffectAsync(witness, kit, state.Id, logical, RecordSide.Dst, RedisValue.Null, "value");

        var timer = clock.WhenTimersCreatedAsync(0);
        (await Task.WhenAny(timer, effect).WaitAsync(Ct)).Should().Be(timer);
        clock.NextTimerDueIn.Should().Be(TimeSpan.FromMilliseconds(1));
        effect.IsCompleted.Should().BeFalse();
        clock.Advance(clock.NextTimerDueIn);

        (await effect).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        abort.Aborted.Should().Be(1);
    }

    [Fact]
    public async Task Watch_contention_does_not_count_as_witness_capacity()
    {
        await using var kit = await OpenAsync(scripts: false);
        var state = (await kit.ReadStateAsync())!;
        var key = kit.LibraryPrefix + "watch-contention";
        await using var abort = await WatchAbortHarness.CreateAsync(kit.RawDst, TwoServerFixture.Dst!, kit.DstRecord, int.MaxValue);
        using var capacity = new KeyMoveMeterRecorder(KeyMoveTelemetry.WitnessBusyInstrument, kit.Group);
        using var contention = new KeyMoveMeterRecorder(KeyMoveTelemetry.CheckedBusyInstrument, kit.Group);
        var clock = new ManualTimeProvider();
        var witness = WithDatabases(kit, kit.RawSrc, abort.Database, time: clock);
        var effect = EffectAsync(witness, kit, state.Id, key, RecordSide.Dst, RedisValue.Null, "value");

        for (var retry = 0; retry < MoveScripts.CheckedWatchAttempts - 1; retry++)
        {
            var timer = clock.WhenTimersCreatedAsync(retry);
            (await Task.WhenAny(timer, effect).WaitAsync(Ct)).Should().Be(timer);
            clock.Advance(clock.NextTimerDueIn);
        }

        (await effect).Outcome.Should().Be(CheckedMoveOutcome.Busy);
        capacity.Measured.Should().BeEmpty();
        var (count, tags) = contention.Measured.Should().ContainSingle().Which;
        count.Should().Be(1);
        tags["reason"].Should().Be("watch_contention");
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    public async Task Key_repair_uses_the_next_epoch_and_refuses_an_in_flight_effect(bool scripts, bool source)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "value";
        var side = source ? RecordSide.Src : RecordSide.Dst;
        var db = source ? kit.RawSrc : kit.RawDst;
        var peer = source ? kit.RawDst : kit.RawSrc;
        var records = Records(kit, side, logical);
        var witnesses = Records(kit, source ? RecordSide.Dst : RecordSide.Src, logical).PeerWitnesses;
        await db.StringSetAsync(records.Effect.Data, "rolled");
        await db.StringSetAsync(records.Effect.Fence, "old-fence");
        await db.StringSetAsync(records.Effect.Marker, "old-marker");
        await peer.SetAddAsync(witnesses, "lost-token");
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();

        var target = witness.CreateRepairTarget(state, logical, side);
        var options = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease, BeforeDurable: FinishAsync);
        (await kit.RunAsync(state, target, options)).Outcome.Should().Be(TransitionOutcome.Completed);

        var repaired = (await kit.ReadStateAsync())!;
        repaired.Ep.Should().Be(state.Ep + 1);
        repaired.Id.Should().NotBe(state.Id);
        repaired.State.Should().Be(state.State);
        (await db.KeyExistsAsync([records.Effect.Data, records.Effect.Fence, records.Effect.Marker])).Should().Be(0);
        var token = (await db.SetMembersAsync(records.Effect.Tokens)).Should().ContainSingle().Which;
        token.ToString().Should().StartWith(repaired.Id + "/");
        (await peer.SetMembersAsync(witnesses)).Should().Equal(token);
        (await EffectAsync(witness, kit, state.Id, logical, side, RedisValue.Null, "in-flight")).Outcome.Should().Be(CheckedMoveOutcome.Refused);

        async Task<TransitionResult?> FinishAsync(CancellationToken ct)
        {
            var pending = (await kit.ReadStateAsync())!;
            (await witness.FinishKeyRepairAsync(kit.Group, pending, () => Task.FromResult(lease.HoldsLease), ct)).Should().BeTrue();
            return null;
        }
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    public async Task Repair_cannot_expose_a_value_restored_by_a_replica_that_missed_the_flush(bool scripts, bool source)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "rolled-repair";
        var side = source ? RecordSide.Src : RecordSide.Dst;
        var local = source ? kit.RawSrc : kit.RawDst;
        var peer = source ? kit.RawDst : kit.RawSrc;
        var effect = Records(kit, side, logical).Effect;
        var evidence = Records(kit, source ? RecordSide.Dst : RecordSide.Src, logical).PeerWitnesses;
        await local.StringSetAsync(effect.Data, "obsolete");
        await peer.SetAddAsync(evidence, "lost-effect");
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var target = witness.CreateRepairTarget(state, logical, side);

        (await kit.RunAsync(state, target, new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease, BeforeDurable: FinishAsync)))
            .Outcome.Should().Be(TransitionOutcome.Completed);
        var repaired = (await kit.ReadStateAsync())!;

        // The promoted replica received the new control, but missed the atomic flush and its proof.
        await local.KeyDeleteAsync([effect.Tokens, kit.Placement.Names(side).WitnessKeyReceipt(logical, peer: false)]);
        await local.StringSetAsync(effect.Data, "obsolete");

        (await witness.ReadAsync(kit.Group, logical, repaired, Ct)).IsNull.Should().BeTrue();

        async Task<TransitionResult?> FinishAsync(CancellationToken ct)
        {
            var pending = (await kit.ReadStateAsync())!;
            (await witness.FinishKeyRepairAsync(kit.Group, pending, () => Task.FromResult(lease.HoldsLease), ct)).Should().BeTrue();
            return null;
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Repair_can_replace_a_full_peer_set_including_a_previous_repair_token(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "full-peer";
        var source = Records(kit, RecordSide.Src, logical);
        var destination = Records(kit, RecordSide.Dst, logical);
        RedisValue[] old = [.. Enumerable.Range(0, 4096).Select(i => (RedisValue)($"{state.Id}/effect-{i}")), "abandoned/repair-dst"];
        await kit.RawSrc.SetAddAsync(source.PeerWitnesses, old);
        await kit.RawDst.StringSetAsync(destination.Effect.Data, "obsolete");
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var target = witness.CreateRepairTarget(state, logical, RecordSide.Dst);
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var options = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease, BeforeDurable: FinishAsync);

        (await kit.RunAsync(state, target, options)).Outcome.Should().Be(TransitionOutcome.Completed);

        var replacement = (await kit.RawDst.SetMembersAsync(destination.Effect.Tokens)).Should().ContainSingle().Which;
        (await kit.RawSrc.SetMembersAsync(source.PeerWitnesses)).Should().Equal(replacement);

        async Task<TransitionResult?> FinishAsync(CancellationToken ct)
        {
            var pending = (await kit.ReadStateAsync())!;
            return await witness.FinishKeyRepairAsync(kit.Group, pending, () => Task.FromResult(lease.HoldsLease), ct)
                ? null : new TransitionResult(TransitionOutcome.CommitIncomplete);
        }
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_promotion_at_either_side_of_readback_keeps_peer_evidence(bool scripts, bool afterReadback)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "promoted-during-proof";
        var source = Records(kit, RecordSide.Src, logical);
        var effect = Records(kit, RecordSide.Dst, logical).Effect;
        await kit.RawSrc.SetAddAsync(source.PeerWitnesses, "old-effect");
        await kit.RawDst.StringSetAsync(effect.Data, "obsolete");
        var target = kit.Placement.Witnesses(kit.Generations, kit.Time).CreateRepairTarget(state, logical, RecordSide.Dst);
        var local = WatchRepairReadback(kit.RawDst, scripts, target.Id + "/repair-dst", RestoreAsync);
        var witness = WithDatabases(kit, kit.RawSrc, afterReadback ? kit.RawDst : local);
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        var stateScripts = kit.DstCapabilities.MoveScriptsOn(kit.RawDst, "dst");
        (await stateScripts.TransitAsync(kit.StateKey, StateExpectation.Holding(state.Ep, state.Id, 1), target, lease.Fence)).Should().Be(MoveScripts.Written);
        var pending = (await kit.ReadStateAsync())!;
        await InstallControlAsync(kit.SrcRecord, RecordSide.Src);
        await InstallControlAsync(kit.DstRecord, RecordSide.Dst);
        var leaseChecks = 0;

        var repaired = await witness.FinishKeyRepairAsync(kit.Group, pending, HoldsLeaseAsync, Ct);

        repaired.Should().BeFalse();
        (await kit.RawSrc.SetMembersAsync(source.PeerWitnesses)).Should().Equal((RedisValue)"old-effect");
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();

        async Task RestoreAsync()
        {
            (await kit.RawDst.SetLengthAsync(effect.Tokens)).Should().Be(1);
            (await kit.RawSrc.SetMembersAsync(source.PeerWitnesses)).Should().Equal((RedisValue)"old-effect");
            await kit.RawDst.KeyDeleteAsync([effect.Tokens, kit.Placement.Names(RecordSide.Dst).WitnessKeyReceipt(logical, peer: false)]);
            await kit.RawDst.StringSetAsync(effect.Data, "obsolete");
        }

        async Task<bool> HoldsLeaseAsync()
        {
            if (afterReadback && ++leaseChecks == 2)
            {
                await RestoreAsync();
            }

            return lease.HoldsLease;
        }

        async Task InstallControlAsync(RedisKey control, RecordSide side)
        {
            var commands = side == RecordSide.Src ? kit.SrcCapabilities.MoveScriptsOn(kit.RawSrc, "src") : stateScripts;
            (await commands.ControlSyncAsync(control, pending.ToControlRecord([]))).Should().Be(MoveScripts.Written);
            (await commands.ControlCommitAsync(control, pending.Ep, pending.Id)).Should().Be(MoveScripts.Written);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Settle_witnesses_both_live_sets_and_refuses_a_rolled_copy(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "value";
        var dst = Records(kit, RecordSide.Dst, logical);
        var src = Records(kit, RecordSide.Src, logical);
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        await kit.RawSrc.SetAddAsync(src.Effect.Tokens, "src-effect");
        await kit.RawDst.SetAddAsync(dst.Effect.Tokens, "dst-effect");

        (await witness.SettleKeyAsync(kit.Group, logical, state.Id, () => true, Ct)).Should().BeTrue();
        (await kit.RawDst.SetMembersAsync(dst.PeerWitnesses)).Should().Equal((RedisValue)"src-effect");
        (await kit.RawSrc.SetMembersAsync(src.PeerWitnesses)).Should().Equal((RedisValue)"dst-effect");

        await kit.RawSrc.KeyDeleteAsync(src.Effect.Tokens);
        (await witness.SettleKeyAsync(kit.Group, logical, state.Id, () => true, Ct)).Should().BeFalse();
        (await kit.RawDst.SetMembersAsync(dst.PeerWitnesses)).Should().Equal((RedisValue)"src-effect");
    }

    [Fact]
    public async Task Settle_finds_rolled_tombstones_in_the_surviving_peers_index()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "value";
        var records = Records(kit, RecordSide.Dst, logical);
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        await kit.RawDst.StringSetAsync(records.Effect.Data, "value");
        (await EffectAsync(witness, kit, state.Id, logical, RecordSide.Dst, "value", RedisValue.Null)).Outcome.Should().Be(CheckedMoveOutcome.Applied);
        (await witness.SettleAsync(kit.Group, state.Id, () => true, Ct)).Should().BeTrue();

        await kit.RawDst.KeyDeleteAsync([records.Effect.Tokens, kit.Placement.Names(RecordSide.Dst).WitnessIndex(kit.Group, 0)]);
        (await witness.SettleAsync(kit.Group, state.Id, () => true, Ct)).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Witness_index_cannot_overwrite_another_groups_control_hash(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "indexed";
        var src = kit.Placement.Names(RecordSide.Src).Control(kit.Group + ":witness-keys", 0);
        var dst = kit.Placement.Names(RecordSide.Dst).Control(kit.Group + ":witness-keys", 0);
        await kit.RawSrc.HashSetAsync(src, StateFields.Id, "other");
        await kit.RawDst.HashSetAsync(dst, StateFields.Id, "other");

        (await EffectAsync(kit.Placement.Witnesses(kit.Generations, kit.Time), kit, state.Id, logical, RecordSide.Dst, RedisValue.Null, "new"))
            .Outcome.Should().Be(CheckedMoveOutcome.Applied);
        (await kit.RawSrc.HashGetAsync(src, StateFields.Id)).Should().Be((RedisValue)"other");
        (await kit.RawDst.HashGetAsync(dst, StateFields.Id)).Should().Be((RedisValue)"other");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Contract_cleanup_cannot_remove_the_witness_set_for_the_same_data_key(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "shared";
        var names = kit.Placement.Names(RecordSide.Dst);
        var ordinary = names.InstanceRecords(RecordSide.Dst, kit.Group, logical).Effect.Tokens;
        await kit.RawDst.SetAddAsync(ordinary, "contract-token");
        await kit.RawDst.SortedSetAddAsync(names.ContractTokens(kit.Group, logical), ordinary.ToString(), 0);

        (await EffectAsync(kit.Placement.Witnesses(kit.Generations, kit.Time), kit, state.Id, logical, RecordSide.Dst, RedisValue.Null, "new"))
            .Outcome.Should().Be(CheckedMoveOutcome.Applied);
        var journal = new ContractJournal(
            (kit.RawSrc, kit.SrcCapabilities.MoveScriptsOn(kit.RawSrc, "src"), kit.Placement.Names(RecordSide.Src)),
            (kit.RawDst, kit.DstCapabilities.MoveScriptsOn(kit.RawDst, "dst"), names));

        (await journal.CompleteAsync(kit.Group, Ct)).Should().BeTrue();
        (await kit.RawDst.KeyExistsAsync(ordinary)).Should().BeFalse();
        (await kit.RawDst.SetLengthAsync(Records(kit, RecordSide.Dst, logical).Effect.Tokens)).Should().Be(1);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Saturated_token_sets_keep_evidence_and_refuse_new_tokens(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "saturated";
        using var metrics = new KeyMoveMeterRecorder(KeyMoveTelemetry.WitnessBusyInstrument, kit.Group);
        var dst = Records(kit, RecordSide.Dst, logical);
        var src = Records(kit, RecordSide.Src, logical);
        var tokens = Enumerable.Range(0, 4096).Select(i => (RedisValue)($"old/{i}")).ToArray();
        await kit.RawDst.SetAddAsync(dst.Effect.Tokens, tokens);
        await kit.RawSrc.SetAddAsync(src.PeerWitnesses, tokens);
        await kit.RawDst.StringSetAsync(logical, "old");

        (await EffectAsync(kit.Placement.Witnesses(kit.Generations, kit.Time), kit, state.Id, logical, RecordSide.Dst, "old", "new"))
            .Outcome.Should().Be(CheckedMoveOutcome.Busy);
        var (count, tags) = metrics.Measured.Should().ContainSingle().Which;
        count.Should().Be(1);
        tags["side"].Should().Be("dst");
        (await kit.RawDst.StringGetAsync(logical)).Should().Be((RedisValue)"old");
        (await kit.RawDst.SetMembersAsync(dst.Effect.Tokens)).ToHashSet().SetEquals(tokens).Should().BeTrue();
        (await kit.RawDst.KeyTimeToLiveAsync(dst.Effect.Tokens)).Should().BeNull();

        var commands = kit.SrcCapabilities.MoveScriptsOn(kit.RawSrc, "src");
        (await commands.WriteWitnessAsync(src.Effect.Control, src.PeerWitnesses, state.Id, [tokens[0], tokens[1]])).Should().BeTrue();
        (await commands.WriteWitnessAsync(src.Effect.Control, src.PeerWitnesses, state.Id, [tokens[0], "overflow"])).Should().BeFalse();
        (await kit.RawSrc.SetMembersAsync(src.PeerWitnesses)).ToHashSet().SetEquals(tokens).Should().BeTrue();
    }

    [Fact]
    public async Task Settle_samples_each_distinct_indexed_key_once_per_pass()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = Enumerable.Range(0, 35).Select(i => kit.LibraryPrefix + "settle" + i).ToArray();
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        foreach (var key in logical)
        {
            (await EffectAsync(witness, kit, state.Id, key, RecordSide.Dst, RedisValue.Null, "value"))
                .Outcome.Should().Be(CheckedMoveOutcome.Applied);
        }

        var sourceSamples = new ConcurrentBag<string>();
        var destinationSamples = new ConcurrentBag<string>();
        var observed = WithDatabases(kit, Observe(kit.RawSrc, sourceSamples), Observe(kit.RawDst, destinationSamples));

        (await observed.SettleAsync(kit.Group, state.Id, () => true, Ct)).Should().BeTrue();
        var expected = logical.Concat(logical);
        sourceSamples.Should().BeEquivalentTo(expected);
        destinationSamples.Should().BeEquivalentTo(expected);

        static IDatabase Observe(IDatabase database, ConcurrentBag<string> samples) =>
            InterceptingProxy.Wrap(database, (method, args) =>
            {
                if (method.Name == nameof(IDatabase.ScriptEvaluateAsync) && ((string)args[0]!).Contains("local value = false", StringComparison.Ordinal))
                {
                    samples.Add(((RedisKey[])args[1]!)[1].ToString());
                }

                return InterceptingProxy.Proceed;
            });
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_two_copy_read_dispatches_one_value_sample_to_each_side_before_waiting(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "value";
        await kit.RawDst.StringSetAsync(logical, "value");
        var dispatched = new ConcurrentBag<RecordSide>();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var src = Observe(kit.RawSrc, RecordSide.Src);
        var dst = Observe(kit.RawDst, RecordSide.Dst);
        var result = WithDatabases(kit, src, dst).ReadAsync(kit.Group, logical, state, Ct);

        try
        {
            dispatched.Should().BeEquivalentTo([RecordSide.Src, RecordSide.Dst]);
        }
        finally
        {
            release.TrySetResult();
            await result;
        }

        (await result).Should().Be((RedisValue)"value");
        dispatched.Should().BeEquivalentTo([RecordSide.Src, RecordSide.Dst]);

        IDatabase Observe(IDatabase database, RecordSide side) => InterceptingProxy.Wrap(database, (method, args) =>
        {
            if (method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args[0] is string script && args[1] is RedisKey[] keys && args[2] is RedisValue[] values)
            {
                dispatched.Add(side);
                return SampleAsync(script, keys, values);
            }

            if (method.Name == nameof(IDatabase.CreateTransaction))
            {
                var transaction = database.CreateTransaction();
                return InterceptingProxy.Wrap(transaction, (command, _) =>
                {
                    if (command.Name != nameof(ITransaction.ExecuteAsync))
                    {
                        return InterceptingProxy.Proceed;
                    }

                    dispatched.Add(side);
                    return ExecuteAsync(transaction);
                });
            }

            return InterceptingProxy.Proceed;

            async Task<RedisResult> SampleAsync(string script, RedisKey[] keys, RedisValue[] values)
            {
                await release.Task.WaitAsync(Ct);
                return await database.ScriptEvaluateAsync(script, keys, values, CommandFlags.DemandMaster);
            }
        });

        async Task<bool> ExecuteAsync(ITransaction transaction)
        {
            await release.Task.WaitAsync(Ct);
            return await transaction.ExecuteAsync(CommandFlags.DemandMaster);
        }
    }

    [Fact]
    public async Task A_matching_count_cannot_cover_the_loss_of_an_acknowledged_tombstone()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "value";
        var records = Records(kit, RecordSide.Dst, logical);
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        await kit.RawDst.StringSetAsync(logical, "obsolete");
        (await EffectAsync(witness, kit, state.Id, logical, RecordSide.Dst, "obsolete", RedisValue.Null))
            .Outcome.Should().Be(CheckedMoveOutcome.Applied);

        // A replica image restores the old value and an unrelated proof of the same cardinality.
        await kit.RawDst.KeyDeleteAsync([records.Effect.Tokens, records.TokenDigest]);
        await kit.RawDst.SetAddAsync(records.Effect.Tokens, state.Id + "/unrelated");
        await kit.RawDst.StringSetAsync(logical, "obsolete");

        (await witness.ReadAsync(kit.Group, logical, state, Ct)).IsNull.Should().BeTrue();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_healthy_write_between_samples_is_visible_without_reporting_rollback(bool sourceFirst)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "between-samples";
        var first = sourceFirst ? RecordSide.Src : RecordSide.Dst;
        var rolled = new ConcurrentBag<RecordSide>();
        var reader = WithWriteBetweenSamples(kit, state.Id, logical, first, (_, _, side) => rolled.Add(side));

        (await reader.ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"healthy");
        rolled.Should().BeEmpty();
    }

    [Fact]
    public async Task A_confirmation_with_new_peer_evidence_rechecks_the_preferred_copy()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "rolled-after-first-sample";
        var writer = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var dstRecords = Records(kit, RecordSide.Dst, logical);
        var effect = dstRecords.Effect;
        await kit.RawDst.StringSetAsync(effect.Data, "old-dst");
        var sourceSampled = new[]
        {
            new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
        };
        var reports = new ConcurrentBag<RecordSide>();

        // The summary and the full sample of the source both precede a source write, so the pair that the read acts on is stale; the third source sample is the confirmation.
        var src = ObserveSamples(kit.RawSrc, async (sample, count) =>
        {
            if (count == 3)
            {
                (await EffectAsync(writer, kit, state.Id, logical, RecordSide.Dst, "old-dst", "rolled-dst")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
                await kit.RawDst.StringSetAsync(effect.Data, "old-dst");
                await kit.RawDst.KeyDeleteAsync([effect.Tokens, dstRecords.TokenDigest]);
            }

            var result = await sample();
            if (count <= sourceSampled.Length)
            {
                sourceSampled[count - 1].TrySetResult();
            }

            return result;
        });
        var dst = ObserveSamples(kit.RawDst, async (sample, count) =>
        {
            if (count <= sourceSampled.Length)
            {
                await sourceSampled[count - 1].Task.WaitAsync(Ct);
                var applied = count == 1
                    ? await EffectAsync(writer, kit, state.Id, logical, RecordSide.Src, RedisValue.Null, "first-src")
                    : await EffectAsync(writer, kit, state.Id, logical, RecordSide.Src, "first-src", "new-src");
                applied.Outcome.Should().Be(CheckedMoveOutcome.Applied);
            }

            return await sample();
        });
        var reader = WithDatabases(kit, src, dst, (_, _, side) => reports.Add(side));

        (await reader.ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"new-src");
        reports.Should().ContainSingle().Which.Should().Be(RecordSide.Dst);
    }

    private static InstanceKeyRecords Records(TwoServerKit kit, RecordSide side, string logical) =>
        kit.Placement.Names(side).WitnessRecords(side, kit.Group, logical);

    private static IDatabase ObserveSamples(IDatabase database, Func<Func<Task<RedisResult>>, int, Task<RedisResult>> observe)
    {
        var samples = 0;
        return InterceptingProxy.Wrap(database, (method, args) =>
            method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args[0] is string script &&
            script.Contains("local value = false", StringComparison.Ordinal) &&
            args[1] is RedisKey[] keys && args[2] is RedisValue[] values
                ? observe(() => database.ScriptEvaluateAsync(script, keys, values, CommandFlags.DemandMaster), Interlocked.Increment(ref samples))
                : InterceptingProxy.Proceed);
    }

    private static InstanceWitness WithDatabases(
        TwoServerKit kit, IDatabase src, IDatabase dst, Action<string, string, RecordSide>? reportRolled = null, TimeProvider? time = null, MovePlacement? placement = null, int? dedupeLimit = null)
    {
        return new InstanceWitness(placement ?? kit.Placement, Scripts, kit.Generations, time ?? kit.Time, reportRolled, dedupeLimit ?? InstanceWitness.DefaultDedupeLimit);

        MoveScripts Scripts(RecordSide side) => side == RecordSide.Src
            ? kit.SrcCapabilities.MoveScriptsOn(src, "src")
            : kit.DstCapabilities.MoveScriptsOn(dst, "dst");
    }

    private static InstanceWitness WithWriteBetweenSamples(
        TwoServerKit kit, string id, string logical, RecordSide first, Action<string, string, RecordSide>? report = null)
    {
        var captured = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var writer = kit.Placement.Witnesses(kit.Generations, kit.Time);
        return WithDatabases(kit, Observe(kit.RawSrc, RecordSide.Src), Observe(kit.RawDst, RecordSide.Dst), report);

        IDatabase Observe(IDatabase database, RecordSide side)
        {
            var samples = 0;
            return InterceptingProxy.Wrap(database, (method, args) =>
                method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args[0] is string script &&
                script.Contains("local value = false", StringComparison.Ordinal) &&
                args[1] is RedisKey[] keys && args[2] is RedisValue[] values &&
                Interlocked.Increment(ref samples) == 1
                    ? SampleAsync(script, keys, values)
                    : InterceptingProxy.Proceed);

            async Task<RedisResult> SampleAsync(string script, RedisKey[] keys, RedisValue[] values)
            {
                if (side == first)
                {
                    var reply = await database.ScriptEvaluateAsync(script, keys, values, CommandFlags.DemandMaster);
                    captured.TrySetResult();
                    return reply;
                }

                await captured.Task.WaitAsync(Ct);
                (await EffectAsync(writer, kit, id, logical, first, RedisValue.Null, "healthy")).Outcome.Should().Be(CheckedMoveOutcome.Applied);
                return await database.ScriptEvaluateAsync(script, keys, values, CommandFlags.DemandMaster);
            }
        }
    }

    private static IDatabase WatchRepairReadback(IDatabase database, bool scripts, RedisValue token, Func<Task> cut, bool afterReadback = false)
    {
        return InterceptingProxy.Wrap(database, (method, args) => method.Name switch
        {
            nameof(IDatabase.ScriptEvaluateAsync) when scripts && args is [string script, RedisKey[] keys, RedisValue[] values, CommandFlags flags] &&
                values is [_, var checking] && checking == token => AtReadbackAsync(() => database.ScriptEvaluateAsync(script, keys, values, flags)),
            nameof(IDatabase.CreateTransaction) when !scripts => WrapTransaction(database.CreateTransaction()),
            _ => InterceptingProxy.Proceed,
        });

        ITransaction WrapTransaction(ITransaction transaction)
        {
            var readback = false;
            return InterceptingProxy.Wrap(transaction, (method, args) =>
            {
                if (method.Name == nameof(IDatabase.SetContainsAsync) && args is [RedisKey, RedisValue observed, CommandFlags] && observed == token)
                {
                    readback = true;
                }

                return readback && method.Name == nameof(ITransaction.ExecuteAsync) && args is [CommandFlags flags]
                    ? AtReadbackAsync(() => transaction.ExecuteAsync(flags)) : InterceptingProxy.Proceed;
            });
        }

        async Task<T> AtReadbackAsync<T>(Func<Task<T>> execute)
        {
            if (!afterReadback)
            {
                await cut();
            }

            var reply = await execute();
            if (afterReadback)
            {
                await cut();
            }

            return reply;
        }
    }

    private static Task<CheckedMoveResult> EffectAsync(
        InstanceWitness witness, TwoServerKit kit, string id, string logical, RecordSide side, RedisValue before, RedisValue after, string? operation = null) =>
        witness.EffectAsync(kit.Group, logical, side, new CheckedMoveExpectation(id, RedisValue.Null, before, RedisValue.Null), after, MoveScripts.NoExpiry, operation ?? MoveScripts.NewNonce(), Ct);

    private async Task<TwoServerKit> OpenAsync(bool scripts, bool? dstScripts = null)
    {
        var kit = await TwoServerKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: dstScripts ?? scripts));
        try
        {
            var state = await kit.SeedAsync();
            (await kit.RunAsync(state, TwoServerKit.Target(state, KeyMoveStates.Copying) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
            return kit;
        }
        catch
        {
            await kit.DisposeAsync();
            throw;
        }
    }
}
