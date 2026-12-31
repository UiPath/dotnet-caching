using System.Text.Json;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class ForeignSourceMoveTests(RedisFixture fixture) : RouterTestBase
{
    [Fact]
    public async Task A_promotion_holds_clear_until_a_compare_delete_with_a_lost_reply_has_settled()
    {
        var bound = TimeSpan.FromSeconds(45);
        Func<Task<RedisResult>>? pendingDelete = null;
        ForeignHash? adapter = null;
        await using var kit = await OpenAsync(
            layout: current => adapter = new ForeignHash(current) { BeforeClear = _ => Task.CompletedTask, SettleWithin = bound },
            interceptDb: db => InterceptingProxy.Wrap(db, (method, args) =>
            {
                if (method.Name != nameof(IDatabase.ScriptEvaluateAsync) || args is not [string script, RedisKey[] keys, RedisValue[] values, ..] ||
                    values.Length != 2 || !script.Contains("matches_move(", StringComparison.Ordinal))
                {
                    return InterceptingProxy.Proceed;
                }

                pendingDelete = () => db.ScriptEvaluateAsync(script, keys, values, CommandFlags.DemandMaster);
                return Task.FromException<RedisResult>(new TimeoutException("The compare-delete reply was lost."));
            }));
        var source = adapter ?? throw new InvalidOperationException("The move layout was not created.");
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copying);
        await PutAsync(kit, "k", "held");

        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(new Item("held"));
        var delete = pendingDelete ?? throw new InvalidOperationException("Promotion did not attempt compare-delete.");
        var clear = source.AcquireClearAsync(Ct).AsTask();
        var blockedAfterReply = !clear.IsCompleted;
        var clock = (ManualTimeProvider)kit.Clock;
        clock.Advance(bound - TimeSpan.FromSeconds(1));
        var blockedBeforeDeadline = !clear.IsCompleted;
        var deleted = (long)await delete();
        clock.Advance(TimeSpan.FromSeconds(1));
        await using var lease = await clear.WaitAsync(Ct);

        blockedAfterReply.Should().BeTrue();
        blockedBeforeDeadline.Should().BeTrue();
        deleted.Should().Be(1);
        lease.Should().NotBeNull();
    }

    [Fact]
    public async Task A_foreign_stale_hash_promotes_with_its_original_logical_and_physical_bounds()
    {
        await using var kit = await OpenAsync();
        var now = kit.Clock.GetUtcNow();
        var fresh = now.AddSeconds(-1);
        var physical = now.AddMinutes(2);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copying);
        await PutAsync(kit, "k", "old", fresh, physical);

        var moved = await kit.Client.ReadAsync("k", Ct);
        moved.Kind.Should().Be(ReadOutcome.Absent);
        moved.Value.Should().BeNull();
        moved.Stale!.Value.Should().Be(new Item("old"));
        moved.Stale.FreshUntil.Should().Be(fresh);
        moved.Stale.PhysicalUntil.Should().BeOnOrBefore(physical);
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        var stored = (byte[]?)await kit.Db.StringGetAsync(kit.N("k"));
        EntryFrame.TryRead(stored!, out var frame).Should().BeTrue();
        frame.Expiration.Should().BeOnOrBefore(fresh);
        (frame.Expiration + frame.Window).Should().BeOnOrBefore(physical);
        (await kit.Db.KeyTimeToLiveAsync(kit.N("k")))!.Value.Should().BeLessThanOrEqualTo(physical - now);

        ((ManualTimeProvider)kit.Clock).Advance(TimeSpan.FromMinutes(2));
        var after = await kit.Client.ReadAsync("k", Ct);
        after.Kind.Should().Be(ReadOutcome.Absent);
        after.Stale.Should().BeNull();
    }

    [Fact]
    public async Task Compare_delete_leaves_a_concurrent_foreign_replacement_intact()
    {
        await using var kit = await OpenAsync();
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copying);
        await PutAsync(kit, "k", "old");
        kit.Schedule.Hook = async (step, _) =>
        {
            if (step == SchedulePointStep.CompareDelete)
            {
                await PutAsync(kit, "k", "new");
            }
        };

        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(new Item("old"));
        var held = await new ForeignHash(kit).ReadMoveSnapshotAsync("k", Ct);
        held.Read.Value.Should().Be(new Item("new"));
        (await kit.Db.StringGetAsync(kit.N("k"))).ToString().Should().Be("old");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Reverse_publication_writes_a_hash_only_with_the_captured_fence(bool fenceMoves)
    {
        await using var kit = await OpenAsync(new KeyMoveOptions { MaxFenceRetries = 0 });
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copying, direction: "rev");
        await PutAsync(kit, "k", "previous");
        await kit.Db.StringSetAsync(kit.N("k"), "current");
        if (fenceMoves)
        {
            kit.Schedule.Hook = async (step, _) =>
            {
                if (step == SchedulePointStep.Publish)
                {
                    await kit.Db.StringSetAsync(kit.Names.ReverseFence(kit.L("k")), "replaced");
                }
            };
        }

        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(new Item("current"));
        (await kit.Db.KeyTypeAsync(kit.L("k"))).Should().Be(RedisType.Hash);
        var held = await new ForeignHash(kit).ReadMoveSnapshotAsync("k", Ct);
        held.Read.Value.Should().Be(new Item(fenceMoves ? "previous" : "current"));
        (await kit.ExistsAsync(kit.N("k"))).Should().Be(fenceMoves);
    }

    [Fact]
    public async Task Managed_source_and_reverse_mutations_use_the_hash_layout()
    {
        await using var kit = await OpenAsync();
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Preparing, nPop: 0);

        (await kit.Client.SetAsync("k", new Item("forward"), null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        var source = new ForeignHash(kit);
        (await source.ReadMoveSnapshotAsync("k", Ct)).Read.Value.Should().Be(new Item("forward"));
        await kit.SetStateAsync(KeyMoveStates.Copied, direction: "rev");

        (await kit.Client.SetAsync("k", new Item("reverse"), kit.Clock.GetUtcNow().AddMinutes(1), Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await source.ReadMoveSnapshotAsync("k", Ct)).Read.Value.Should().Be(new Item("reverse"));
        (await kit.Db.KeyTimeToLiveAsync(kit.L("k"))).Should().NotBeNull();
    }

    [Fact]
    public async Task Non_opted_in_move_retains_its_string_layout()
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copying);
        await kit.Db.StringSetAsync(kit.L("k"), "value");

        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(new Item("value"));
        (await kit.Db.StringGetAsync(kit.N("k"))).ToString().Should().Be("value");
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    [Fact]
    public async Task Scans_use_the_source_type_and_ownership_only_on_the_source_side()
    {
        await using var kit = await OpenAsync();
        var source = new ForeignHash(kit);
        var setup = ForeignSetup(kit, source);
        var space = setup.KeySpace;

        MoveScan.For(space, kit.Group, MoveSide.InPlace).Should().ContainSingle().Which.RedisType.Should().Be("hash");
        MoveScan.For(space, kit.Group, MoveSide.Standard).Should().ContainSingle().Which.RedisType.Should().Be("string");
        space.Inspect(kit.Group, MoveSide.InPlace, kit.L("owned"), KeyMoveKind.Hash).Owners.Should().Equal(kit.Cid);
        space.Inspect(kit.Group, MoveSide.InPlace, kit.L("reserved"), KeyMoveKind.Hash).Owners.Should().BeEmpty();
    }

    [Fact]
    public async Task Drain_counts_an_oversized_foreign_hash_as_droppable_by_payload_bytes()
    {
        var options = new KeyMoveOptions { MaxValueBytes = 80 };
        await using var kit = await OpenAsync(options);
        var setup = ForeignSetup(kit, new ForeignHash(kit));
        var codecs = new KeyMoveValueClasses();
        codecs.Add(kit.Cid, new KeyMoveBinding<Item>(ItemCodec.Instance, ItemCodec.Instance, kit.L, kit.N, false) { Options = options });
        var topology = new MultiplexerTopology(kit.Mux, string.Empty, true, kit.Mux.GetServers().Single().Version, 0);
        var store = new StateStore(kit.Db, kit.Names, kit.Scripts, new ControlSampler(kit.Db, kit.Names, topology), kit.Clock);
        var scanner = new MasterScanner(() => kit.Mux.GetServers(), topology, kit.Db.Database, "", kit.Clock, TimeSpan.Zero);
        var inventory = new KeyInventory(scanner, setup.KeySpace, store, kit.Db, "", kit.Clock, values: codecs);
        await kit.SetStateAsync(KeyMoveStates.Copying);
        await kit.Db.HashSetAsync(kit.Names.State(kit.Group),
        [
            new(StateFields.State, KeyMoveStates.Copying), new(StateFields.Direction, "fwd"), new(StateFields.Ep, kit.Ep),
            new(StateFields.Id, kit.Id), new(StateFields.Durable, "1"), new(StateFields.Caches, kit.Cid),
            new(StateFields.AllAck, kit.Id), new(StateFields.T3At, kit.Clock.GetUtcNow().ToUnixTimeMilliseconds()),
        ]);
        await PutAsync(kit, "large", new string('v', 150));

        var result = (await inventory.RunAsync(kit.Group, Ct))!;
        result.Droppable.Should().Be(1);
        result.Movable.Should().Be(0);
        var drain = new InventoryMoverStatus(inventory, kit.Clock, (_, _, _) => Task.FromResult(true));
        (await drain.DrainSettledAsync(kit.Group, (await store.ReadAsync(kit.Group, Ct))!, Ct))!.Passed.Should().BeTrue();
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    public async Task Managed_batch_get_or_add_applies_factory_policy_to_a_stale_row(bool staleReads, bool factoryFails)
    {
        await using var kit = await OpenAsync();
        var source = new ForeignHash(kit);
        await using var node = ManagedNode(kit, source, staleReads);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Preparing, nPop: 0);
        var now = kit.Clock.GetUtcNow();
        await PutAsync(kit, "k", "old", now.AddSeconds(-1), now.AddMinutes(2));
        KeyValuePair<CacheKey, int>[] keys = [new("k", 1)];
        var calls = 0;

        var result = await ((ICache<Item>)node.Cache).GetOrAddAsync(
            keys,
            (requested, _) =>
            {
                calls++;
                requested.Should().Equal(1);
                return factoryFails
                    ? Task.FromException<KeyValuePair<int, Item?>[]>(new InvalidOperationException("factory"))
                    : Task.FromResult<KeyValuePair<int, Item?>[]>([new(1, new Item("made"))]);
            },
            Ct);

        calls.Should().Be(1);
        result.Should().ContainSingle().Which.Value.Should().Be(new Item(factoryFails ? "old" : "made"));
    }

    [Fact]
    public async Task A_confirmed_move_write_settles_when_releasing_its_admission_throws()
    {
        ForeignHash? adapter = null;
        await using var kit = await OpenAsync(layout: active => adapter = new ForeignHash(active)
        {
            OnMoveWriteRelease = () => throw new InvalidOperationException("release failed"),
        });
        var source = adapter ?? throw new InvalidOperationException("The move layout was not created.");
        await using var node = ManagedNode(kit, source, bus: Bus);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Preparing, nPop: 0);
        await PutAsync(kit, "k", "previous");
        var published = Bus.Published;

        var result = await node.Cache.SetAsync("k", new Item("latest"), cancellationToken: Ct);

        result.Should().Be(WriteOutcome.Committed);
        Bus.Published.Should().Be(published + 1);
        (await source.GetAsync("k", Ct)).Value.Should().Be(new Item("latest"));
    }

    [Fact]
    public async Task A_move_write_that_applied_before_a_refused_readmission_settles_as_unknown()
    {
        var acquireThrows = false;
        ForeignHash? adapter = null;
        await using var kit = await OpenAsync(layout: active => adapter = new ForeignHash(active)
        {
            OnMoveWriteAdmission = () =>
            {
                if (acquireThrows)
                {
                    throw new InvalidOperationException("acquire failed");
                }
            },
        });
        var source = adapter ?? throw new InvalidOperationException("The move layout was not created.");
        await using var node = ManagedNode(kit, source, bus: Bus);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Preparing, direction: "rev");
        await PutAsync(kit, "k", "previous");
        kit.Schedule.Hook = async (step, _) =>
        {
            if (step == SchedulePointStep.SourceSet)
            {
                await kit.SetStateAsync(KeyMoveStates.Copying, direction: "rev");
                acquireThrows = true;
            }
        };
        var published = Bus.Published;

        var result = await node.Cache.SetAsync("k", new Item("latest"), cancellationToken: Ct);

        acquireThrows.Should().BeTrue();
        result.Should().Be(WriteOutcome.Unknown);
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse("the first step applied");
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        Bus.Published.Should().Be(published + 1);
        var settled = node.Cache.WhenPendingSettledAsync();
        settled.IsCompleted.Should().BeFalse();
        await node.Time.AdvanceUntilAsync(settled, TimeSpan.FromMinutes(5), Ct);
    }

    // The batch keeps the stage of its read for every key, so only a batch that crossed a stage asks for L again.
    [Theory]
    [InlineData(KeyMoveStates.Switching, true)]
    [InlineData(KeyMoveStates.Copying, false)]
    public async Task A_slow_batch_factory_never_hides_a_row_that_was_written_meanwhile(string read, bool crosses)
    {
        await using var kit = await OpenAsync();
        await using var node = ManagedNode(kit, new ForeignHash(kit));
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(read, nPop: 0);
        KeyValuePair<CacheKey, int>[] keys = [new("k", 1)];

        var result = await ((ICache<Item>)node.Cache).GetOrAddAsync(
            keys,
            async (_, _) =>
            {
                if (crosses)
                {
                    await PutAsync(kit, "k", "newer");
                    await kit.SetStateAsync(KeyMoveStates.Copying);
                }

                kit.Schedule.Reset();
                return [new(1, new Item("made"))];
            },
            Ct);

        result.Should().ContainSingle().Which.Value.Should().Be(new Item(crosses ? "newer" : "made"));
        kit.Schedule.Steps.Should().Equal(crosses ? [SchedulePointStep.ReadSource, SchedulePointStep.ReadDestinationOnMaster, SchedulePointStep.ReadSource] : [SchedulePointStep.Fill]);
        (await kit.ExistsAsync(kit.N("k"))).Should().Be(!crosses);
    }

    // The first row is written after its slice was read, and the stage moves on after the last check of the read.
    [Theory]
    [InlineData(KeyMoveStates.Preparing)]
    [InlineData(KeyMoveStates.Switching)]
    public async Task A_stage_that_moves_on_behind_the_read_of_a_batch_counts_as_crossed(string read)
    {
        await using var kit = await OpenAsync();
        await using var node = ManagedNode(kit, new ForeignHash(kit));
        var names = Enumerable.Range(0, KeyMoveClient<Item>.SourceBatchWidth + 1).Select(i => $"k{i}").ToArray();
        await kit.PrepareAsync(names);
        await kit.SetStateAsync(read, nPop: 0);
        kit.Schedule.Hook = async (step, nth) =>
        {
            if (step == SchedulePointStep.ReadSource && nth == names.Length)
            {
                await PutAsync(kit, "k0", "newer");
                await kit.MoveGateAsync();
                kit.Plane.RulesRead = () => kit.ApplyRules(KeyMoveStates.Copying);
            }
        };

        var result = await ((ICache<Item>)node.Cache).GetOrAddAsync(
            [.. names.Select((name, i) => KeyValuePair.Create(new CacheKey(name), i))],
            (states, _) => Task.FromResult<KeyValuePair<int, Item?>[]>([.. states.Select(state => KeyValuePair.Create<int, Item?>(state, new Item("made")))]),
            Ct);

        result.Single(pair => pair.Key == 0).Value.Should().Be(new Item("newer"));
        (await kit.ExistsAsync(kit.N("k0"))).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_fill_that_crossed_a_stage_loses_to_a_row_that_serves_nothing(bool unreadable)
    {
        await using var kit = await OpenAsync();
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copying);
        if (unreadable)
        {
            await kit.Db.HashSetAsync(kit.L("k"), "body", "unreadable");
        }
        else
        {
            await PutAsync(kit, "k", null);
        }

        (await kit.Client.FillAsync("k", new Item("made"), null, new FillBox<Item>(), Ct)).Outcome.Should().Be(WriteOutcome.NotSent);

        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    // The second load of a hit that expired keeps the stage of the first read.
    [Fact]
    public async Task A_batch_that_loads_an_expired_hit_again_does_not_ask_for_its_row()
    {
        await using var kit = await OpenAsync();
        await using var node = ManagedNode(kit, new ForeignHash(kit));
        await kit.PrepareAsync("expires", "missing");
        await kit.SetStateAsync(KeyMoveStates.Copying);
        var clock = (ManualTimeProvider)kit.Clock;
        await kit.Db.StringSetAsync(kit.N("expires"), FramedItemCache.Windowed("old", clock.GetUtcNow().AddSeconds(1), TimeSpan.FromMinutes(1)), TimeSpan.FromSeconds(61));
        KeyValuePair<CacheKey, int>[] keys = [new("expires", 1), new("missing", 2)];
        var calls = new List<int[]>();

        await ((ICache<Item>)node.Cache).GetOrAddAsync(
            keys,
            (states, _) =>
            {
                calls.Add(states);
                clock.Advance(TimeSpan.FromSeconds(1));
                kit.Schedule.Reset();
                return Task.FromResult<KeyValuePair<int, Item?>[]>([.. states.Select(state => KeyValuePair.Create<int, Item?>(state, new Item("made")))]);
            },
            Ct);

        calls.Select(states => string.Join(',', states)).Should().Equal("2", "1");
        kit.Schedule.Steps[0].Should().Be(SchedulePointStep.Fill);
    }

    [Fact]
    public async Task A_timed_set_that_commits_a_delete_cannot_authorize_an_older_batch_refill()
    {
        await using var kit = await OpenAsync();
        await using var node = ManagedNode(kit, new ForeignHash(kit));
        await kit.PrepareAsync("expires", "missing");
        await kit.SetStateAsync(KeyMoveStates.Preparing, nPop: 0);
        var clock = (ManualTimeProvider)kit.Clock;
        var deadline = clock.GetUtcNow().AddSeconds(1);
        await PutAsync(kit, "expires", "old", deadline, deadline.AddMinutes(1));
        var paused = new HeldAdapterCall();
        var waitingWrite = false;
        kit.Schedule.Hook = (step, _) =>
        {
            if (waitingWrite && step == SchedulePointStep.SourceSet)
            {
                waitingWrite = false;
                return paused.PauseAsync(Ct);
            }

            return Task.CompletedTask;
        };
        KeyValuePair<CacheKey, int>[] keys = [new("expires", 1), new("missing", 2)];
        var calls = new List<int[]>();
        await ((ICache<Item>)node.Cache).GetOrAddAsync(
            keys,
            async (states, token) =>
            {
                calls.Add(states);
                if (states.Contains(2))
                {
                    waitingWrite = true;
                    var holder = node.Cache.SetAsync("expires", new Item("lock holder"), cancellationToken: token).AsTask();
                    await paused.ReachedByAsync(holder);
                    var timed = node.Cache.SetAsync("expires", new Item("late value"), CacheExpiry.At(deadline), token).AsTask();
                    clock.Advance(TimeSpan.FromSeconds(1));
                    paused.Release.TrySetResult();
                    (await holder).Should().Be(WriteOutcome.Committed);
                    (await timed).Should().Be(WriteOutcome.Committed);
                }

                return [.. states.Select(state => KeyValuePair.Create<int, Item?>(state, new Item("factory")))];
            },
            Ct);

        calls.Select(states => string.Join(',', states)).Should().Equal("2", "1");
        kit.Schedule.Steps.Should().Contain(SchedulePointStep.SourceDelete);
        (await kit.ExistsAsync(kit.L("expires"))).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_held_source_clear_admission_blocks_a_managed_fill_or_create(bool fill)
    {
        var waiting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        ForeignHash? adapter = null;
        await using var kit = await OpenAsync(layout: active => adapter = new ForeignHash(active)
        {
            BeforeClear = _ => Task.CompletedTask,
            OnMoveWriteAdmission = () => waiting.TrySetResult(),
        });
        var source = adapter ?? throw new InvalidOperationException("The move layout was not created.");
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Preparing, nPop: 0);
        Task<bool> write;
        await using (await source.AcquireClearAsync(Ct))
        {
            write = CommitFillOrCreateAsync();
            (await Task.WhenAny(waiting.Task, write).WaitAsync(Ct)).Should().BeSameAs(waiting.Task);
            write.IsCompleted.Should().BeFalse();
            (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        }

        (await write).Should().BeTrue();
        (await source.GetAsync("k", Ct)).Value.Should().Be(new Item("latest"));

        async Task<bool> CommitFillOrCreateAsync() => fill
            ? (await kit.Client.FillAsync("k", new Item("latest"), null, null, Ct)).Outcome == WriteOutcome.Committed
            : (await ((IPathClient<Item>)kit.Client).TryCreateAsync("k", new Item("latest"), null, Ct)).Outcome == AddOutcome.Added;
    }

    [Fact]
    public async Task A_refused_move_fill_still_returns_the_generated_value()
    {
        await using var kit = await OpenAsync(layout: active => new ForeignHash(active) { RefuseMoveWrites = true });
        await using var node = ManagedNode(kit, new ForeignHash(kit));
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Preparing, nPop: 0);
        var generated = new Item("generated");

        var result = await node.Cache.GetOrAddAsync("k", _ => Task.FromResult<Item?>(generated), cancellationToken: Ct);

        result.Should().Be(generated);
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    [Fact]
    public async Task A_busy_source_fence_leaves_read_through_promotion_for_a_later_read()
    {
        ForeignHash? adapter = null;
        await using var kit = await OpenAsync(layout: active => adapter = new ForeignHash(active)
        {
            BeforeClear = _ => Task.CompletedTask,
        });
        var source = adapter ?? throw new InvalidOperationException("The move layout was not created.");
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copying);
        await PutAsync(kit, "k", "held");

        await using (await source.AcquireClearAsync(Ct))
        {
            var read = await kit.Client.ReadAsync("k", Ct);
            read.Value.Should().Be(new Item("held"));
            read.Uncached.Should().BeTrue();
            (await kit.ExistsAsync(kit.L("k"))).Should().BeTrue();
            (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        }

        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(new Item("held"));
        (await kit.ExistsAsync(kit.N("k"))).Should().BeTrue();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_null_or_timed_out_source_grant_leaves_a_managed_write_unsent(bool timeout)
    {
        ForeignHash? adapter = null;
        await using var kit = await OpenAsync(layout: active => adapter = new ForeignHash(active)
        {
            BeforeClear = _ => Task.CompletedTask,
            RefuseMoveWrites = !timeout,
        });
        var source = adapter ?? throw new InvalidOperationException("The move layout was not created.");
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Preparing, nPop: 0);

        await using var clear = await source.AcquireClearAsync(Ct);
        var write = kit.Client.SetAsync("k", new Item("latest"), null, Ct).AsTask();
        if (timeout)
        {
            var clock = (ManualTimeProvider)kit.Clock;
            var budget = await clock.NextTimerAsync(Ct);
            write.IsCompleted.Should().BeFalse();
            clock.Advance(budget);
        }

        await Assert.ThrowsAsync<CacheUnavailableException>(() => write);
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    [Theory(Timeout = 15000)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_synchronously_blocking_source_fence_is_cancelled_at_source_timeout(bool promotion)
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var unblocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var adapterReturned = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var kit = await OpenAsync(layout: active => new ForeignHash(active)
        {
            BeforeMoveWriteAdmission = token =>
            {
                using var registered = token.Register(() => cancelled.TrySetResult());
                entered.TrySetResult();
                unblocked.Task.GetAwaiter().GetResult();
                adapterReturned.TrySetResult();
                token.ThrowIfCancellationRequested();
            },
        });
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(promotion ? KeyMoveStates.Copying : KeyMoveStates.Preparing, nPop: 0);
        await PutAsync(kit, "k", "held");
        var operation = Task.Run(OperateAsync, cancellationToken);

        try
        {
            await entered.Task.WaitAsync(cancellationToken);
            var clock = (ManualTimeProvider)kit.Clock;
            var budget = await clock.NextTimerAsync(cancellationToken);
            budget.Should().Be(TimeSpan.FromSeconds(30));
            operation.IsCompleted.Should().BeFalse();
            clock.Advance(budget);

            await operation.WaitAsync(cancellationToken);
            await cancelled.Task.WaitAsync(cancellationToken);
            adapterReturned.Task.IsCompleted.Should().BeFalse();
            await kit.MoveGateAsync();
            kit.Gate.OlderUnits(kit.Group).Should().Be(0);
            (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        }
        finally
        {
            unblocked.TrySetResult();
            if (entered.Task.IsCompletedSuccessfully)
            {
                await adapterReturned.Task;
            }
        }

        async Task OperateAsync()
        {
            if (promotion)
            {
                var read = await kit.Client.ReadAsync("k", cancellationToken);
                read.Value.Should().Be(new Item("held"));
                read.Uncached.Should().BeTrue();
            }
            else
            {
                await Assert.ThrowsAsync<CacheUnavailableException>(() => kit.Client.SetAsync("k", new Item("late"), null, cancellationToken).AsTask());
            }
        }
    }

    [Fact]
    public async Task An_already_completed_move_write_grant_does_not_start_a_timeout_timer()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var grant = Task.FromResult(true);

        var waiting = SourceMoveWriteAdmission.WaitForGrantAsync(grant, clock, clock.After(TimeSpan.FromSeconds(30)), Ct);

        waiting.Should().BeSameAs(grant);
        (await waiting).Should().BeTrue();
        clock.HasTimers.Should().BeFalse();
    }

    [Fact]
    public async Task A_uncertain_move_holds_the_shared_fence_and_its_retry_waits_for_clear()
    {
        var retryWaiting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var observeRetry = false;
        var bound = TimeSpan.FromSeconds(45);
        ForeignHash? adapter = null;
        await using var kit = await OpenAsync(layout: active => adapter = new ForeignHash(active)
        {
            BeforeClear = _ => Task.CompletedTask,
            SettleWithin = bound,
            OnMoveWriteAdmission = () =>
            {
                if (observeRetry)
                {
                    retryWaiting.TrySetResult();
                }
            },
        });
        var source = adapter ?? throw new InvalidOperationException("The move layout was not created.");
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copying);
        await PutAsync(kit, "k", "previous");
        await kit.Db.StringSetAsync(kit.Names.ForwardFence(kit.N("k")), "before");
        kit.Schedule.Hook = (step, _) =>
        {
            if (step == SchedulePointStep.Bump)
            {
                kit.Connected = false;
            }

            return Task.CompletedTask;
        };
        var result = await kit.Client.SetAsync("k", new Item("latest"), null, Ct);
        result.Outcome.Should().Be(WriteOutcome.Unknown);
        kit.Client.Retries.IsPending("k").Should().BeTrue();

        var clock = (ManualTimeProvider)kit.Clock;
        var clear = source.AcquireClearAsync(Ct).AsTask();
        clock.Advance(bound - TimeSpan.FromSeconds(1));
        clear.IsCompleted.Should().BeFalse();
        clock.Advance(TimeSpan.FromSeconds(1));
        Task retry;
        await using (await clear.WaitAsync(Ct))
        {
            observeRetry = true;
            kit.Schedule.Hook = null;
            kit.Connected = true;
            retry = kit.Client.Retries.RunDueAsync(all: true);
            (await Task.WhenAny(retryWaiting.Task, retry).WaitAsync(Ct)).Should().BeSameAs(retryWaiting.Task);
            retry.IsCompleted.Should().BeFalse();
            (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        }

        await retry;
        kit.Client.Retries.IsPending("k").Should().BeFalse();
        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(new Item("latest"));
    }

    [Fact]
    public async Task A_managed_library_batch_write_uses_point_mutations()
    {
        await using var kit = await OpenAsync();
        var source = new ForeignHash(kit);
        await using var node = await BoundNodeAsync(kit, source);
        await kit.PrepareAsync("k");
        await PutAsync(kit, "k", "previous");
        var cache = (ICache<Item>)node.Cache;

        (await cache.SetAsync([new(new CacheKey("k"), new Item("latest"))], Ct)).Should().BeTrue();
        source.BatchWrites.Should().Be(0);
        await kit.SetStateAsync(KeyMoveStates.Copying);
        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(new Item("latest"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_idle_library_mutation_settles_before_the_move_copies_the_row(bool tryAdd)
    {
        await using var kit = await OpenAsync();
        var held = new HeldAdapterCall();
        var source = new ForeignHash(kit) { BeforePointWrite = held.PauseAsync, BeforeAdd = held.PauseAsync };
        await using var node = await BoundNodeAsync(kit, source);
        await kit.PrepareAsync("k");
        await PutAsync(kit, "k", "previous");
        var cache = (ICache<Item>)node.Cache;
        var latest = new Item("latest");
        var call = WriteOnceAsync(cache, tryAdd, latest);

        var admitted = await CopyAtTransitionAsync(kit, held, call);

        (await call).Should().Be(!tryAdd);
        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(tryAdd ? new Item("previous") : latest);
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        admitted.Should().BeTrue();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_uncertain_idle_write_holds_move_admission_until_it_can_no_longer_land(bool cancelled)
    {
        await using var kit = await OpenAsync();
        using var caller = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var bound = TimeSpan.FromSeconds(45);
        var source = new ForeignHash(kit)
        {
            SettleWithin = bound,
            PendingWrite = token =>
            {
                if (cancelled)
                {
                    caller.Cancel();
                    token.ThrowIfCancellationRequested();
                }

                return WriteResult.UnknownWithin(bound);
            },
        };
        await using var node = await BoundNodeAsync(kit, source);
        await kit.PrepareAsync("k");
        await PutAsync(kit, "k", "previous");
        var call = node.Cache.SetAsync("k", new Item("latest"), cancellationToken: caller.Token).AsTask();
        if (cancelled)
        {
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => call);
        }
        else
        {
            (await call).Should().Be(WriteOutcome.Unknown);
        }

        await kit.MoveGateAsync();
        kit.ApplyRules(KeyMoveStates.Preparing, nPop: 0);
        var retained = kit.Gate.OlderUnits(kit.Group);
        if (retained == 0)
        {
            kit.ApplyRules(KeyMoveStates.Copying);
            await kit.Client.ReadAsync("k", Ct);
        }

        var clock = (ManualTimeProvider)kit.Clock;
        clock.Advance(TimeSpan.FromSeconds(35));
        var stillPending = kit.Gate.OlderUnits(kit.Group);
        await PutAsync(kit, "k", "latest");
        await node.Time.AdvanceUntilAsync(node.Cache.WhenPendingSettledAsync(), bound, Ct);

        kit.ApplyRules(KeyMoveStates.Copying);
        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(new Item("latest"));
        retained.Should().Be(1);
        stillPending.Should().Be(1);
        kit.Gate.OlderUnits(kit.Group).Should().Be(0);
    }

    [Fact]
    public async Task Preparing_peer_writes_follow_the_idle_clear_scan_in_order()
    {
        await using var kit = await OpenAsync();
        var scan = new HeldAdapterCall();
        var source = new ForeignHash(kit)
        {
            BeforeClear = _ => Task.CompletedTask,
            ClearRows = async token =>
            {
                await kit.Db.KeyDeleteAsync(kit.L("b"));
                await scan.PauseAsync(token);
                return await kit.Db.KeyDeleteAsync(kit.L("a"));
            },
        };
        await using var node = await BoundNodeAsync(kit, source);
        await using var peer = await BoundNodeAsync(kit, source);
        await kit.PrepareAsync("a", "b");
        await PutAsync(kit, "a", "previous a");
        await PutAsync(kit, "b", "previous b");
        var clear = node.Cache.ClearAsync(Ct).AsTask();
        var cache = (ICache<Item>)peer.Cache;
        var b = new Item("latest b");
        var a = new Item("latest a");
        var acceptedB = false;
        var acceptedA = false;
        try
        {
            await scan.ReachedByAsync(clear);
            await kit.MoveGateAsync();
            SetPreparingRules(kit, allAcknowledged: false);
            acceptedB = await cache.SetAsync("b", b, Ct);
            acceptedA = await cache.SetAsync("a", a, Ct);
        }
        finally
        {
            scan.Release.TrySetResult();
        }

        await clear;
        kit.Gate.OlderUnits(kit.Group).Should().Be(0);
        SetPreparingRules(kit, allAcknowledged: true);
        if (!acceptedB)
        {
            (await cache.SetAsync("b", b, Ct)).Should().BeTrue();
        }

        if (!acceptedA)
        {
            (await cache.SetAsync("a", a, Ct)).Should().BeTrue();
        }

        (await source.GetAsync("b", Ct)).Value.Should().Be(b);
        (await source.GetAsync("a", Ct)).Value.Should().Be(a);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_batch_read_of_the_standard_layout_reads_with_a_transaction_once_the_server_refuses_scripts_and_asks_again_later(bool cluster)
    {
        var probe = new SnapshotScriptProbe { Failure = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM User reader has no permissions to run the 'eval' command") };
        await using var kit = await OpenAsync(cluster: cluster, interceptDb: db => probe.Over(db));
        string[] keys = ["hit", "plain", "miss", "typed"];
        await kit.PrepareAsync(keys);
        await kit.SetStateAsync(KeyMoveStates.Done);
        var now = kit.Clock.GetUtcNow();
        await kit.Db.StringSetAsync(kit.N("hit"), "current", TimeSpan.FromMinutes(5));
        await kit.Db.StringSetAsync(kit.N("plain"), "forever");
        await kit.Db.SetAddAsync(kit.N("typed"), "member");

        var first = await ReadBatchAsync(kit, keys);
        var asked = probe.Scripts;
        var second = await ReadBatchAsync(kit, keys);

        foreach (var read in new[] { first!, second! })
        {
            read.Select(r => r.Kind).Should().Equal(ReadOutcome.Found, ReadOutcome.Found, ReadOutcome.Absent, ReadOutcome.Unreadable);
            read[0].Value.Should().Be(new Item("current"));
            read[0].Expiration.Should().BeAfter(now.AddMinutes(4)).And.BeOnOrBefore(now.AddMinutes(5), "the life comes from the PTTL of the same transaction");
            read[1].Value.Should().Be(new Item("forever"));
            read[1].Expiration.Should().BeNull();
        }

        asked.Should().BeGreaterThan(0);
        probe.Scripts.Should().Be(asked, "the refused script is sent once per slot of the first batch and never again");
        ((ManualTimeProvider)kit.Clock).Advance(TimeSpan.FromMinutes(5));
        (await ReadBatchAsync(kit, keys))![0].Value.Should().Be(new Item("current"));
        probe.Scripts.Should().BeGreaterThan(asked, "the script is asked for again after the wait");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_batch_read_stays_unavailable_and_sends_no_transaction_when_the_script_fails_for_another_reason(bool timeout)
    {
        var probe = new SnapshotScriptProbe
        {
            Failure = timeout
                ? new TimeoutException("The script timed out.")
                : new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR Error running script (call to f_snapshot): @user_script:3: boom"),
        };
        await using var kit = await OpenAsync(interceptDb: db => probe.Over(db));
        await kit.PrepareAsync("hit");
        await kit.SetStateAsync(KeyMoveStates.Done);
        await kit.Db.StringSetAsync(kit.N("hit"), "current");

        var read = await ReadBatchAsync(kit, ["hit"]);

        read![0].Kind.Should().Be(ReadOutcome.Unavailable);
        probe.Transactions.Should().Be(0);
        probe.Scripts.Should().Be(1);
        _ = await ReadBatchAsync(kit, ["hit"]);
        probe.Scripts.Should().Be(2, "a failure that is not a refusal is not remembered, so the next read asks again at once");
        probe.Transactions.Should().Be(0);
    }

    [Fact]
    public async Task A_batch_read_sends_no_snapshot_script_when_the_database_does_not_use_scripts()
    {
        var probe = new SnapshotScriptProbe();
        await using var kit = await OpenAsync(useScripts: false, interceptDb: db => probe.Over(db));
        await kit.PrepareAsync("hit");
        await kit.SetStateAsync(KeyMoveStates.Done);
        await kit.Db.StringSetAsync(kit.N("hit"), "current");

        var read = await ReadBatchAsync(kit, ["hit"]);

        read![0].Value.Should().Be(new Item("current"));
        probe.Scripts.Should().Be(0);
        probe.Transactions.Should().BeGreaterThan(0);
    }

    [Fact]
    public async Task A_clear_lease_outlasts_its_advert_and_still_blocks_acknowledged_preparing_writes()
    {
        await using var kit = await OpenAsync();
        var scan = new HeldAdapterCall();
        var writerWaiting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var source = new ForeignHash(kit)
        {
            BeforeClear = _ => Task.CompletedTask,
            OnMoveWriteAdmission = () => writerWaiting.TrySetResult(),
            ClearRows = async token =>
            {
                await kit.Db.KeyDeleteAsync(kit.L("b"));
                await scan.PauseAsync(token);
                return await kit.Db.KeyDeleteAsync(kit.L("a"));
            },
        };
        await using var node = await BoundNodeAsync(kit, source);
        await using var peer = await BoundNodeAsync(kit, source);
        await kit.PrepareAsync("a", "b");
        await PutAsync(kit, "a", "old a");
        await PutAsync(kit, "b", "old b");
        var clear = node.Cache.ClearAsync(Ct).AsTask();
        var cache = (ICache<Item>)peer.Cache;
        var clock = (ManualTimeProvider)kit.Clock;
        var advertisedAt = clock.GetUtcNow();
        Task<(bool B, bool A)> writes;
        try
        {
            await scan.ReachedByAsync(clear);
            await kit.MoveGateAsync();
            var freshFor = new StageDriverOptions().AdvertFresh;
            clock.Advance(freshFor + TimeSpan.FromSeconds(1));
            var state = new StateRecord(KeyMoveStates.Preparing, "fwd", kit.Ep, kit.Id, true, 0, "", null, kit.Cid, "", "", "", "", "");
            NodeAdvert[] adverts =
            [
                new("clearing", clock.GetUtcNow() - advertisedAt, [NodeAdvert.Identity(kit.Group, null)]),
                new("peer", TimeSpan.Zero, [NodeAdvert.Identity(kit.Group, new AckedIdentity(kit.Ep, kit.Id, state.State, state.Direction))]),
            ];
            var fresh = adverts.Where(advert => advert.Age <= freshFor).ToArray();
            fresh.Should().ContainSingle().Which.Node.Should().Be("peer");
            SetPreparingRules(kit, fresh.All(advert => advert.Acknowledges(kit.Group, state)));

            writes = WritePeerBatchInOrderAsync(cache);
            var first = await Task.WhenAny(writes, writerWaiting.Task).WaitAsync(Ct);
            first.Should().BeSameAs(writerWaiting.Task);
            writes.IsCompleted.Should().BeFalse();
            (await kit.ExistsAsync(kit.L("b"))).Should().BeFalse();
        }
        finally
        {
            scan.Release.TrySetResult();
        }

        await clear;
        (await writes).Should().Be((true, true));
        (await source.GetAsync("b", Ct)).Value.Should().Be(new Item("new b"));
        (await source.GetAsync("a", Ct)).Value.Should().Be(new Item("new a"));
    }

    [Fact]
    public async Task The_idle_source_timeout_bounds_a_hung_call_and_keeps_its_write_pending()
    {
        await using var kit = await OpenAsync();
        var held = new HeldAdapterCall();
        var timeout = TimeSpan.FromSeconds(5);
        var settle = TimeSpan.FromSeconds(45);
        var source = new ForeignHash(kit) { BeforePointWrite = _ => held.PauseAsync(CancellationToken.None), SettleWithin = settle };
        await using var node = await BoundNodeAsync(kit, source, sourceTimeout: timeout, pendingWindow: settle);
        var write = node.Cache.SetAsync("k", new Item("latest"), cancellationToken: Ct).AsTask();
        await held.ReachedByAsync(write);
        try
        {
            await node.Time.WaitForTimerWhileRunningAsync(timeout, write, Ct);
            ((ManualTimeProvider)kit.Clock).Advance(timeout);
            (await write).Should().Be(WriteOutcome.Unknown, "the caller did not cancel: the write that timed out is answered as not confirmed");
            await kit.MoveGateAsync();
            kit.Gate.OlderUnits(kit.Group).Should().Be(1);
        }
        finally
        {
            held.Release.TrySetResult();
        }

        await node.Time.AdvanceUntilAsync(node.Cache.WhenPendingSettledAsync(), settle, Ct);
        kit.Gate.OlderUnits(kit.Group).Should().Be(0);
    }

    [Theory]
    [InlineData("startup")]
    [InlineData("preparing-before-ack")]
    [InlineData("stale-off")]
    public async Task Healthy_source_reads_follow_the_read_rule_before_writes_open(string phase)
    {
        await using var kit = await OpenAsync();
        if (phase != "startup")
        {
            await kit.SetStateAsync(KeyMoveStates.Off);
        }

        var rules = kit.Plane.Rules;
        kit.Plane.Rules = phase switch
        {
            "startup" => new GroupRules(true, ReadRule.UnionStandardFirst, WriteRule.FailClosed, null, null, false, true, []),
            "preparing-before-ack" => rules with { Acting = new ActedState(KeyMoveStates.Preparing, "fwd", kit.Ep + 1, "next", 0, false) },
            _ => rules with { Writes = WriteRule.FailClosed },
        };
        var source = new ForeignHash(kit);
        await using var node = await BoundNodeAsync(kit, source);
        await PutAsync(kit, "k", "previous");
        var cache = (ICache<Item>)node.Cache;

        (await node.Cache.TryGetAsync("k", Ct)).Should().Be(new Item("previous"));
        (await cache.GetAsync([new CacheKey("k")], Ct)).Should().ContainSingle().Which.Value.Should().Be(new Item("previous"));
        (await cache.ContainsAsync("k", Ct)).Should().BeTrue();
    }

    [Fact]
    public async Task An_idle_library_batch_fetch_cannot_miss_a_row_copied_by_the_move()
    {
        await using var kit = await OpenAsync();
        var held = new HeldAdapterCall();
        var source = new ForeignHash(kit) { BeforeBatchRead = held.PauseAsync };
        await using var node = await BoundNodeAsync(kit, source);
        await kit.PrepareAsync("k");
        await PutAsync(kit, "k", "previous");
        var cache = (ICache<Item>)node.Cache;
        KeyValuePair<CacheKey, int>[] keys = [new("k", 1)];
        var calls = 0;
        var fetch = cache.GetOrAddAsync(
            keys,
            (_, _) =>
            {
                calls++;
                return Task.FromResult<KeyValuePair<int, Item?>[]>([new(1, new Item("factory"))]);
            },
            Ct).AsTask();

        var admitted = await CopyAtTransitionAsync(kit, held, fetch);

        (await fetch).Should().ContainSingle().Which.Value.Should().Be(new Item("previous"));
        calls.Should().Be(0);
        admitted.Should().BeTrue();
    }

    [Fact]
    public async Task A_stale_fill_observed_during_reverse_cannot_recreate_a_peer_delete_after_off()
    {
        await using var kit = await OpenAsync();
        var source = new ForeignHash(kit);
        await using var node = await BoundNodeAsync(kit, source, allowStale: true);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copied, direction: "rev");
        var now = kit.Clock.GetUtcNow();
        await PutAsync(kit, "k", "previous", now, now.AddMinutes(1));
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource<Item?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var fill = node.Cache.GetOrAddAsync(
            "k",
            token =>
            {
                entered.SetResult();
                return release.Task.WaitAsync(token);
            },
            cancellationToken: Ct).AsTask();
        await entered.Task.WaitAsync(Ct);

        await kit.SetStateAsync(KeyMoveStates.Off);
        await kit.Db.KeyDeleteAsync(kit.L("k"));
        release.SetResult(new Item("factory"));
        await fill;

        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    [Fact]
    public async Task A_timed_set_that_expires_at_the_first_send_reports_refusal_and_preserves_storage()
    {
        await using var kit = await OpenAsync();
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Preparing, nPop: 0);
        await PutAsync(kit, "k", "previous");
        var clock = (ManualTimeProvider)kit.Clock;
        var life = TimeSpan.FromSeconds(1);
        var deadline = clock.GetUtcNow() + life;
        kit.Schedule.Hook = (step, _) =>
        {
            if (step == SchedulePointStep.SourceSet)
            {
                clock.Advance(life);
            }

            return Task.CompletedTask;
        };

        var result = await kit.Client.SetAsync("k", new Item("latest"), deadline, Ct);

        (await new ForeignHash(kit).GetAsync("k", Ct)).Value.Should().Be(new Item("previous"));
        result.Outcome.Should().Be(WriteOutcome.NotSent);
    }

    [Fact]
    public async Task A_timed_set_in_returning_that_expires_before_its_first_step_reports_refusal_and_preserves_storage()
    {
        await using var kit = await OpenAsync();
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Preparing, direction: "rev");
        await PutAsync(kit, "k", "previous");
        var clock = (ManualTimeProvider)kit.Clock;
        var life = TimeSpan.FromSeconds(1);
        var deadline = clock.GetUtcNow() + life;
        kit.Schedule.Hook = (step, _) =>
        {
            if (step == SchedulePointStep.Bump)
            {
                clock.Advance(life);
            }

            return Task.CompletedTask;
        };

        var result = await kit.Client.SetAsync("k", new Item("latest"), deadline, Ct);

        result.Outcome.Should().Be(WriteOutcome.NotSent);
        (await new ForeignHash(kit).GetAsync("k", Ct)).Value.Should().Be(new Item("previous"));
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    [Fact]
    public async Task A_timed_set_that_expires_after_its_first_step_reports_uncertainty()
    {
        await using var kit = await OpenAsync();
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copying);
        await PutAsync(kit, "k", "source");
        await kit.Db.StringSetAsync(kit.N("k"), "previous");
        var clock = (ManualTimeProvider)kit.Clock;
        var life = TimeSpan.FromSeconds(1);
        var deadline = clock.GetUtcNow() + life;
        kit.Schedule.Hook = (step, _) =>
        {
            if (step == SchedulePointStep.Bump)
            {
                clock.Advance(life);
            }

            return Task.CompletedTask;
        };

        var result = await kit.Client.SetAsync("k", new Item("latest"), deadline, Ct);

        result.Outcome.Should().Be(WriteOutcome.Unknown);
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.Db.StringGetAsync(kit.N("k"))).ToString().Should().Be("previous");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_checked_fill_requires_the_observed_row_and_fence(bool deleteRow)
    {
        await using var kit = await OpenAsync();
        var source = new ForeignHash(kit);
        await using var node = ManagedNode(kit, source);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Preparing, nPop: 0);
        var now = kit.Clock.GetUtcNow();
        await PutAsync(kit, "k", "previous", now, now.AddMinutes(1));
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var complete = new TaskCompletionSource<Item?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var fill = node.Cache.GetOrAddAsync(
            "k",
            token =>
            {
                entered.SetResult();
                return complete.Task.WaitAsync(token);
            },
            cancellationToken: Ct).AsTask();
        await entered.Task.WaitAsync(Ct);
        if (deleteRow)
        {
            await kit.Db.KeyDeleteAsync(kit.L("k"));
        }
        else
        {
            await kit.Db.StringSetAsync(kit.Names.ReverseFence(kit.L("k")), "peer");
        }

        complete.SetResult(new Item("factory"));
        await fill;
        var held = await source.GetAsync("k", Ct);
        held.Kind.Should().Be(deleteRow ? ReadOutcome.Absent : ReadOutcome.Found);
        held.Value.Should().Be(deleteRow ? null : new Item("previous"));
        if (!deleteRow)
        {
            (await kit.Db.StringGetAsync(kit.Names.ReverseFence(kit.L("k")))).ToString().Should().Be("peer");
        }

        var replanned = new Item("next factory");
        (await node.Cache.GetOrAddAsync("k", _ => Task.FromResult<Item?>(replanned), cancellationToken: Ct)).Should().Be(replanned);
        (await source.GetAsync("k", Ct)).Value.Should().Be(replanned);
    }

    [Fact]
    public async Task An_active_move_refuses_source_clear_before_acquiring_a_lease()
    {
        await using var kit = await OpenAsync();
        var source = new ForeignHash(kit) { BeforeClear = _ => throw new InvalidOperationException("unexpected lease") };
        await using var node = ManagedNode(kit, source);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copying);
        await PutAsync(kit, "k", "existing");

        await Assert.ThrowsAsync<NotSupportedException>(() => node.Cache.ClearAsync(Ct).AsTask());

        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(new Item("existing"));
    }

    [Fact]
    public async Task An_idle_managed_clear_holds_move_admission_through_the_scan()
    {
        await using var kit = await OpenAsync();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var source = new ForeignHash(kit)
        {
            BeforeClear = async token =>
            {
                entered.SetResult();
                await release.Task.WaitAsync(token);
            },
        };
        await using var node = ManagedNode(kit, source);
        await kit.PrepareAsync("k");
        await PutAsync(kit, "k", "existing");
        var clear = node.Cache.ClearAsync(Ct).AsTask();
        try
        {
            await Task.WhenAny(clear, entered.Task);
            entered.Task.IsCompletedSuccessfully.Should().BeTrue();
            await kit.MoveGateAsync();
            kit.Gate.OlderUnits(kit.Group).Should().Be(1);
        }
        finally
        {
            release.TrySetResult();
        }

        await clear;
        kit.Gate.OlderUnits(kit.Group).Should().Be(0);
        kit.ApplyRules(KeyMoveStates.Copying);
        (await kit.Client.ReadAsync("k", Ct)).Kind.Should().Be(ReadOutcome.Absent);
    }

    [Fact]
    public async Task An_idle_move_without_the_shared_fence_attestation_refuses_source_clear_before_acquiring_a_lease()
    {
        await using var kit = await OpenAsync();
        var source = new ForeignHash(kit) { BeforeClear = _ => throw new InvalidOperationException("unexpected lease") };
        await using var node = ManagedNode(kit, source, attested: false);
        await kit.PrepareAsync("k");
        await PutAsync(kit, "k", "existing");

        (await Assert.ThrowsAsync<NotSupportedException>(() => node.Cache.ClearAsync(Ct).AsTask())).Message.Should().Contain("AttestSharedSourceFence");

        (await source.GetAsync("k", Ct)).Kind.Should().Be(ReadOutcome.Found);
        kit.Gate.OlderUnits(kit.Group).Should().Be(0, "the refusal enters no idle source operation");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_cache_registered_through_UseKeyMove_clears_its_source_only_after_the_shared_fence_attestation(bool attest)
    {
        await using var kit = await OpenAsync();
        var source = new ForeignHash(kit) { BeforeClear = _ => Task.CompletedTask };
        var builder = ForeignBuilder(kit, source, attest);
        await using var node = await BoundNodeAsync(kit, source, buildCache: core => (RoutedCache<Item>)builder.Registrations.Single()(core).Cache);
        await kit.PrepareAsync("k");
        await PutAsync(kit, "k", "existing");

        if (attest)
        {
            await node.Cache.ClearAsync(Ct);
            (await source.GetAsync("k", Ct)).Kind.Should().Be(ReadOutcome.Absent);
        }
        else
        {
            (await Assert.ThrowsAsync<NotSupportedException>(() => node.Cache.ClearAsync(Ct).AsTask())).Message.Should().Contain("AttestSharedSourceFence");
            (await source.GetAsync("k", Ct)).Kind.Should().Be(ReadOutcome.Found);
        }
    }

    [Fact]
    public async Task A_clearable_foreign_source_without_a_move_registration_clears()
    {
        await using var kit = await OpenAsync();
        var source = new ForeignHash(kit) { BeforeClear = _ => Task.CompletedTask };
        await using var node = TestNode.Create(Bus, (ManualTimeProvider)kit.Clock, [], kit.Cid, sourceAdapter: source);
        await PutAsync(kit, "k", "existing");

        await node.Cache.ClearAsync(Ct);

        (await source.GetAsync("k", Ct)).Kind.Should().Be(ReadOutcome.Absent);
    }

    [Fact]
    public async Task Managed_writes_and_creates_pass_the_requested_expiration_to_the_layout()
    {
        await using var kit = await OpenAsync();
        await kit.PrepareAsync("set", "fill", "create", "reverse");
        await kit.SetStateAsync(KeyMoveStates.Preparing, nPop: 0);
        var expires = kit.Clock.GetUtcNow().AddMinutes(1).AddTicks(123);
        var path = (IPathClient<Item>)kit.Client;
        (await kit.Client.SetAsync("set", new Item("set"), expires, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await kit.Client.FillAsync("fill", new Item("fill"), expires, new FillBox<Item>(), Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await path.TryCreateAsync("create", new Item("create"), expires, Ct)).Outcome.Should().Be(AddOutcome.Added);
        await kit.SetStateAsync(KeyMoveStates.Copying, direction: "rev");
        (await path.TryCreateAsync("reverse", new Item("reverse"), expires, Ct)).Outcome.Should().Be(AddOutcome.Added);

        var source = new ForeignHash(kit);
        foreach (var key in new[] { "set", "fill", "create", "reverse" })
        {
            var envelope = await source.ReadEnvelopeAsync(key);
            envelope.Should().Be((expires, expires));
            (await kit.Db.KeyTimeToLiveAsync(kit.L(key)))!.Value.Should().BeLessThanOrEqualTo(TimeSpan.FromMinutes(1) + TimeSpan.FromMilliseconds(1));
        }
    }

    [Fact]
    public async Task Both_move_directions_retain_a_subsecond_window_and_its_original_absolute_bounds()
    {
        await using var kit = await OpenAsync();
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copying);
        var fresh = kit.Clock.GetUtcNow().AddMinutes(1).AddTicks(17);
        var physical = fresh.AddMilliseconds(250).AddTicks(19);
        await PutAsync(kit, "k", "exact", fresh, physical);

        (await kit.Client.ReadAsync("k", Ct)).Expiration.Should().Be(fresh);
        var frameBytes = (byte[]?)await kit.Db.StringGetAsync(kit.N("k"));
        EntryFrame.TryRead(frameBytes!, out var frame).Should().BeTrue();
        frame.Expiration.Should().Be(fresh);
        frame.PhysicalUntil.Should().Be(physical);
        frame.Window.Should().Be(physical - fresh);

        await kit.SetStateAsync(KeyMoveStates.Copying, direction: "rev");
        var reverse = (await kit.Client.ReadAsync("k", Ct)).Expiration;
        reverse.Should().BeAfter(kit.Clock.GetUtcNow()).And.BeOnOrBefore(fresh, "the reverse read counts the server's TTL, which runs on real time");
        (await new ForeignHash(kit).ReadEnvelopeAsync("k")).Should().Be((fresh, physical));
    }

    // The delete of N needs the row, so N stays when another node removed the row first, and the read keeps what it found there.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_reverse_read_keeps_its_stale_value_when_the_row_it_moved_is_gone_before_the_delete_of_N(bool gone)
    {
        await using var kit = await OpenAsync();
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copying, direction: "rev");
        await kit.Db.StringSetAsync(kit.N("k"), FramedItemCache.Windowed("current", kit.Clock.GetUtcNow().AddSeconds(-1), TimeSpan.FromHours(1)), TimeSpan.FromMinutes(59));
        kit.Schedule.Hook = (step, _) => gone && step == SchedulePointStep.CompareDelete ? kit.Db.KeyDeleteAsync(kit.L("k")) : Task.CompletedTask;

        var read = await kit.Client.ReadAsync("k", Ct);

        read.Stale.Should().NotBeNull();
        read.Stale!.Value.Should().Be(new Item("current"));
        (await kit.ExistsAsync(kit.N("k"))).Should().Be(gone);
        (await kit.ExistsAsync(kit.L("k"))).Should().Be(!gone);
    }

    [Fact]
    public async Task Closing_the_frame_gate_before_publish_copies_only_the_fresh_life()
    {
        var standard = new FramedItemCache();
        await using var kit = await OpenAsync(standard: standard);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copying);
        var freshLife = TimeSpan.FromMinutes(1);
        var fresh = kit.Clock.GetUtcNow() + freshLife;
        await PutAsync(kit, "k", "plain", fresh, fresh.AddMinutes(2));
        kit.Schedule.Hook = (step, _) =>
        {
            if (step == SchedulePointStep.Publish)
            {
                standard.WritesPreciseFrames = false;
            }

            return Task.CompletedTask;
        };

        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(new Item("plain"));
        (await kit.Db.StringGetAsync(kit.N("k"))).ToString().Should().Be("plain");
        (await kit.Db.KeyTimeToLiveAsync(kit.N("k")))!.Value.Should().BeLessThanOrEqualTo(freshLife);
    }

    [Theory]
    [InlineData(KeyMoveStates.Preparing, "fwd", false)]
    [InlineData(KeyMoveStates.Copying, "fwd", false)]
    [InlineData(KeyMoveStates.Copied, "fwd", true)]
    [InlineData(KeyMoveStates.Done, "fwd", true)]
    [InlineData(KeyMoveStates.Copying, "rev", true)]
    [InlineData(KeyMoveStates.Copied, "rev", false)]
    public async Task A_factory_replaces_the_observed_stale_row_in_each_write_mode(string stage, string direction, bool seedStandard)
    {
        await using var kit = await OpenAsync();
        var source = new ForeignHash(kit);
        await using var node = ManagedNode(kit, source);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(stage, nPop: 0, direction: direction);
        var now = kit.Clock.GetUtcNow();
        if (seedStandard)
        {
            await kit.Db.StringSetAsync(kit.N("k"), FramedItemCache.Windowed("old", now.AddSeconds(-1), TimeSpan.FromMinutes(1)), TimeSpan.FromSeconds(59));
        }
        else
        {
            await PutAsync(kit, "k", "old", now.AddSeconds(-1), now.AddMinutes(1));
        }

        var fresh = new Item("new");
        (await node.Cache.GetOrAddAsync("k", _ => Task.FromResult<Item?>(fresh), cancellationToken: Ct)).Should().Be(fresh);
        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(fresh);
        (await node.Cache.GetOrAddAsync("k", _ => throw new InvalidOperationException("the replacement is readable"), cancellationToken: Ct)).Should().Be(fresh);
    }

    [Theory]
    [InlineData(false, KeyMoveStates.Off, KeyMoveStates.Off, true)]
    [InlineData(true, KeyMoveStates.Off, KeyMoveStates.Off, true)]
    [InlineData(false, KeyMoveStates.Off, KeyMoveStates.Done, false)]
    [InlineData(true, KeyMoveStates.Off, KeyMoveStates.Done, false)]
    [InlineData(false, KeyMoveStates.Preparing, KeyMoveStates.Off, false)]
    [InlineData(true, KeyMoveStates.Preparing, KeyMoveStates.Off, false)]
    public async Task A_stale_row_of_a_finished_move_is_replaced_only_under_an_instance_move_that_has_not_started(bool tryAdd, string recordStage, string recordPrevious, bool replaced)
    {
        await using var kit = await OpenAsync();
        await using var node = ManagedNode(kit, new ForeignHash(kit));
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Done, swept: true);
        var now = kit.Clock.GetUtcNow();
        await kit.Db.StringSetAsync(kit.N("k"), FramedItemCache.Windowed("old", now.AddSeconds(-1), TimeSpan.FromMinutes(1)), TimeSpan.FromSeconds(59));
        var before = await kit.GetAsync(kit.N("k"));
        await kit.Db.HashSetAsync(
            kit.Names.ControlFor(kit.Group, kit.N("k")),
            [new HashEntry(StateFields.Id, "im1"), new HashEntry(StateFields.State, recordStage), new HashEntry(StateFields.RecordPreviousState, recordPrevious)]);

        if (tryAdd)
        {
            await kit.Client.TryAddAsync("k", new Item("new"), null, Ct);
        }
        else
        {
            (await node.Cache.GetOrAddAsync("k", _ => Task.FromResult<Item?>(new Item("new")), cancellationToken: Ct)).Should().Be(new Item("new"));
        }

        ((await kit.GetAsync(kit.N("k"))) == before).Should().Be(!replaced);
        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(replaced ? new Item("new") : null);
    }

    [Fact]
    public async Task A_stale_source_factory_replaces_the_row_when_precise_frames_are_disabled()
    {
        var standard = new FramedItemCache { WritesPreciseFrames = false };
        await using var kit = await OpenAsync(standard: standard);
        var source = new ForeignHash(kit);
        await using var node = ManagedNode(kit, source);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copying);
        var now = kit.Clock.GetUtcNow();
        await PutAsync(kit, "k", "old", now, now.AddMinutes(1));
        var made = new Item("latest");

        (await node.Cache.GetOrAddAsync("k", _ => Task.FromResult<Item?>(made), cancellationToken: Ct)).Should().Be(made);
        (await source.GetAsync("k", Ct)).Value.Should().Be(made);
        (await node.Cache.GetOrAddAsync("k", _ => throw new InvalidOperationException("the replacement is readable"), cancellationToken: Ct)).Should().Be(made);
    }

    [Fact]
    public async Task The_checked_factory_fill_leaves_a_concurrent_storage_replacement_intact()
    {
        await using var kit = await OpenAsync();
        var source = new ForeignHash(kit);
        await using var node = ManagedNode(kit, source);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Preparing, nPop: 0);
        var now = kit.Clock.GetUtcNow();
        await PutAsync(kit, "k", "old", now, now.AddMinutes(1));
        var result = await node.Cache.GetOrAddAsync(
            "k",
            async _ =>
            {
                await PutAsync(kit, "k", "racer");
                return new Item("factory");
            },
            cancellationToken: Ct);

        result.Should().Be(new Item("racer"));
        (await source.ReadMoveSnapshotAsync("k", Ct)).Read.Value.Should().Be(new Item("racer"));
    }

    [Fact]
    public async Task Library_binding_uses_the_source_batch_and_preserves_a_cached_null_before_the_move()
    {
        await using var kit = await OpenAsync();
        var source = new ForeignHash(kit);
        await using var node = await BoundNodeAsync(kit, source);
        node.Cache.Library.Should().BeOfType<KeyMoveClient<Item>>();
        node.Cache.CacheNullValues.Should().BeTrue();
        await PutAsync(kit, "null", null);
        await PutAsync(kit, "value", "value");
        var cache = (ICache<Item>)node.Cache;
        var got = await cache.GetAsync(["null", "value"], Ct);
        got.Select(pair => pair.Value).Should().Equal(null, new Item("value"));
        source.BatchReads.Should().Be(1);
        (await node.Cache.GetOrAddAsync(
            "null",
            _ => throw new InvalidOperationException("the source stored a cached null"),
            cancellationToken: Ct)).Should().BeNull();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Managed_batches_limit_reads_and_fills_to_sixteen_at_once(bool fill)
    {
        await using var kit = await OpenAsync();
        await using var node = ManagedNode(kit, new ForeignHash(kit));
        const int window = 16;
        var keys = Enumerable.Range(0, 2 * window + 1).Select(i => new KeyValuePair<CacheKey, int>($"key{i}", i)).ToArray();
        await kit.PrepareAsync([.. Enumerable.Range(0, keys.Length).Select(i => $"key{i}")]);
        await kit.SetStateAsync(KeyMoveStates.Preparing, nPop: 0);
        var started = 0;
        var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var bounded = fill ? SchedulePointStep.SourceSet : SchedulePointStep.ReadSource;
        kit.Schedule.Hook = async (step, _) =>
        {
            if (step == bounded)
            {
                if (Interlocked.Increment(ref started) == window)
                {
                    ready.SetResult();
                }

                await release.Task.WaitAsync(Ct);
            }
        };
        var cache = (ICache<Item>)node.Cache;
        var load = cache.GetOrAddAsync(keys, (missing, _) => Task.FromResult(Array.ConvertAll(missing, i => KeyValuePair.Create<int, Item?>(i, fill ? new Item($"value{i}") : null))), Ct).AsTask();
        try
        {
            await Task.WhenAny(load, ready.Task).WaitAsync(Ct);
            Volatile.Read(ref started).Should().Be(window);
        }
        finally
        {
            release.TrySetResult();
        }

        (await load).Should().HaveCount(keys.Length);
        started.Should().Be(keys.Length);
    }

    [Fact]
    public async Task Managed_batch_get_drops_a_hit_that_expires_before_the_next_slice_finishes()
    {
        await using var kit = await OpenAsync();
        await using var node = ManagedNode(kit, new ForeignHash(kit));
        var width = KeyMoveClient<Item>.SourceBatchWidth;
        var names = Enumerable.Range(0, width + 1).Select(i => $"key{i}").ToArray();
        await kit.PrepareAsync(names);
        await kit.SetStateAsync(KeyMoveStates.Preparing, nPop: 0);
        var lifetime = TimeSpan.FromSeconds(1);
        var deadline = kit.Clock.GetUtcNow() + lifetime;
        await PutAsync(kit, names[0], "expired", deadline, deadline);
        await PutAsync(kit, names[^1], "live");
        var started = 0;
        kit.Schedule.Hook = (step, _) =>
        {
            if (step == SchedulePointStep.ReadSource && Interlocked.Increment(ref started) == names.Length)
            {
                ((ManualTimeProvider)kit.Clock).Advance(lifetime);
            }

            return Task.CompletedTask;
        };

        var cache = (ICache<Item>)node.Cache;
        var result = await cache.GetAsync(Array.ConvertAll(names, name => new CacheKey(name)), Ct);

        result[0].Value.Should().BeNull();
        result[^1].Value.Should().Be(new Item("live"));
    }

    [Fact]
    public async Task Routed_batch_get_or_add_runs_the_factory_for_a_stale_library_reply_without_a_source_batch()
    {
        await using var kit = await OpenAsync();
        await using var node = TestNode.Create(
            Bus,
            (ManualTimeProvider)kit.Clock,
            [],
            kit.Cid,
            group: kit.Group,
            library: kit.Client,
            sourcePolicy: new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeAllowStaleReads = true });
        await kit.PrepareAsync("key");
        await kit.SetStateAsync(KeyMoveStates.Preparing, nPop: 0);
        var now = kit.Clock.GetUtcNow();
        await PutAsync(kit, "key", "old", now.AddSeconds(-1), now.AddMinutes(2));
        (await node.Cache.TryGetAsync("key", Ct)).Should().Be(new Item("old"));
        var cache = (ICache<Item>)node.Cache;
        var calls = 0;

        var result = await cache.GetOrAddAsync(
            new KeyValuePair<CacheKey, int>[] { new("key", 1) },
            (keys, _) =>
            {
                calls++;
                keys.Should().Equal(1);
                return Task.FromResult<KeyValuePair<int, Item?>[]>([new(1, new Item("generated"))]);
            },
            Ct);

        calls.Should().Be(1);
        result.Should().ContainSingle().Which.Value.Should().Be(new Item("generated"));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public async Task A_promotion_that_expires_before_publication_obeys_stale_read_policy(bool staleReads, bool physicallyExpires)
    {
        var standard = new FramedItemCache { WritesPreciseFrames = false };
        await using var kit = await OpenAsync(standard: standard);
        await using var node = ManagedNode(kit, new ForeignHash(kit), staleReads: staleReads);
        await kit.PrepareAsync("key");
        await kit.SetStateAsync(KeyMoveStates.Copying);
        var lifetime = TimeSpan.FromSeconds(1);
        var fresh = kit.Clock.GetUtcNow() + lifetime;
        var physical = physicallyExpires ? fresh : fresh.AddMinutes(1);
        await PutAsync(kit, "key", "old", fresh, physical);
        kit.Schedule.Hook = (step, _) =>
        {
            if (step == SchedulePointStep.Publish)
            {
                ((ManualTimeProvider)kit.Clock).Advance(lifetime);
            }

            return Task.CompletedTask;
        };

        var result = await node.Cache.TryGetAsync("key", Ct);

        result.Should().Be(staleReads && !physicallyExpires ? new Item("old") : null);
        (await kit.ExistsAsync(kit.N("key"))).Should().BeFalse();
        (await kit.ExistsAsync(kit.L("key"))).Should().BeTrue();
    }

    [Fact]
    public async Task A_publication_rejected_by_the_server_deadline_does_not_serve_the_source_as_fresh()
    {
        var publishing = false;
        var rejected = 0;
        await using var kit = await OpenAsync(interceptDb: db => InterceptingProxy.Wrap(db, (method, arguments) =>
        {
            if (publishing && method.Name == nameof(IDatabase.ScriptEvaluateAsync) && arguments is [string, RedisKey[], RedisValue[] { Length: 10 }, ..])
            {
                rejected++;
                return Task.FromResult(RedisResult.Create((RedisValue)MoveScripts.PastDeadline));
            }

            return InterceptingProxy.Proceed;
        }));
        await using var node = ManagedNode(kit, new ForeignHash(kit));
        await kit.PrepareAsync("key");
        await kit.SetStateAsync(KeyMoveStates.Copying);
        var fresh = kit.Clock.GetUtcNow().AddSeconds(1);
        await PutAsync(kit, "key", "old", fresh, fresh.AddMinutes(1));
        kit.Schedule.Hook = (step, _) =>
        {
            publishing |= step == SchedulePointStep.Publish;
            return Task.CompletedTask;
        };

        (await node.Cache.TryGetAsync("key", Ct)).Should().BeNull();
        rejected.Should().Be(1);
        (await kit.ExistsAsync(kit.N("key"))).Should().BeFalse();
        (await kit.ExistsAsync(kit.L("key"))).Should().BeTrue();
    }

    [Fact]
    public async Task A_batch_cannot_pair_old_standard_bytes_with_the_replacement_ttl()
    {
        ManualTimeProvider? clock = null;
        var probes = 0;
        await using var kit = await OpenAsync(interceptDb: db => InterceptingProxy.Wrap(db, (method, arguments) =>
            method.Name == nameof(IDatabase.ScriptEvaluateAsync) && arguments[0] is string script && arguments[1] is RedisKey[] keys
                ? ReplaceAfterSnapshotAsync(db, script, keys)
                : InterceptingProxy.Proceed));
        clock = (ManualTimeProvider)kit.Clock;
        await using var node = ManagedNode(kit, new ForeignHash(kit));
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Done);
        await kit.Db.StringSetAsync(kit.N("k"), "previous", TimeSpan.FromSeconds(30));
        var cache = (ICache<Item>)node.Cache;

        (await cache.GetAsync([new CacheKey("k")], Ct)).Should().ContainSingle().Which.Value.Should().BeNull();
        (await node.Cache.TryGetAsync("k", Ct)).Should().Be(new Item("replacement"));
        probes.Should().Be(1);

        async Task<RedisResult> ReplaceAfterSnapshotAsync(IDatabase db, string script, RedisKey[] keys)
        {
            var snapshot = await db.ScriptEvaluateAsync(script, keys, flags: CommandFlags.DemandMaster);
            Interlocked.Increment(ref probes);
            await db.StringSetAsync(keys.Single(), "replacement", TimeSpan.FromMinutes(5));
            clock!.Advance(TimeSpan.FromMinutes(1));
            return snapshot;
        }
    }

    [Fact]
    public async Task Copying_batches_the_final_primary_recheck_of_initial_and_late_source_misses()
    {
        await using var kit = await OpenAsync();
        await using var node = ManagedNode(kit, new ForeignHash(kit));
        await kit.PrepareAsync("a", "b", "late");
        await kit.SetStateAsync(KeyMoveStates.Copying);
        await PutAsync(kit, "late", "previous");
        var probes = 0;
        kit.Schedule.Hook = async (step, _) =>
        {
            switch (step)
            {
                case SchedulePointStep.ReadDestinationOnMaster:
                    Interlocked.Increment(ref probes);
                    break;
                case SchedulePointStep.ProbeSource:
                    await kit.Db.StringSetAsync(kit.N("a"), "a");
                    await kit.Db.StringSetAsync(kit.N("b"), "b");
                    break;
                case SchedulePointStep.ReadSource:
                    await kit.Db.KeyDeleteAsync(kit.L("late"));
                    await kit.Db.StringSetAsync(kit.N("late"), "late");
                    break;
            }
        };

        var rows = await ((ICache<Item>)node.Cache).GetAsync(["a", "b", "late"], Ct);

        rows.Select(pair => pair.Value).Should().Equal(new Item("a"), new Item("b"), new Item("late"));
        probes.Should().Be(2);
    }

    [Fact]
    public async Task A_managed_batch_confirms_standard_stale_rows_in_one_primary_probe()
    {
        await using var kit = await OpenAsync();
        await using var node = ManagedNode(kit, new ForeignHash(kit), staleReads: true);
        await kit.PrepareAsync("first", "second");
        await kit.SetStateAsync(KeyMoveStates.Done);
        var now = kit.Clock.GetUtcNow();
        await kit.Db.StringSetAsync(kit.N("first"), FramedItemCache.Windowed("one", now.AddSeconds(-1), TimeSpan.FromMinutes(1)), TimeSpan.FromSeconds(59));
        await kit.Db.StringSetAsync(kit.N("second"), FramedItemCache.Windowed("two", now.AddSeconds(-1), TimeSpan.FromMinutes(1)), TimeSpan.FromSeconds(59));
        KeyValuePair<CacheKey, int>[] keys = [new("first", 1), new("second", 2)];
        var cache = (ICache<Item>)node.Cache;
        var probes = 0;

        var held = await cache.GetOrAddAsync(
            keys,
            (_, _) =>
            {
                kit.Schedule.Hook = (step, _) =>
                {
                    if (step == SchedulePointStep.ReadDestinationOnMaster)
                    {
                        Interlocked.Increment(ref probes);
                    }

                    return Task.CompletedTask;
                };
                throw new InvalidOperationException("factory");
            },
            Ct);

        held.Select(pair => pair.Value).Should().Equal(new Item("one"), new Item("two"));
        probes.Should().Be(1);
    }

    [Fact]
    public async Task An_idle_library_batch_confirms_stale_rows_in_one_adapter_call()
    {
        await using var kit = await OpenAsync();
        var source = new ForeignHash(kit);
        await using var node = await BoundNodeAsync(kit, source, allowStale: true);
        var now = kit.Clock.GetUtcNow();
        await PutAsync(kit, "first", "one", now, now.AddMinutes(1));
        await PutAsync(kit, "second", "two", now, now.AddMinutes(1));
        var cache = (ICache<Item>)node.Cache;
        KeyValuePair<CacheKey, int>[] keys = [new("first", 1), new("second", 2)];

        var held = await cache.GetOrAddAsync(keys, (_, _) => throw new InvalidOperationException("factory"), Ct);

        held.Select(pair => pair.Value).Should().Equal(new Item("one"), new Item("two"));
        source.BatchReads.Should().Be(2);
    }

    [Fact]
    public async Task Consecutive_get_or_add_calls_keep_a_promoted_null_and_a_null_fill_winner()
    {
        await using var kit = await OpenAsync();
        await using var node = await BoundNodeAsync(kit, new ForeignHash(kit));
        await kit.PrepareAsync("null", "race");
        await PutAsync(kit, "null", null);
        await kit.SetStateAsync(KeyMoveStates.Copying);

        for (var i = 0; i < 2; i++)
        {
            (await node.Cache.GetOrAddAsync("null", _ => throw new InvalidOperationException("the null is cached"), cancellationToken: Ct)).Should().BeNull();
        }

        (await ((ICache<Item>)node.Cache).ContainsAsync("null", Ct)).Should().BeTrue();
        (await ((ICache<Item>)node.Cache).ContainsAsync("missing", Ct)).Should().BeFalse();
        (await kit.Db.KeyExistsAsync(kit.N("null"))).Should().BeTrue();
        (await kit.Db.KeyExistsAsync(kit.L("null"))).Should().BeFalse();
        var winner = await node.Cache.GetOrAddAsync(
            "race",
            async _ =>
            {
                await kit.Db.StringSetAsync(kit.N("race"), RedisValue.EmptyString);
                return new Item("generated");
            },
            cancellationToken: Ct);
        winner.Should().BeNull();
    }

    [Theory]
    [InlineData(KeyMoveStates.Preparing, false)]
    [InlineData(KeyMoveStates.Copied, true)]
    public async Task Managed_try_add_checks_and_replaces_a_physically_present_expired_row(string stage, bool standard)
    {
        await using var kit = await OpenAsync();
        await using var node = await BoundNodeAsync(kit, new ForeignHash(kit), allowStale: true);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(stage, nPop: 0);
        var now = kit.Clock.GetUtcNow();
        if (standard)
        {
            await kit.Db.StringSetAsync(kit.N("k"), FramedItemCache.Windowed("old", now.AddSeconds(-1), TimeSpan.FromMinutes(1)), TimeSpan.FromSeconds(59));
        }
        else
        {
            await PutAsync(kit, "k", "old", now, now.AddMinutes(1));
        }

        var cache = (ICache<Item>)node.Cache;
        (await cache.TryAddAsync("k", new Item("created"), Ct)).Should().BeTrue();
        (await cache.TryAddAsync("k", new Item("racer"), Ct)).Should().BeFalse();
        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(new Item("created"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Reverse_preparing_try_add_checks_a_stale_source_before_creating_on_standard(bool conflict)
    {
        await using var kit = await OpenAsync();
        var source = new ForeignHash(kit);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Preparing, direction: "rev");
        var now = kit.Clock.GetUtcNow();
        await PutAsync(kit, "k", "old", now, now.AddMinutes(1));
        if (conflict)
        {
            kit.Schedule.Hook = async (step, _) =>
            {
                if (step == SchedulePointStep.Fill)
                {
                    await PutAsync(kit, "k", "peer");
                }
            };
        }

        var result = await ((IPathClient<Item>)kit.Client).TryCreateAsync("k", new Item("created"), null, Ct);

        result.Outcome.Should().Be(conflict ? AddOutcome.Exists : AddOutcome.Added);
        (await kit.ExistsAsync(kit.N("k"))).Should().Be(!conflict);
        (await source.GetAsync("k", Ct)).Value.Should().Be(conflict ? new Item("peer") : null);
        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(new Item(conflict ? "peer" : "created"));
    }

    [Theory]
    [InlineData(false, false, true)]
    [InlineData(true, false, true)]
    [InlineData(true, true, true)]
    [InlineData(true, false, false)]
    [InlineData(true, true, false)]
    public async Task Reverse_try_add_on_different_cluster_slots_requires_an_absent_source(bool sourceExists, bool arrivesAtFill, bool servable)
    {
        await using var kit = await OpenAsync(cluster: true);
        // The source tag is fixed. The two standard tags differ and therefore offer a cross-slot key.
        const string first = "a{layout}";
        var key = kit.Names.SlotOf(kit.L(first)) != kit.Names.SlotOf(kit.N(first)) ? first : "b{layout}";
        kit.Names.SlotOf(kit.L(key)).Should().NotBe(kit.Names.SlotOf(kit.N(key)));
        await kit.PrepareAsync(key);
        await kit.SetStateAsync(KeyMoveStates.Preparing, direction: "rev");
        using var metrics = new MeterCollector(kit.Cid);
        var now = kit.Clock.GetUtcNow();
        var fresh = servable ? now.AddMinutes(1) : now;
        if (arrivesAtFill)
        {
            kit.Schedule.Hook = (step, _) => step == SchedulePointStep.Fill
                ? PutAsync(kit, key, "old", fresh, now.AddMinutes(2))
                : Task.CompletedTask;
        }
        else if (sourceExists)
        {
            await PutAsync(kit, key, "old", fresh, now.AddMinutes(2));
        }

        var result = await ((IPathClient<Item>)kit.Client).TryCreateAsync(key, new Item("created"), null, Ct);

        var expected = AddOutcome.Added;
        if (sourceExists)
        {
            expected = servable ? AddOutcome.Exists : AddOutcome.NotSent;
        }

        result.Outcome.Should().Be(expected, "a peer row in the source slot answers the same before and after the create");
        (await kit.ExistsAsync(kit.L(key))).Should().Be(sourceExists);
        (await kit.ExistsAsync(kit.N(key))).Should().Be(!sourceExists);
        metrics.Count(RouterTelemetry.KeyMoveReverseCreateCrossSlot).Should().Be(sourceExists && (arrivesAtFill || !servable) ? 1 : 0, "a servable row there before the add is answered by its read, before the slots are checked");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Reverse_try_add_on_different_cluster_slots_undoes_its_create_only_while_its_fence_is_its_own(bool peerReplacesStandard)
    {
        KeyMoveKit? opened = null;
        var peerWrote = 0;
        var replaced = 0;
        const string first = "a{layout}";
        const string peerStandard = "peer standard";
        string key = first;
        await using var kit = await OpenAsync(
            cluster: true,
            interceptDb: db => InterceptingProxy.Wrap(db, (method, args) =>
            {
                if (method.Name != nameof(IDatabase.ScriptEvaluateAsync) || args is not [string script, RedisKey[] keys, RedisValue[] values, CommandFlags flags])
                {
                    return InterceptingProxy.Proceed;
                }

                if (keys.Length == 2 && script.Contains("EXISTS', KEYS[1]) == 1 then return 2 end", StringComparison.Ordinal) && Interlocked.Exchange(ref peerWrote, 1) == 0)
                {
                    return Task.Run(async () =>
                    {
                        var checkedAbsent = await db.ScriptEvaluateAsync(script, keys, values, flags);
                        var now = opened!.Clock.GetUtcNow();
                        await PutAsync(opened, key, "peer", now.AddMinutes(1), now.AddMinutes(2));
                        return checkedAbsent;
                    });
                }

                if (peerReplacesStandard && keys.Length == 2 && script.Contains("DEL', KEYS[2])", StringComparison.Ordinal) && Interlocked.Exchange(ref replaced, 1) == 0)
                {
                    return Task.Run(async () =>
                    {
                        await db.StringSetAsync(keys[0], "peer nonce");
                        await db.StringSetAsync(keys[1], peerStandard);
                        return await db.ScriptEvaluateAsync(script, keys, values, flags);
                    });
                }

                return InterceptingProxy.Proceed;
            }));
        opened = kit;
        key = kit.Names.SlotOf(kit.L(first)) != kit.Names.SlotOf(kit.N(first)) ? first : "b{layout}";
        await kit.PrepareAsync(key);
        await kit.SetStateAsync(KeyMoveStates.Preparing, direction: "rev");
        using var metrics = new MeterCollector(kit.Cid);

        var result = await ((IPathClient<Item>)kit.Client).TryCreateAsync(key, new Item("created"), null, Ct);

        result.Outcome.Should().Be(AddOutcome.Exists);
        (await kit.ExistsAsync(kit.L(key))).Should().BeTrue();
        if (peerReplacesStandard)
        {
            (await kit.GetAsync(kit.N(key))).Should().Be(peerStandard, "a standard row a peer replaced has another fence and stays");
        }
        else
        {
            (await kit.Client.ReadAsync(key, Ct)).Value.Should().Be(new Item("peer"));
            (await kit.ExistsAsync(kit.N(key))).Should().BeFalse("the create is undone while it still holds its own value");
        }

        metrics.Count(RouterTelemetry.KeyMoveReverseCreateCrossSlot).Should().Be(1);
    }

    [Theory]
    [InlineData("none", 1L, true, false)]
    [InlineData("peer", 2L, false, true)]
    [InlineData("other identity", -1L, false, false)]
    public async Task The_cross_slot_confirm_keeps_the_create_only_when_the_in_place_row_is_absent_and_the_stage_is_the_same(string source, long expected, bool kept, bool counted)
    {
        await using var kit = await OpenAsync();
        const string key = "k";
        await kit.PrepareAsync(key);
        await kit.SetStateAsync(KeyMoveStates.Preparing, direction: "rev");
        var (inPlace, standard, create) = await PlaceCreateAsync(kit, key);
        if (source == "peer")
        {
            await kit.Db.StringSetAsync(inPlace.Data, "peer");
        }

        using var metrics = new MeterCollector(kit.Cid);

        var status = await kit.Client.ConfirmCrossSlotCreateAsync(kit.SideData, inPlace, standard, source == "other identity" ? "other" : kit.Id, create);

        status.Should().Be(expected);
        (await kit.ExistsAsync(kit.N(key))).Should().Be(kept);
        metrics.Count(RouterTelemetry.KeyMoveReverseCreateCrossSlot).Should().Be(counted ? 1 : 0);
    }

    [Fact]
    public async Task The_cross_slot_confirm_undoes_the_create_when_the_gate_of_the_cache_is_closed()
    {
        await using var kit = await OpenAsync();
        const string key = "k";
        await kit.PrepareAsync(key);
        await kit.SetStateAsync(KeyMoveStates.Preparing, direction: "rev");
        var (inPlace, standard, create) = await PlaceCreateAsync(kit, key);
        await kit.Db.HashSetAsync(inPlace.Control, $"c:{kit.Cid}", "CLOSED");

        var status = await kit.Client.ConfirmCrossSlotCreateAsync(kit.SideData, inPlace, standard, kit.Id, create);

        status.Should().Be(-2);
        (await kit.ExistsAsync(kit.N(key))).Should().BeFalse();
    }

    [Fact]
    public async Task The_cross_slot_confirm_leaves_a_standard_row_whose_fence_a_peer_replaced()
    {
        await using var kit = await OpenAsync();
        const string key = "k";
        await kit.PrepareAsync(key);
        await kit.SetStateAsync(KeyMoveStates.Preparing, direction: "rev");
        var (inPlace, standard, create) = await PlaceCreateAsync(kit, key);
        await kit.Db.StringSetAsync(inPlace.Data, "peer");
        await kit.Db.StringSetAsync(standard.Data, "peer standard");
        await kit.Db.StringSetAsync(standard.Fence, "peer nonce");

        var status = await kit.Client.ConfirmCrossSlotCreateAsync(kit.SideData, inPlace, standard, kit.Id, create);

        status.Should().Be(2);
        (await kit.GetAsync(kit.N(key))).Should().Be("peer standard");
    }

    [Fact]
    public async Task The_cross_slot_confirm_leaves_a_standard_row_of_identical_bytes_under_the_fence_of_a_peer()
    {
        await using var kit = await OpenAsync();
        const string key = "k";
        await kit.PrepareAsync(key);
        await kit.SetStateAsync(KeyMoveStates.Preparing, direction: "rev");
        var (inPlace, standard, create) = await PlaceCreateAsync(kit, key);
        await kit.Db.StringSetAsync(inPlace.Data, "peer");
        await kit.Db.StringSetAsync(standard.Fence, "peer nonce");

        var status = await kit.Client.ConfirmCrossSlotCreateAsync(kit.SideData, inPlace, standard, kit.Id, create);

        status.Should().Be(2);
        (await kit.GetAsync(kit.N(key))).Should().Be("created", "a peer add or fill replaced the fence, so the row is the peer's even with the same bytes");
    }

    [Fact]
    public async Task The_cross_slot_confirm_leaves_a_standard_row_a_peer_set_wrote_under_the_fence_of_the_create()
    {
        await using var kit = await OpenAsync();
        const string key = "k";
        await kit.PrepareAsync(key);
        await kit.SetStateAsync(KeyMoveStates.Preparing, direction: "rev");
        var (inPlace, standard, create) = await PlaceCreateAsync(kit, key);
        await kit.Db.StringSetAsync(inPlace.Data, "peer");
        var set = await kit.SideData.Scripts.SourceSetAsync(standard.Data, standard.Control, kit.Id, "peer set", MoveScripts.NoExpiry, onlyIfAbsent: false);

        var status = await kit.Client.ConfirmCrossSlotCreateAsync(kit.SideData, inPlace, standard, kit.Id, create);

        set.Should().Be(MoveScripts.Published, "the set of the first reverse stage writes the row and leaves the fence of the create");
        (await kit.Db.StringGetAsync(standard.Fence)).ToString().Should().Be(create.Nonce);
        status.Should().Be(2);
        (await kit.GetAsync(kit.N(key))).Should().Be("peer set");
    }

    [Fact]
    public async Task The_cross_slot_confirm_throws_and_counts_when_the_undo_of_the_create_fails()
    {
        var fail = false;
        await using var kit = await OpenAsync(interceptDb: db => InterceptingProxy.Wrap(db, (method, args) =>
            Volatile.Read(ref fail) && method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args is [string script, RedisKey[] { Length: 2 }, ..] && script.Contains("DEL', KEYS[2])", StringComparison.Ordinal)
                ? Task.FromException<RedisResult>(new TimeoutException("The undo timed out."))
                : InterceptingProxy.Proceed));
        const string key = "k";
        await kit.PrepareAsync(key);
        await kit.SetStateAsync(KeyMoveStates.Preparing, direction: "rev");
        var (inPlace, standard, create) = await PlaceCreateAsync(kit, key);
        await kit.Db.StringSetAsync(inPlace.Data, "peer");
        Volatile.Write(ref fail, true);
        using var metrics = new MeterCollector(kit.Cid);

        var act = async () => await kit.Client.ConfirmCrossSlotCreateAsync(kit.Plane.Data!, inPlace, standard, kit.Id, create);

        await act.Should().ThrowAsync<TimeoutException>();
        metrics.Count(RouterTelemetry.KeyMoveReverseCreateUndoFailed).Should().Be(1);
        (await kit.ExistsAsync(kit.N(key))).Should().BeTrue("the undo did not run, so the create is still there and the add must not say it is not");
    }

    [Fact]
    public async Task Reverse_try_add_on_different_cluster_slots_reports_unknown_when_the_undo_of_its_create_fails()
    {
        KeyMoveKit? opened = null;
        var peerWrote = 0;
        const string first = "a{layout}";
        string key = first;
        await using var kit = await OpenAsync(
            cluster: true,
            interceptDb: db => InterceptingProxy.Wrap(db, (method, args) =>
            {
                if (method.Name != nameof(IDatabase.ScriptEvaluateAsync) || args is not [string script, RedisKey[] keys, RedisValue[] values, CommandFlags flags])
                {
                    return InterceptingProxy.Proceed;
                }

                if (keys.Length == 2 && script.Contains("DEL', KEYS[2])", StringComparison.Ordinal))
                {
                    return Task.FromException<RedisResult>(new TimeoutException("The undo timed out."));
                }

                if (keys.Length == 2 && script.Contains("EXISTS', KEYS[1]) == 1 then return 2 end", StringComparison.Ordinal) && Interlocked.Exchange(ref peerWrote, 1) == 0)
                {
                    return Task.Run(async () =>
                    {
                        var checkedAbsent = await db.ScriptEvaluateAsync(script, keys, values, flags);
                        var now = opened!.Clock.GetUtcNow();
                        await PutAsync(opened, key, "peer", now.AddMinutes(1), now.AddMinutes(2));
                        return checkedAbsent;
                    });
                }

                return InterceptingProxy.Proceed;
            }));
        opened = kit;
        key = kit.Names.SlotOf(kit.L(first)) != kit.Names.SlotOf(kit.N(first)) ? first : "b{layout}";
        await kit.PrepareAsync(key);
        await kit.SetStateAsync(KeyMoveStates.Preparing, direction: "rev");
        using var metrics = new MeterCollector(kit.Cid);

        var result = await ((IPathClient<Item>)kit.Client).TryCreateAsync(key, new Item("created"), null, Ct);

        result.Outcome.Should().Be(AddOutcome.Unknown);
        metrics.Count(RouterTelemetry.KeyMoveReverseCreateUndoFailed).Should().Be(1);
    }

    [Fact]
    public async Task The_cross_slot_confirm_undoes_the_create_before_it_rethrows_a_failed_check()
    {
        var fail = false;
        await using var kit = await OpenAsync(interceptDb: db => InterceptingProxy.Wrap(db, (method, args) =>
            Volatile.Read(ref fail) && method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args is [string script, RedisKey[] { Length: 2 }, ..] && script.Contains("EXISTS', KEYS[1]) == 1 then return 2 end", StringComparison.Ordinal)
                ? Task.FromException<RedisResult>(new TimeoutException("The check timed out."))
                : InterceptingProxy.Proceed));
        const string key = "k";
        await kit.PrepareAsync(key);
        await kit.SetStateAsync(KeyMoveStates.Preparing, direction: "rev");
        var (inPlace, standard, create) = await PlaceCreateAsync(kit, key);
        Volatile.Write(ref fail, true);

        var act = async () => await kit.Client.ConfirmCrossSlotCreateAsync(kit.Plane.Data!, inPlace, standard, kit.Id, create);

        await act.Should().ThrowAsync<TimeoutException>();
        (await kit.ExistsAsync(kit.N(key))).Should().BeFalse("a create that could not be confirmed is not left behind");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Reverse_try_add_replaces_a_nonservable_source_row_with_a_comparison_token(bool unreadable)
    {
        await using var kit = await OpenAsync(cluster: true, colocate: true);
        const string key = "k";
        await kit.PrepareAsync(key);
        await kit.SetStateAsync(KeyMoveStates.Preparing, direction: "rev");
        if (unreadable)
        {
            await kit.Db.HashSetAsync(kit.L(key), "body", "unreadable");
        }
        else
        {
            var past = kit.Clock.GetUtcNow().AddSeconds(-1);
            await PutAsync(kit, key, "old", past, past);
        }

        var before = await kit.Client.ReadAsync(key, Ct);
        before.Kind.Should().Be(unreadable ? ReadOutcome.Unreadable : ReadOutcome.Absent);
        before.Stale.Should().BeNull();
        (await kit.ExistsAsync(kit.L(key))).Should().BeTrue();

        var result = await ((IPathClient<Item>)kit.Client).TryCreateAsync(key, new Item("created"), null, Ct);

        result.Outcome.Should().Be(AddOutcome.Added);
        (await kit.ExistsAsync(kit.L(key))).Should().BeFalse();
        (await kit.Client.ReadAsync(key, Ct)).Value.Should().Be(new Item("created"));
    }

    [Fact]
    public async Task Reverse_try_add_retires_a_stale_row_in_the_same_cluster_slot()
    {
        await using var kit = await OpenAsync(cluster: true, colocate: true);
        const string key = "k";
        kit.Names.SlotOf(kit.N(key)).Should().Be(kit.Names.SlotOf(kit.L(key)));
        await kit.PrepareAsync(key);
        await kit.SetStateAsync(KeyMoveStates.Preparing, direction: "rev");
        var now = kit.Clock.GetUtcNow();
        await PutAsync(kit, key, "old", now, now.AddMinutes(1));

        var result = await ((IPathClient<Item>)kit.Client).TryCreateAsync(key, new Item("created"), null, Ct);

        result.Outcome.Should().Be(AddOutcome.Added);
        (await kit.ExistsAsync(kit.L(key))).Should().BeFalse();
        (await kit.Client.ReadAsync(key, Ct)).Value.Should().Be(new Item("created"));
    }

    [Fact]
    public async Task Reverse_try_add_keeps_a_peer_replacement_authoritative_at_standard_create()
    {
        var replaced = false;
        KeyMoveKit? active = null;
        await using var kit = await OpenAsync(interceptDb: db => InterceptingProxy.Wrap(db, (method, args) =>
            active is { } current && method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args is [string script, RedisKey[] keys, RedisValue[] values, ..] &&
            script.Contains("matches_move(", StringComparison.Ordinal) && values.Length >= 7 && !replaced
                ? ReplaceAtCreateAsync(current, db, script, keys, values)
                : InterceptingProxy.Proceed));
        active = kit;
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Preparing, direction: "rev");
        var now = kit.Clock.GetUtcNow();
        await PutAsync(kit, "k", "old", now, now.AddMinutes(1));

        var result = await ((IPathClient<Item>)kit.Client).TryCreateAsync("k", new Item("created"), null, Ct);

        replaced.Should().BeTrue();
        result.Outcome.Should().Be(AddOutcome.Exists);
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(new Item("peer"));

        async Task<RedisResult> ReplaceAtCreateAsync(KeyMoveKit current, IDatabase db, string script, RedisKey[] keys, RedisValue[] values)
        {
            replaced = true;
            if (values[0] == "check")
            {
                var checkedRow = await db.ScriptEvaluateAsync(script, keys, values, CommandFlags.DemandMaster);
                await PutAsync(current, "k", "peer");
                return checkedRow;
            }

            await PutAsync(current, "k", "peer");
            return await db.ScriptEvaluateAsync(script, keys, values, CommandFlags.DemandMaster);
        }
    }

    [Fact]
    public async Task Reverse_try_add_retires_the_source_before_a_stage_change_can_leave_it_to_resurface()
    {
        var sourceRetired = false;
        var advanced = false;
        KeyMoveKit? active = null;
        await using var kit = await OpenAsync(interceptDb: db => InterceptingProxy.Wrap(db, (method, args) =>
            method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args is [string script, RedisKey[] keys, RedisValue[] values, ..] &&
            active is { } current && keys.Any(key => key == (RedisKey)current.N("k")) && values.Length >= 6 && (script.Contains("matches_move(", StringComparison.Ordinal) || script.Contains("redis.call('EXISTS', KEYS[2]) == 1 then return 2 end", StringComparison.Ordinal)) && !advanced
                ? AdvanceAfterCreateAsync(current, db, script, keys, values)
                : InterceptingProxy.Proceed));
        active = kit;
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Preparing, direction: "rev");
        var now = kit.Clock.GetUtcNow();
        await PutAsync(kit, "k", "old", now, now.AddMinutes(1));
        var expires = now.AddSeconds(1);

        var result = await ((IPathClient<Item>)kit.Client).TryCreateAsync("k", new Item("created"), expires, Ct);

        advanced.Should().BeTrue();
        result.Outcome.Should().Be(AddOutcome.Added);
        ((ManualTimeProvider)kit.Clock).Advance(TimeSpan.FromSeconds(1));
        await kit.Db.KeyExpireAsync(kit.N("k"), TimeSpan.Zero);
        sourceRetired.Should().BeTrue();
        (await kit.Client.ReadAsync("k", Ct)).Stale.Should().BeNull();

        async Task<RedisResult> AdvanceAfterCreateAsync(KeyMoveKit current, IDatabase db, string script, RedisKey[] keys, RedisValue[] values)
        {
            var reply = await db.ScriptEvaluateAsync(script, keys, values, CommandFlags.DemandMaster);
            if ((long)reply == MoveScripts.Published)
            {
                sourceRetired = !await current.ExistsAsync(current.L("k"));
                advanced = true;
                await current.SetStateAsync(KeyMoveStates.Copying, direction: "rev");
            }

            return reply;
        }
    }

    [Fact]
    public async Task An_idle_library_try_add_uses_the_adapter_when_move_scripting_is_disabled()
    {
        await using var kit = await OpenAsync(useScripts: false);
        var source = new ForeignHash(kit);
        await using var node = await BoundNodeAsync(kit, source);
        var cache = (ICache<Item>)node.Cache;

        (await cache.TryAddAsync("k", new Item("first"), Ct)).Should().BeTrue();
        (await cache.TryAddAsync("k", new Item("second"), Ct)).Should().BeFalse();
        (await source.GetAsync("k", Ct)).Value.Should().Be(new Item("first"));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Payload_size_and_not_the_comparison_token_controls_moving(bool oversized)
    {
        await using var kit = await OpenAsync(new KeyMoveOptions { MaxValueBytes = 80 });
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copying);
        await PutAsync(kit, "k", oversized ? new string('v', 150) : "small");
        await kit.Db.HashSetAsync(kit.L("k"), "token", oversized ? "short" : new string('t', 150));
        var mover = new KeyMover<Item>(kit.Client.Parts, kit.Client.Supersession);
        var classification = oversized ? DryRunClasses.TooLarge : DryRunClasses.Movable;

        (await mover.ProbeAsync("k", TimeSpan.Zero, decode: false, Ct)).Class.Should().Be(classification);
        (await mover.ProbeAsync("k", TimeSpan.Zero, decode: true, Ct)).Class.Should().Be(classification);
        await kit.Client.ReadAsync("k", Ct);
        (await kit.ExistsAsync(kit.N("k"))).Should().Be(!oversized);
    }

    // The inventory judges the standard value by its own bytes, so it would wait for ever for one that only its in-place form makes too large.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_reverse_mover_drops_a_value_that_is_too_large_in_its_in_place_form_only_when_it_has_an_origin(bool noOrigin)
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture, noOrigin: noOrigin, options: new KeyMoveOptions { MaxValueBytes = 12 }, inPlace: new TaggedItemCodec("a-long-in-place-tag:"), sourceLayout: created => new ForeignHash(created));
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copying, direction: MoverPasses.Reverse);
        await kit.Db.StringSetAsync(kit.N("k"), "value");

        var moved = await new KeyMover<Item>(kit.Client.Parts, kit.Client.Supersession).MoveBackAsync("k", kit.Id, AlwaysOwned.Instance, Ct);

        moved.SkipReason.Should().Be("too_large");
        (await kit.ExistsAsync(kit.N("k"))).Should().Be(noOrigin);
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    // A null past its fresh life is still the answer of a standard format that stores nulls, so it moves back too.
    [Theory]
    [InlineData(false, 60)]
    [InlineData(false, -1)]
    [InlineData(true, 60)]
    [InlineData(true, -1)]
    public async Task A_framed_null_that_moves_back_replaces_the_source_row_only_when_the_standard_format_stores_nulls(bool standardNulls, int freshSeconds)
    {
        await using var kit = await OpenAsync(standard: new FramedItemCache { CachesNulls = standardNulls });
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copying, direction: "rev");
        await PutAsync(kit, "k", "beside");
        await kit.Db.StringSetAsync(kit.N("k"), EntryFrame.Write([], kit.Clock.GetUtcNow().AddSeconds(freshSeconds), TimeSpan.FromHours(1), null), TimeSpan.FromHours(1) + TimeSpan.FromSeconds(freshSeconds));

        var moved = await new KeyMover<Item>(kit.Client.Parts with { SourceCachesNulls = true }).MoveBackAsync("k", kit.Id, AlwaysOwned.Instance, Ct);

        moved.Moved.Should().Be(standardNulls);
        moved.Drained.Should().Be(!standardNulls);
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await new ForeignHash(kit).ReadMoveSnapshotAsync("k", Ct)).Read.Value.Should().Be(standardNulls ? null : new Item("beside"));
    }

    // Past its fresh life reads go past an unreadable frame, so the row beside it is the value of the key. Before that the frame hides the row, which is then older.
    [Theory]
    [InlineData(60, false)]
    [InlineData(-1, true)]
    public async Task An_unreadable_frame_that_stays_clears_the_source_row_only_while_it_hides_it(int freshSeconds, bool kept)
    {
        await using var kit = await OpenAsync();
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copying, direction: "rev");
        await PutAsync(kit, "k", "beside");
        await kit.Db.StringSetAsync(kit.N("k"), EntryFrame.Write([FramedItemCache.Junk, 1], kit.Clock.GetUtcNow().AddSeconds(freshSeconds), TimeSpan.FromHours(1), null), TimeSpan.FromHours(1) + TimeSpan.FromSeconds(freshSeconds));
        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(kept ? new Item("beside") : null);

        (await new KeyMover<Item>(kit.Client.Parts).MoveBackAsync("k", kit.Id, AlwaysOwned.Instance, Ct)).Should().Be(MoveResult.Skip("unreadable"));

        (await kit.ExistsAsync(kit.N("k"))).Should().BeTrue();
        (await kit.ExistsAsync(kit.L("k"))).Should().Be(kept);
    }

    // Reads of copying-back stop at the standard value, also in its stale window, and copied-back would go on to the row that it hid.
    [Theory]
    [InlineData("encode_failed", 60, false)]
    [InlineData("encode_failed", -1, false)]
    [InlineData("encode_failed", -1, true)]
    [InlineData("expiring", 60, false)]
    [InlineData("expiring", -1, false)]
    [InlineData("null_not_cached", 60, false)]
    [InlineData("null_not_cached", -1, false)]
    [InlineData("too_large", 60, false)]
    [InlineData("too_large", -1, false)]
    [InlineData("too_large in place", 60, false)]
    [InlineData("too_large in place", -1, false)]
    [InlineData("too_large in place", -1, true)]
    public async Task A_standard_value_that_cannot_move_back_never_ends_as_the_older_source_row(string why, int freshSeconds, bool noOrigin)
    {
        await using var kit = await KeyMoveKit.CreateAsync(
            fixture,
            noOrigin: noOrigin,
            options: new KeyMoveOptions { MaxValueBytes = why == "too_large in place" ? 60 : 1024 },
            interceptDb: db => InterceptingProxy.Wrap(db, (method, args) =>
                why == "expiring" && method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args.OfType<RedisValue[]>().Any(values => values is [_, _, _, var operation, ..] && operation == "set")
                    ? Task.FromResult(RedisResult.Create((RedisValue)MoveScripts.PastDeadline))
                    : InterceptingProxy.Proceed),
            standard: new LibraryKeyMoveCodec<Item>(new FramedItemCache(), why == "too_large" ? 4 : 1024),
            sourceLayout: created => new ForeignHash(created) { RefusesValues = why == "encode_failed" });
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copying, direction: "rev");
        await PutAsync(kit, "k", "older");
        await kit.Db.StringSetAsync(kit.N("k"), EntryFrame.Write(why == "null_not_cached" ? [] : "current"u8.ToArray(), kit.Clock.GetUtcNow().AddSeconds(freshSeconds), TimeSpan.FromHours(1), null), TimeSpan.FromHours(1) + TimeSpan.FromSeconds(freshSeconds));
        var served = freshSeconds < 0 || why == "null_not_cached" ? null : new Item("current");
        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(served);

        (await new KeyMover<Item>(kit.Client.Parts).MoveBackAsync("k", kit.Id, AlwaysOwned.Instance, Ct)).Should().Be(MoveResult.Skip(why.Split(' ')[0]));

        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        var left = await kit.ExistsAsync(kit.N("k")) ? served : null;
        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(left);
        await kit.SetStateAsync(KeyMoveStates.Copied, direction: "rev");
        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(left);
    }

    // The overwrite takes the standard value away before its own write, so a write that is lost must not leave the row that this value hid.
    [Theory]
    [InlineData("null", false, true)]
    [InlineData("null", false, false)]
    [InlineData("unreadable", true, true)]
    [InlineData("unreadable", true, false)]
    public async Task An_overwrite_that_is_lost_leaves_the_source_row_only_when_reads_went_past_the_standard_value(string standard, bool kept, bool scripts)
    {
        var connection = new LostConnection();
        await using var kit = await KeyMoveKit.CreateAsync(
            fixture,
            useScripts: scripts,
            noOrigin: true,
            interceptDb: connection.Wrap,
            standard: new LibraryKeyMoveCodec<Item>(new FramedItemCache(), 1024),
            sourceLayout: created => new ForeignHash(created));
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copying, direction: "rev");
        await PutAsync(kit, "k", "older");
        await kit.Db.StringSetAsync(kit.N("k"), EntryFrame.Write(standard == "null" ? [] : [FramedItemCache.Junk, 1], kit.Clock.GetUtcNow().AddSeconds(-1), TimeSpan.FromHours(1), null), TimeSpan.FromHours(1) - TimeSpan.FromSeconds(1));
        var served = kept ? new Item("older") : null;
        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(served);
        kit.Schedule.Hook = async (_, _) =>
        {
            if (!await kit.ExistsAsync(kit.N("k")))
            {
                connection.Lose(answerOnly: false);
            }
        };

        (await kit.Client.SetAsync("k", new Item("new"), null, Ct)).Outcome.Should().Be(WriteOutcome.Unknown);

        kit.Schedule.Hook = null;
        connection.Restore();
        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(served);
        await kit.SetStateAsync(KeyMoveStates.Copied, direction: "rev");
        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(served);
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.ExistsAsync(kit.L("k"))).Should().Be(kept);
    }

    // So a row beside such a value is always the older one.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_fill_and_a_create_store_no_row_beside_a_standard_value_in_its_stale_window_that_cannot_move_back(bool rowBeside)
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture, standard: new LibraryKeyMoveCodec<Item>(new FramedItemCache(), 4), sourceLayout: created => new ForeignHash(created));
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copying, direction: "rev");
        if (rowBeside)
        {
            await PutAsync(kit, "k", "older");
        }

        var row = await kit.Db.HashGetAsync(kit.L("k"), "body");
        await kit.Db.StringSetAsync(kit.N("k"), EntryFrame.Write("current"u8.ToArray(), kit.Clock.GetUtcNow().AddSeconds(-1), TimeSpan.FromHours(1), null), TimeSpan.FromHours(1) - TimeSpan.FromSeconds(1));
        var stale = (await kit.Client.ReadAsync("k", Ct)).Stale;
        stale.Should().NotBeNull();

        await kit.Client.FillAsync("k", new Item("newer"), null, new FillBox<Item> { ObservedStale = stale }, Ct);
        await kit.Client.TryAddAsync("k", new Item("newer"), null, Ct);

        (await kit.Db.HashGetAsync(kit.L("k"), "body")).Should().Be(row);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_persisted_standard_frame_keeps_both_bounds_when_reversing(bool precise)
    {
        await using var kit = await OpenAsync();
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copying, direction: "rev");
        var rounded = DateTimeOffset.FromUnixTimeMilliseconds(kit.Clock.GetUtcNow().AddMinutes(1).ToUnixTimeMilliseconds());
        var fresh = precise ? rounded.AddTicks(33) : rounded;
        var window = precise ? TimeSpan.FromMilliseconds(250) + TimeSpan.FromTicks(71) : TimeSpan.FromSeconds(10);
        var physical = fresh + window;
        var stored = precise ? EntryFrame.WritePrecise([42], fresh, physical) : FramedItemCache.Windowed("value", fresh, window);
        await kit.Db.StringSetAsync(kit.N("k"), stored);

        (await kit.Client.ReadAsync("k", Ct)).Expiration.Should().Be(fresh);

        (await new ForeignHash(kit).ReadEnvelopeAsync("k")).Should().Be((fresh, physical));
    }

    [Theory]
    [InlineData(RedisType.List, "valid")]
    [InlineData(RedisType.Hash, "")]
    [InlineData(RedisType.Hash, " ")]
    public async Task Router_registration_rejects_an_unsupported_type_or_empty_script(RedisType type, string script)
    {
        await using var kit = await OpenAsync();
        var registration = new RouterCacheRegistration<Item>
        {
            Name = kit.Cid,
            Group = kit.Group,
            RedisKey = kit.L,
            Source = new ForeignHash(kit) { MoveKeyType = type, WriteOverride = script },
        };

        Assert.Throws<ArgumentException>(() => new RouterBuilder().Add(registration));
    }

    [Fact]
    public async Task A_stale_copy_on_standard_can_serve_after_the_move_is_done()
    {
        await using var kit = await OpenAsync();
        await using var node = ManagedNode(kit, new ForeignHash(kit), staleReads: true);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copying);
        var now = kit.Clock.GetUtcNow();
        await PutAsync(kit, "k", "retained", now, now.AddMinutes(1));

        await kit.Client.ReadAsync("k", Ct);
        await kit.SetStateAsync(KeyMoveStates.Done);
        (await node.Cache.TryGetAsync("k", Ct)).Should().Be(new Item("retained"));
    }

    [Fact]
    public async Task A_late_factory_replaces_the_observed_stale_hash_after_the_caller_cancels()
    {
        await using var kit = await OpenAsync();
        var source = new ForeignHash(kit);
        var bus = new FakeBus();
        var timeout = TimeSpan.FromSeconds(7);
        await using var node = ManagedNode(kit, source, softTimeout: timeout, bus: bus);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Preparing, nPop: 0);
        var now = kit.Clock.GetUtcNow();
        await PutAsync(kit, "k", "old", now, now.AddMinutes(1));

        var factory = new TaskCompletionSource<Item?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var published = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        bus.OnPublish = _ => published.TrySetResult();
        using var caller = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var read = node.Cache.GetOrAddAsync("k", token => factory.Task.WaitAsync(token), cancellationToken: caller.Token).AsTask();
        await node.Time.WaitForTimerWhileRunningAsync(timeout, read, Ct);
        ((ManualTimeProvider)kit.Clock).Advance(timeout);
        (await read).Should().Be(new Item("old"));
        await caller.CancelAsync();

        factory.SetResult(new Item("late"));
        await published.Task.WaitAsync(Ct);
        (await source.ReadMoveSnapshotAsync("k", Ct)).Read.Value.Should().Be(new Item("late"));
    }

    [Fact]
    public async Task A_late_factory_in_the_stage_of_its_read_does_not_ask_for_the_row_again()
    {
        await using var kit = await OpenAsync();
        var timeout = TimeSpan.FromSeconds(7);
        await using var node = ManagedNode(kit, new ForeignHash(kit), softTimeout: timeout);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copying);
        var now = kit.Clock.GetUtcNow();
        await PutAsync(kit, "k", "old", now, now.AddMinutes(1));
        var factory = new TaskCompletionSource<Item?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var read = node.Cache.GetOrAddAsync("k", token => factory.Task.WaitAsync(token), cancellationToken: Ct).AsTask();
        await node.Time.WaitForTimerWhileRunningAsync(timeout, read, Ct);
        ((ManualTimeProvider)kit.Clock).Advance(timeout);
        (await read).Should().Be(new Item("old"));

        var first = new TaskCompletionSource<SchedulePointStep>(TaskCreationOptions.RunContinuationsAsynchronously);
        kit.Schedule.Hook = (step, _) =>
        {
            first.TrySetResult(step);
            return Task.CompletedTask;
        };
        factory.SetResult(new Item("late"));

        (await first.Task.WaitAsync(Ct)).Should().Be(SchedulePointStep.Fill);
    }

    [Fact]
    public async Task Failed_stale_confirmation_cancels_the_unclaimed_factory()
    {
        await using var kit = await OpenAsync();
        var timeout = TimeSpan.FromSeconds(7);
        await using var node = ManagedNode(kit, new ForeignHash(kit), softTimeout: timeout);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Preparing, nPop: 0);
        var now = kit.Clock.GetUtcNow();
        await PutAsync(kit, "k", "old", now, now.AddMinutes(1));
        var factory = new TaskCompletionSource<Item?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var load = node.Cache.GetOrAddAsync(
            "k",
            async token =>
            {
                try
                {
                    return await factory.Task.WaitAsync(token);
                }
                catch (OperationCanceledException) when (token.IsCancellationRequested)
                {
                    cancelled.TrySetResult();
                    throw;
                }
            },
            cancellationToken: Ct).AsTask();
        await node.Time.WaitForTimerWhileRunningAsync(timeout, load, Ct);
        kit.Schedule.Hook = (step, _) => step == SchedulePointStep.ReadSource
            ? Task.FromException(new InvalidOperationException("confirmation failed"))
            : Task.CompletedTask;
        ((ManualTimeProvider)kit.Clock).Advance(timeout);

        (await Assert.ThrowsAsync<InvalidOperationException>(() => load)).Message.Should().Be("confirmation failed");
        await cancelled.Task.WaitAsync(Ct);
    }

    [Fact]
    public async Task Preflight_rejects_transaction_fallback_for_a_custom_source_layout()
    {
        await using var kit = await OpenAsync();
        var version = RedisFixture.GetPrimaryVersion(kit.Mux);
        var topology = new MultiplexerTopology(kit.Mux, string.Empty, useScripts: false, version, time: kit.Clock);
        var preflight = new PreflightChecker(topology, new KeyMoveStateOptions(), kit.Clock);

        var result = await preflight.CheckAsync(replicasOnly: false, Ct, sourceLayoutScripts: ["return 1"]);

        result.Failures.Should().Contain(failure => failure.Code == "source_layout_requires_scripts");
    }

    [Theory]
    [InlineData("local function write_move(key, payload, px) end", true)]
    [InlineData("local function wrong_name(key, payload, px) end", false)]
    [InlineData("local function write_move(", false)]
    public async Task Preflight_loads_and_checks_the_layout_functions(string write, bool valid)
    {
        await using var kit = await OpenAsync();
        var version = RedisFixture.GetPrimaryVersion(kit.Mux);
        var topology = new MultiplexerTopology(kit.Mux, string.Empty, useScripts: true, version, time: kit.Clock);
        var preflight = new PreflightChecker(topology, new KeyMoveStateOptions(), kit.Clock);
        var script = MoveScripts.SourceLayout.ValidationScript(write, new ForeignHash(kit).MoveMatchScript);

        var result = await preflight.CheckAsync(replicasOnly: false, Ct, sourceLayoutScripts: [script]);

        result.Failures.Any(failure => failure.Code is "source_layout_invalid" or "source_layout_requires_scripts").Should().Be(!valid);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_library_adds_its_own_expiry_command_only_for_a_source_whose_write_does_not_set_the_expiry(bool writeSetsExpiry)
    {
        await using var kit = await OpenAsync();

        var side = new InPlaceMoveSide<Item>(kit.Plane, kit.Group, kit.L, ItemCodec.Instance, null, kit.Clock, new ForeignHash(kit) { MoveWriteSetsExpiry = writeSetsExpiry });

        side.Layout!.Set.Contains("redis.call('PEXPIRE', key, px)", StringComparison.Ordinal).Should().Be(!writeSetsExpiry);
    }

    private static async Task<(bool B, bool A)> WritePeerBatchInOrderAsync(ICache<Item> cache)
    {
        var b = await cache.SetAsync("b", new Item("new b"), Ct);
        var a = await cache.SetAsync("a", new Item("new a"), Ct);
        return (b, a);
    }

    private static KeyMoveSetup ForeignSetup(KeyMoveKit kit, ForeignHash source) => ForeignBuilder(kit, source, attest: false).BuildKeyMove()!;

    private static RouterBuilder ForeignBuilder(KeyMoveKit kit, ForeignHash source, bool attest)
    {
        var prefix = kit.L(string.Empty);
        var standard = kit.Names.LibraryPrefix + "new:";
        var cache = new KeyMoveCacheRegistration
        {
            Name = kit.Cid,
            Group = kit.Group,
            InPlacePattern = prefix + "*",
            ParseInPlaceKey = key => key.StartsWith(prefix, StringComparison.Ordinal) ? key[prefix.Length..] : null,
            StandardKeyFormat = new DelegateStandardKeyFormat(
                standard + "*",
                key => standard + key,
                key => key.StartsWith(standard, StringComparison.Ordinal) ? key[standard.Length..] : null),
        };
        return new RouterBuilder()
            .Add(new RouterCacheRegistration<Item> { Name = kit.Cid, Group = kit.Group, RedisKey = kit.L, Source = source })
            .UseKeyMove(
                new IntFlagStageSource((_, _, _) => ValueTask.FromResult(3)),
                moves =>
                {
                    moves.UseLibraryKeyPrefix(kit.Names.LibraryPrefix).AddGroup(kit.Group).AddCache(cache);
                    if (attest)
                    {
                        moves.AttestSharedSourceFence();
                    }
                });
    }

    private static TestNode ManagedNode(KeyMoveKit kit, ForeignHash source, bool staleReads = false, TimeSpan? softTimeout = null, FakeBus? bus = null, bool attested = true) =>
        TestNode.Create(
            bus ?? new FakeBus(),
            (ManualTimeProvider)kit.Clock,
            [],
            kit.Cid,
            group: kit.Group,
            library: kit.Client,
            sourceAdapter: source,
            sourcePolicy: new CachePolicy
            {
                FailSafeEnabled = true,
                FailSafeDistributedEnabled = true,
                FailSafeAllowStaleReads = staleReads,
                FailSafeTimeout = softTimeout,
            },
            sourceClearAttested: attested);

    // Each ValueTask is awaited once, and the write starts before the first await, as a direct call does.
    private static async Task<bool> WriteOnceAsync(ICache<Item> cache, bool tryAdd, Item value) =>
        tryAdd ? await cache.TryAddAsync("k", value, Ct).ConfigureAwait(false) : await cache.SetAsync([new(new CacheKey("k"), value)], Ct).ConfigureAwait(false);

    // The keys of a reverse add and its created standard row, as the cross slot create leaves them.
    private static async Task<(FencedKeys InPlace, FencedKeys Standard, MoveScripts.ReverseCreate Create)> PlaceCreateAsync(KeyMoveKit kit, string key)
    {
        const string created = "created";
        var create = new MoveScripts.ReverseCreate(created, 60_000, MoveScripts.NewNonce(), 30_000, default);
        await kit.Db.StringSetAsync(kit.N(key), created);
        await kit.Db.StringSetAsync(kit.Names.ForwardFence(kit.N(key)), create.Nonce);
        var inPlace = new FencedKeys(kit.Names.ReverseFence(kit.L(key)), kit.L(key), kit.Names.ControlFor(kit.Group, kit.L(key)));
        var standard = new FencedKeys(kit.Names.ForwardFence(kit.N(key)), kit.N(key), kit.Names.ControlFor(kit.Group, kit.N(key)));
        return (inPlace, standard, create);
    }

    private static async Task PutAsync(KeyMoveKit kit, string key, string? value, DateTimeOffset? fresh = null, DateTimeOffset? physical = null)
    {
        var bytes = new ForeignHash(kit).EncodeMove(value is null ? null : new Item(value), fresh, physical);
        await kit.Db.HashSetAsync(kit.L(key), "body", bytes);
    }

    private static async Task<bool> CopyAtTransitionAsync(KeyMoveKit kit, HeldAdapterCall held, Task call)
    {
        var admitted = false;
        try
        {
            await held.ReachedByAsync(call);
            await kit.MoveGateAsync();
            kit.ApplyRules(KeyMoveStates.Preparing, nPop: 0);
            admitted = kit.Gate.OlderUnits(kit.Group) != 0;
            if (!admitted)
            {
                kit.ApplyRules(KeyMoveStates.Copying);
                await kit.Client.ReadAsync("k", Ct);
            }
        }
        finally
        {
            held.Release.TrySetResult();
        }

        await call;
        kit.Gate.OlderUnits(kit.Group).Should().Be(0);
        kit.ApplyRules(KeyMoveStates.Copying);
        await kit.Client.ReadAsync("k", Ct);
        return admitted;
    }

    private static void SetPreparingRules(KeyMoveKit kit, bool allAcknowledged)
    {
        kit.ApplyRules(KeyMoveStates.Preparing, nPop: 0);
        var record = new StateRecord(KeyMoveStates.Preparing, "fwd", kit.Ep, kit.Id, true, 0, "", null, kit.Cid, "", allAcknowledged ? kit.Id : "", "", "", "");
        kit.Plane.Rules = kit.Plane.Rules with { Acting = ActedState.From(record) };
    }

    private static ValueTask<PathRead<Item>[]?> ReadBatchAsync(KeyMoveKit kit, string[] keys) =>
        kit.Client.ReadLibrarySourceBatchAsync(new ForeignHash(kit), _ => PathRead<Item>.Of(ReadOutcome.Absent), keys, confirm: true, Ct);

    private async Task<TestNode> BoundNodeAsync(KeyMoveKit kit, ForeignHash source, bool allowStale = false, TimeSpan? sourceTimeout = null, TimeSpan? pendingWindow = null, Func<RouterCore, RoutedCache<Item>>? buildCache = null)
    {
        var prefix = kit.L(string.Empty);
        var binding = new KeyMoveCache(
            kit.Cid,
            kit.Group,
            false,
            false,
            false,
            null,
            kit.L("*"),
            kit.L,
            key => key[prefix.Length..],
            kit.N("*"),
            kit.N,
            key => key[kit.N(string.Empty).Length..]);
        var codec = new FramedItemCache();
        var parts = Parts(new FakeMigrationCache()) with { KeyMove = kit.Plane, Binder = new KeyMoveBinder(codec, codec, [binding]) };
        var node = TestNode.Create(
            Bus,
            (ManualTimeProvider)kit.Clock,
            [],
            kit.Cid,
            group: kit.Group,
            sourceTimeout: sourceTimeout,
            pendingWindow: pendingWindow,
            lazyLibrary: () => parts,
            cacheNulls: true,
            sourceAdapter: source,
            sourcePolicy: new CachePolicy { FailSafeEnabled = allowStale, FailSafeDistributedEnabled = allowStale },
            sourceClearAttested: true,
            buildCache: buildCache);
        await WaitForLibraryAsync(node.Router, Ct);
        return node;
    }

    private async Task<KeyMoveKit> OpenAsync(KeyMoveOptions? options = null, FramedItemCache? standard = null, bool useScripts = true, Func<IDatabase, IDatabase>? interceptDb = null, Func<KeyMoveKit, ForeignHash>? layout = null, bool cluster = false, bool colocate = false)
    {
        Assert.SkipUnless(fixture.Enabled, "This test requires an isolated Redis server.");
        await using var connection = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        var clock = new ManualTimeProvider(await KeyMoveKit.ServerTimeAsync(connection.GetDatabase()));
        return await KeyMoveKit.CreateAsync(
            fixture,
            useScripts: useScripts,
            cluster: cluster,
            clock: clock,
            options: options,
            interceptDb: interceptDb,
            standard: standard is null ? FramedItemCache.Codec() : new LibraryKeyMoveCodec<Item>(standard, 1024 * 1024),
            sourceLayout: layout ?? (kit => new ForeignHash(kit)),
            colocate: colocate);
    }

    // Fails every snapshot script with the given error and counts the scripts and transactions that reach the server.
    private sealed class SnapshotScriptProbe
    {
        private int _scripts;
        private int _transactions;

        public Exception? Failure { get; init; }

        public int Scripts => Volatile.Read(ref _scripts);

        public int Transactions => Volatile.Read(ref _transactions);

        public IDatabase Over(IDatabase db) => InterceptingProxy.Wrap(db, (method, args) =>
        {
            if (method.Name == nameof(IDatabase.CreateTransaction))
            {
                Interlocked.Increment(ref _transactions);
                return InterceptingProxy.Proceed;
            }

            if (method.Name != nameof(IDatabase.ScriptEvaluateAsync) || args is not [string script, ..] || !script.Contains("redis.pcall('GET', key)", StringComparison.Ordinal))
            {
                return InterceptingProxy.Proceed;
            }

            Interlocked.Increment(ref _scripts);
            return Task.FromException<RedisResult>(Failure!);
        });
    }

    private sealed class HeldAdapterCall
    {
        public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task PauseAsync(CancellationToken token)
        {
            Entered.TrySetResult();
            return Release.Task.WaitAsync(token);
        }

        /// <summary>Waits until the call reaches the held step, and fails if the call ends first.</summary>
        public async Task ReachedByAsync(Task call)
        {
            await Task.WhenAny(Entered.Task, call);
            Entered.Task.IsCompletedSuccessfully.Should().BeTrue("the call must reach the held step before it ends, but it ended {0}", call.Exception?.GetBaseException().Message ?? call.Status.ToString());
        }
    }

    private sealed class ForeignHash(KeyMoveKit kit) : IClearableKeyMoveSource<Item>
    {
        private readonly WriteFence _clearFence = new();

        public Func<CancellationToken, WriteResult>? PendingWrite { get; init; }

        public TimeSpan? SettleWithin { get; init; }

        public Func<CancellationToken, Task<bool>>? ClearRows { get; init; }

        public Func<CancellationToken, Task>? BeforePointWrite { get; init; }

        public Func<CancellationToken, Task>? BeforeAdd { get; init; }

        public Func<CancellationToken, Task>? BeforeBatchRead { get; init; }

        public Func<CancellationToken, Task>? BeforeClear { get; init; }

        public Action? OnMoveWriteAdmission { get; init; }

        public Action<CancellationToken>? BeforeMoveWriteAdmission { get; init; }

        public Action? OnMoveWriteRelease { get; init; }

        public bool RefuseMoveWrites { get; init; }

        public bool RefusesValues { get; init; }

        public bool CanClear => BeforeClear is not null;

        public RedisType MoveKeyType { get; init; } = RedisType.Hash;

        public string? WriteOverride { get; init; }

        public bool MoveWriteSetsExpiry { get; init; }

        public int BatchReads { get; private set; }

        public int BatchWrites { get; private set; }

        public string MoveWriteScript => WriteOverride ?? """
            local function write_move(key, payload, px)
                cjson.decode(payload)
                redis.call('DEL', key)
                redis.call('HSET', key, 'body', payload)
            end
            """;

        public string MoveMatchScript => """
            local function matches_move(key, expected)
                return redis.call('TYPE', key).ok == 'hash' and (redis.call('HGET', key, 'token') or redis.call('HGET', key, 'body')) == expected
            end
            """;

        public async ValueTask<ISourceClearLease?> AcquireClearAsync(CancellationToken cancellationToken)
        {
            if (BeforeClear is not { } before)
            {
                return null;
            }

            await _clearFence.EnterClearAsync(cancellationToken);
            try
            {
                await before(cancellationToken);
                return new ForeignClear(kit, ClearRows, _clearFence);
            }
            catch
            {
                _clearFence.ExitClear();
                throw;
            }
        }

        public async ValueTask<IAsyncDisposable?> AcquireMoveWriteAsync(CancellationToken cancellationToken)
        {
            BeforeMoveWriteAdmission?.Invoke(cancellationToken);
            OnMoveWriteAdmission?.Invoke();
            if (RefuseMoveWrites)
            {
                return null;
            }

            await _clearFence.EnterWriteAsync(cancellationToken);
            return new ForeignWriter(_clearFence, OnMoveWriteRelease);
        }

        public bool OwnsMoveKey(string redisKey) =>
            redisKey.StartsWith(kit.L(string.Empty), StringComparison.Ordinal) && redisKey != kit.L("reserved");

        public byte[]? EncodeMove(Item? value, DateTimeOffset? freshUntil, DateTimeOffset? physicalUntil) =>
            RefusesValues ? null : JsonSerializer.SerializeToUtf8Bytes(new Envelope(value?.Name, freshUntil, physicalUntil));

        public async ValueTask<SourceSnapshot<Item>> ReadMoveSnapshotAsync(string key, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            const string script = "return {redis.call('HGET', KEYS[1], 'body'), redis.call('PTTL', KEYS[1]), redis.call('HGET', KEYS[1], 'token')}";
            var at = kit.Clock.GetUtcNow();
            var reply = await kit.Db.ScriptEvaluateAsync(script, [kit.L(key)], flags: CommandFlags.DemandMaster);
            var pair = (RedisResult[]?)reply ?? throw new InvalidOperationException("The source snapshot script returned no result.");
            if ((byte[]?)pair[0] is not { } body)
            {
                return new(SourceRead<Item>.Absent);
            }

            var comparison = (byte[]?)pair[2] ?? body;
            Envelope envelope;
            try
            {
                envelope = JsonSerializer.Deserialize<Envelope>(body) ?? throw new JsonException();
            }
            catch (JsonException)
            {
                return new(SourceRead<Item>.Unreadable,
                    new SourceValidity(null, null) { ComparisonToken = comparison, StoredPayloadBytes = body.Length });
            }

            var physical = envelope.PhysicalUntil;
            if ((long)pair[1] is >= 0 and var ttl && (physical is null || at.AddMilliseconds(ttl) < physical))
            {
                physical = at.AddMilliseconds(ttl);
            }

            var value = envelope.Value is { } name ? new Item(name) : null;
            return new(new SourceRead<Item>(ReadOutcome.Found, value),
                new SourceValidity(envelope.FreshUntil, physical) { ComparisonToken = comparison, StoredPayloadBytes = body.Length });
        }

        public ValueTask<SourceSnapshot<Item>> ReadSnapshotAsync(string key, CancellationToken cancellationToken) =>
            ReadMoveSnapshotAsync(key, cancellationToken);

        public async ValueTask<SourceRead<Item>> GetAsync(string key, CancellationToken cancellationToken) =>
            (await ReadSnapshotAsync(key, cancellationToken)).Read;

        public async ValueTask<SourceSnapshot<Item>[]> GetManyAsync(IReadOnlyList<string> keys, CancellationToken cancellationToken)
        {
            BatchReads++;
            if (BeforeBatchRead is { } before)
            {
                await before(cancellationToken);
            }

            return await Task.WhenAll(keys.Select(key => ReadMoveSnapshotAsync(key, cancellationToken).AsTask()));
        }

        public async Task<(DateTimeOffset? Fresh, DateTimeOffset? Physical)> ReadEnvelopeAsync(string key)
        {
            var bytes = (byte[]?)await kit.Db.HashGetAsync(kit.L(key), "body");
            var envelope = JsonSerializer.Deserialize<Envelope>(bytes!) ?? throw new JsonException();
            return (envelope.FreshUntil, envelope.PhysicalUntil);
        }

        public async ValueTask<WriteResult[]> WriteManyAsync(IReadOnlyList<KeyValuePair<string, Item?>> entries, CacheExpiry expiry, SourceBatchProgress progress, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            BatchWrites++;
            var results = new WriteResult[entries.Count];
            for (var i = 0; i < entries.Count; i++)
            {
                await PutAsync(kit, entries[i].Key, entries[i].Value?.Name);
                results[i] = WriteOutcome.Committed;
            }

            return results;
        }

        public async ValueTask<WriteResult> SetAsync(string key, Item value, CacheExpiry expiry, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (BeforePointWrite is { } before)
            {
                await before(cancellationToken);
                cancellationToken.ThrowIfCancellationRequested();
            }

            if (PendingWrite is { } pending)
            {
                return pending(cancellationToken);
            }

            await PutAsync(kit, key, value.Name);
            return WriteOutcome.Committed;
        }

        public ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken) => throw new NotSupportedException();
        public ValueTask<WriteResult> RefreshAsync(string key, CacheExpiry expiry, CancellationToken cancellationToken) => throw new NotSupportedException();
        public async ValueTask<AddResult> TryAddAsync(string key, Item value, CacheExpiry expiry, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (BeforeAdd is { } before)
            {
                await before(cancellationToken);
            }

            var deadline = expiry.Deadline;
            var encoded = EncodeMove(value, deadline, deadline);
            var created = await kit.Db.HashSetAsync(kit.L(key), "body", encoded, When.NotExists);
            return created ? AddOutcome.Added : AddOutcome.Exists;
        }

        public ValueTask ClearAsync(CancellationToken cancellationToken) => throw new NotSupportedException();

        private sealed record Envelope(string? Value, DateTimeOffset? FreshUntil, DateTimeOffset? PhysicalUntil);

        private sealed class ForeignClear(KeyMoveKit kit, Func<CancellationToken, Task<bool>>? scan, WriteFence fence) : ISourceClearLease
        {
            public async ValueTask<bool> TryClearAsync(CancellationToken cancellationToken)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (scan is not null)
                {
                    return await scan(cancellationToken);
                }

                await kit.Db.KeyDeleteAsync(kit.L("k"));
                return true;
            }

            public ValueTask DisposeAsync()
            {
                fence.ExitClear();
                return ValueTask.CompletedTask;
            }
        }

        private sealed class ForeignWriter(WriteFence fence, Action? onRelease) : IAsyncDisposable
        {
            public ValueTask DisposeAsync()
            {
                fence.ExitWrite();
                onRelease?.Invoke();
                return ValueTask.CompletedTask;
            }
        }
    }
}
