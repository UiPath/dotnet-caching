using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The coordinator driving the real sweep of N, with the lock lost during it and with a gate that cannot be closed on one of the slots.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class ClearSweepTests(RedisContainerFixture fixture)
{
    // How many gates of cache a this Clear reopened, how many are open, and how many of cache b are still closed by someone else.
    private const string CountGates = """
        local reopened, open, other = 0, 0, 0
        for _, key in ipairs(KEYS) do
            local a = redis.call('HGET', key, 'c:a')
            if string.sub(a, 1, 5) == 'OPEN:' then open = open + 1 end
            if a ~= 'OPEN:before' then reopened = reopened + 1 end
            if redis.call('HGET', key, 'c:b') == 'CLOSED:other' then other = other + 1 end
        end
        return {reopened, open, other}
        """;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_lock_lost_in_the_middle_of_the_sweep_stops_it_and_reopens_only_the_gate_this_clear_closed()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var init = await kit.InitAsync("a", "b");
        (await kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(init), StateKit.TargetFrom(init, "S1", "fwd", 0), null, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        var tag = "clr" + Guid.NewGuid().ToString("N")[..10];
        var space = new FakeKeySpace(tag + ":n:", tag + ":l:");
        var keys = Enumerable.Range(0, 30).Select(n => $"{tag}:n:a:k{n}").ToArray();
        await kit.Db.StringSetAsync([.. keys.Select(k => new KeyValuePair<RedisKey, RedisValue>(k, "v"))]);
        var control = new MoveScripts(kit.ControlDb, true, fixture.ServerVersion);
        var lockKey = kit.Names.ClearLock(kit.Group, "a");
        var state = (await kit.Store.ReadAsync(kit.Group, Ct))!;
        var asked = 0;
        CancellationToken sweepToken = default;
        space.OnOwnerOf = _ =>
        {
            if (++asked == 3)
            {
                // Another Clear took the lock and closed the gate; this one's renewal notices at its next tick.
                kit.Db.StringSet(lockKey, "thief");
                control.GateAsync(kit.Names.Control(kit.Group, 0), state.Id, "a", "CLOSED:thief").GetAwaiter().GetResult();
                kit.Time.Advance(kit.Options.ClearLockRenewInterval);
                var cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                using var registration = sweepToken.Register(() => cancelled.TrySetResult());
                cancelled.Task.GetAwaiter().GetResult();
            }
        };
        var scanner = new MasterScanner(() => kit.Mux.GetServers(), kit.Topology, 0, string.Empty, kit.Time, TimeSpan.Zero);
        var sweep = new KeyMoveSweep(scanner, space, kit.ControlDb, kit.Names, 1);
        var created = kit.Time.TimersCreated;
        var hooks = new ClearHooks(
            _ => Task.CompletedTask,
            async token =>
            {
                sweepToken = token;
                await TimeSteps.DelayArmedAfterAsync(kit.Time, created);
                await sweep.SweepAsync(kit.Group, "a", token);
            },
            _ => Task.CompletedTask);
        var coordinator = new ClearCoordinator(kit.Store, kit.Scripts, control, kit.Records, kit.Names, kit.Options, kit.Time);

        try
        {
            (await coordinator.ClearAsync(kit.Group, "a", hooks, Ct)).Should().Be(ClearOutcome.Failed);

            var left = 0;
            foreach (var key in keys)
            {
                left += await kit.Db.KeyExistsAsync(key) ? 1 : 0;
            }

            left.Should().BeGreaterThan(20, "the sweep stopped when the lock was lost instead of finishing the cache");
            asked.Should().BeLessThan(10);
            (await kit.ControlDb.HashGetAsync(kit.Names.Control(kit.Group, 0), "c:a")).ToString().Should().Be("CLOSED:thief", "a gate that is not this Clear's is not reopened");
            (await kit.Db.StringGetAsync(lockKey)).Should().Be("thief");
        }
        finally
        {
            await kit.Db.KeyDeleteAsync([lockKey, .. keys.Select(k => (RedisKey)k)]);
        }
    }

    [Fact]
    public async Task A_lease_that_lapses_while_the_renewal_is_pending_stops_the_sweep_before_the_next_batch_with_no_cancellation()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true, new KeyMoveStateOptions { ExpectedReplicasPerMaster = 0, ClearLockRenewInterval = TimeSpan.FromHours(1) });
        var init = await kit.InitAsync("a", "b");
        (await kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(init), StateKit.TargetFrom(init, "S1", "fwd", 0), null, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        var tag = "clr" + Guid.NewGuid().ToString("N")[..10];
        var space = new FakeKeySpace(tag + ":n:", tag + ":l:");
        var keys = Enumerable.Range(0, 30).Select(n => $"{tag}:n:a:k{n}").ToArray();
        await kit.Db.StringSetAsync([.. keys.Select(k => new KeyValuePair<RedisKey, RedisValue>(k, "v"))]);
        var control = new MoveScripts(kit.ControlDb, true, fixture.ServerVersion);
        var state = (await kit.Store.ReadAsync(kit.Group, Ct))!;
        var asked = 0;
        space.OnOwnerOf = _ =>
        {
            if (++asked == 3)
            {
                // Suspended past the life of the lock: the renewal has not run, so nothing is cancelled, and the leader reopens the gate.
                kit.Time.Advance(kit.Options.ClearLockTtl + TimeSpan.FromSeconds(1));
                control.GateAsync(kit.Names.Control(kit.Group, 0), state.Id, "a", "CLOSED:thief").GetAwaiter().GetResult();
            }
        };
        var scanner = new MasterScanner(() => kit.Mux.GetServers(), kit.Topology, 0, string.Empty, kit.Time, TimeSpan.Zero);
        var sweep = new KeyMoveSweep(scanner, space, kit.ControlDb, kit.Names, 1);
        var cancelledWhenStopped = true;
        var hooks = new ClearHooks(_ => Task.CompletedTask, _ => Task.CompletedTask, _ => Task.CompletedTask)
        {
            GuardedSweep = async (lockLost, token) =>
            {
                try
                {
                    await sweep.SweepAsync(kit.Group, "a", lockLost, token);
                }
                catch (OperationCanceledException)
                {
                    cancelledWhenStopped = token.IsCancellationRequested;
                    throw;
                }
            },
        };
        var coordinator = new ClearCoordinator(kit.Store, kit.Scripts, control, kit.Records, kit.Names, kit.Options, kit.Time);

        try
        {
            (await coordinator.ClearAsync(kit.Group, "a", hooks, Ct)).Should().Be(ClearOutcome.Failed);

            cancelledWhenStopped.Should().BeFalse("the sweep stopped on the validity of the lock, not on a cancellation");
            var left = 0;
            foreach (var key in keys)
            {
                left += await kit.Db.KeyExistsAsync(key) ? 1 : 0;
            }

            left.Should().BeGreaterThan(20, "the batches after the lapse were never unlinked");
            (await kit.ControlDb.HashGetAsync(kit.Names.Control(kit.Group, 0), "c:a")).ToString().Should().Be("CLOSED:thief", "a gate that is not this Clear's is not reopened");
        }
        finally
        {
            await kit.Db.KeyDeleteAsync([.. keys.Select(k => (RedisKey)k)]);
        }
    }

    [Fact]
    public async Task A_gate_that_cannot_be_closed_on_one_slot_reopens_every_gate_this_clear_closed_and_nothing_else_and_sweeps_nothing()
    {
        Assert.SkipWhen(fixture.IsCluster, "One script takes the records of all slots, which a cluster refuses.");

        // One server holds the control records of all slots of a cluster, and one command seeds, reads or deletes them all, so only the Clear sends a command per slot.
        await using var kit = await StateKit.StandaloneAsync(fixture, true, connectionString: fixture.ConnectionString + ",asyncTimeout=60000,syncTimeout=60000");
        var init = await kit.InitAsync("a", "b");
        (await kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(init), StateKit.TargetFrom(init, "S1", "fwd", 0), null, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        var state = (await kit.Store.ReadAsync(kit.Group, Ct))!;
        var names = new MoveKeyNames(string.Empty, StateKit.Library, cluster: true);
        const int broken = 15000;
        var broke = names.Control(kit.Group, broken);
        RedisKey[] gates = [.. names.SlotSet().Where(slot => slot != broken).Select(slot => names.Control(kit.Group, slot))];
        var swept = false;
        var hooks = new ClearHooks(_ => Task.CompletedTask, _ => Task.Run(() => swept = true), _ => Task.CompletedTask);
        var control = new MoveScripts(kit.ControlDb, true, fixture.ServerVersion);
        var coordinator = new ClearCoordinator(kit.Store, kit.Scripts, control, new ControlRecordReader(kit.ControlDb, names), names, kit.Options, kit.Time);

        try
        {
            // Another cache's gates are closed by someone else, on every slot.
            await kit.Db.ScriptEvaluateAsync("for _, key in ipairs(KEYS) do redis.call('HSET', key, 'id', ARGV[1], 'c:a', 'OPEN:before', 'c:b', 'CLOSED:other') end", gates, [state.Id]);

            (await coordinator.ClearAsync(kit.Group, "a", hooks, Ct)).Should().Be(ClearOutcome.Unavailable);

            swept.Should().BeFalse();
            var counts = (long[])(await kit.Db.ScriptEvaluateAsync(CountGates, gates))!;
            counts[0].Should().BeGreaterThanOrEqualTo(broken, "this Clear closed the gates of the slots before the broken one");
            counts[1].Should().Be(gates.Length, "the rollback reopened what this Clear closed");
            counts[2].Should().Be(gates.Length, "another gate of the group is not this Clear's to reopen");
            (await kit.Db.KeyExistsAsync(broke)).Should().BeFalse();
            (await kit.Db.KeyExistsAsync(names.ClearLock(kit.Group, "a"))).Should().BeFalse();
        }
        finally
        {
            await kit.Db.KeyDeleteAsync([broke, .. gates]);
        }
    }
}
