using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class MoverSweepTests(RedisFixture fixture)
{
    [Fact]
    public async Task The_sweep_keeps_keys_that_are_also_standard_keys_of_managed_caches()
    {
        await using var mover = await MoverKit.CreateAsync(fixture);
        var kit = mover.Kit;
        var ct = TestContext.Current.CancellationToken;
        var db = kit.Db;
        var prefix = kit.L(string.Empty);
        var ownStandard = kit.L("shared");
        var otherStandard = kit.L("other-standard");
        var residue = kit.L("residue");
        var otherCache = kit.Cid + "other";
        await kit.PrepareAsync("shared", "other-standard", "residue");
        await kit.SetStateAsync(KeyMoveStates.Done);
        await db.StringSetAsync([new(ownStandard, "promoted"), new(otherStandard, "other cache"), new(residue, "stale")]);

        bool OwnsInPlace(string key) => key.StartsWith(prefix, StringComparison.Ordinal);
        string? ReadInPlace(string key) => OwnsInPlace(key) ? key[prefix.Length..] : null;
        string StandardOf(string caller) => caller == "shared" ? ownStandard : kit.N(caller);
        var first = new KeyMoveCache(kit.Cid, kit.Group, false, false, false, null, prefix + "*", kit.L, ReadInPlace, kit.N(string.Empty) + "*", StandardOf, _ => null, OwnsInPlace);
        var otherPrefix = prefix + "other-cache:";
        var second = new KeyMoveCache(otherCache, kit.Group, false, false, false, null, otherPrefix + "*", key => otherPrefix + key, _ => null, otherStandard, _ => otherStandard, key => key == otherStandard ? "native" : null);
        var space = new RegisteredKeySpace([first, second], prefix[..^2]);
        var unit = (await mover.Units.ListAsync(ct)).Single();
        var alerts = new ThrottledAlerts(null, kit.Clock, TimeSpan.Zero);
        var runner = new MoverUnitRunner(kit.Group, unit, kit.Ep, kit.Id, _ => Task.FromResult(true), kit.Plane, space, new Dictionary<string, IMoveTarget>(), string.Empty, MoverKit.Quick, NoLimit.Instance, kit.Clock, alerts, DoneSweep.Confirm, sweepPlan: "current-plan", sweepCaches: new HashSet<string> { kit.Cid, otherCache });

        await runner.RunOnceAsync(kit.Plane.Data!, ct);

        (await kit.GetAsync(residue)).Should().BeNull();
        (await kit.GetAsync(ownStandard)).Should().Be("promoted");
        (await kit.GetAsync(otherStandard)).Should().Be("other cache");
    }

    [Fact]
    public async Task The_host_runs_both_sweep_plans_and_their_passes_allow_the_marker_to_be_written()
    {
        await using var mover = await MoverKit.CreateAsync(fixture);
        var kit = mover.Kit;
        var ct = TestContext.Current.CancellationToken;
        var db = kit.Db;
        var group = kit.Group;
        var names = kit.Names;
        var clock = kit.Time;
        var poll = new ObservedClock(clock.GetUtcNow());
        var options = MoverKit.Quick;
        var stateOptions = new KeyMoveStateOptions { ExpectedReplicasPerMaster = 0 };
        var topology = new MultiplexerTopology(kit.Mux, string.Empty, true, RedisFixture.GetPrimaryVersion(kit.Mux), stateOptions.ExpectedReplicasPerMaster);
        var sweep = new DoneSweep(mover.Units, topology, db, names, mover.Space, stateOptions, clock);
        await kit.PrepareAsync("residue");
        await kit.SetStateAsync(KeyMoveStates.Done);
        var stateKey = names.State(group);
        var fence = new LeaseFence(names.Lead(group), MoveScripts.NewNonce());
        await db.StringSetAsync(fence.Key, fence.Token);
        await db.HashSetAsync(
            stateKey,
            [
                new(StateFields.State, KeyMoveStates.Done),
                new(StateFields.Direction, MoverPasses.Forward),
                new(StateFields.Id, kit.Id),
                new(StateFields.Ep, kit.Ep),
                new(StateFields.Durable, "1"),
                new(StateFields.Caches, kit.Cid),
            ]);
        var residue = kit.L("residue");
        await db.StringSetAsync(residue, "stale");
        async Task<StateRecord?> ReadAsync(CancellationToken token) =>
            StateRecord.Parse(await db.HashGetAllAsync(stateKey, CommandFlags.DemandMaster).WaitAsync(token));
        var state = (await ReadAsync(ct))!;
        var initial = (await sweep.WorkAsync(group, state, ct))!;
        initial.Phase.Should().Be(DoneSweep.Replica);
        var unit = initial.Units.Single();
        var firstPass = names.UnitPass(group, unit.Id, DoneSweep.Replica, state.Ep);
        var confirmPass = names.UnitPass(group, unit.Id, DoneSweep.Confirm, state.Ep);
        var pace = names.UnitPace(group, unit.Id, DoneSweep.Replica, state.Ep);
        var host = new MoverHost(group, kit.Plane, mover.Space, [mover.Target], mover.Units, ReadAsync, string.Empty, clock, NoLimit.Instance, options)
        {
            PollClock = poll,
            SweepWork = (current, token) => sweep.WorkAsync(group, current, token),
        };
        host.Start();
        try
        {
            (await poll.NextTimerAsync(ct)).Should().Be(options.MoverPollInterval);
            host.GetRunningUnits().Should().ContainSingle().Which.Should().Be(unit.Id);
            (await clock.NextTimerAsync(ct)).Should().Be(options.MoverPassInterval);
            (await kit.ExistsAsync(residue)).Should().BeFalse();
            (await db.KeyExistsAsync(firstPass)).Should().BeFalse("that pass found a key");

            await db.KeyDeleteAsync(pace);
            clock.Advance(options.MoverPassInterval);
            (await clock.NextTimerAsync(ct)).Should().Be(options.MoverPassInterval);
            PassRecord.IsCleanFor((string?)await db.StringGetAsync(firstPass), state.Id, state.Ep, initial.Plan).Should().BeTrue();

            poll.Advance(options.MoverPollInterval);
            (await poll.NextTimerAsync(ct)).Should().Be(options.MoverPollInterval);
            host.GetRunningUnits().Should().BeEmpty("the clean pass starts the replica lag window");
            (await sweep.CompleteAsync(group, state, fence, ct)).Should().BeFalse();
            (await ReadAsync(ct))!.Swept.Should().BeEmpty();
            await db.StringSetAsync(residue, "resurfaced");
            await db.KeyDeleteAsync(pace);

            clock.Advance(stateOptions.ReplicaLagMax - TimeSpan.FromTicks(1));
            poll.Advance(options.MoverPollInterval);
            (await poll.NextTimerAsync(ct)).Should().Be(options.MoverPollInterval);
            host.GetRunningUnits().Should().BeEmpty();
            (await kit.ExistsAsync(residue)).Should().BeTrue();
            (await db.KeyExistsAsync(confirmPass)).Should().BeFalse();

            clock.Advance(TimeSpan.FromTicks(1));
            poll.Advance(options.MoverPollInterval);
            (await poll.NextTimerAsync(ct)).Should().Be(options.MoverPollInterval);
            host.GetRunningUnits().Should().ContainSingle().Which.Should().Be(unit.Id);
            (await clock.NextTimerAsync(ct)).Should().Be(options.MoverPassInterval);
            (await kit.ExistsAsync(residue)).Should().BeFalse();
            (await db.KeyExistsAsync(confirmPass)).Should().BeTrue();
            (await sweep.WorkAsync(group, state, ct))!.Units.Should().BeEmpty("the host recorded evidence for the confirming plan");
            (await sweep.CompleteAsync(group, state, fence, ct)).Should().BeTrue();
            (await ReadAsync(ct))!.Swept.Should().Be(state.Id);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task The_sweep_resumes_its_saved_batch_and_leaves_keys_outside_the_frozen_managed_set()
    {
        await using var mover = await MoverKit.CreateAsync(fixture);
        var kit = mover.Kit;
        var ct = TestContext.Current.CancellationToken;
        var group = kit.Group;
        var prefix = kit.L(string.Empty);
        var names = kit.Names;
        var db = kit.Db;
        var unit = (await mover.Units.ListAsync(ct)).Single();
        await kit.PrepareAsync("a1", "b1", "b-weird", "c1", "d1");
        await kit.SetStateAsync(KeyMoveStates.Done);
        await db.ListRightPushAsync(kit.L("a1"), "any Redis type");
        await db.StringSetAsync(
        [
            new(kit.L("b1"), "unreadable"),
            new(kit.L("b-weird"), "unmappable"),
            new(kit.L("c1"), "unmanaged"),
            new(kit.L("d1"), "foreign"),
            new(kit.N("a1"), "standard"),
        ]);
        var second = kit.Cid + "b";
        var managed = new HashSet<string> { kit.Cid, second };
        // A node can act from a control record sample before it has a snapshot with the managed set.
        kit.Plane.Rules = kit.Plane.Rules with { Managed = null };
        var space = new RegisteredKeySpace(
            [
                Cache(group, kit.Cid, 'a'),
                Cache(group, second, 'b'),
                Cache(group, kit.Cid + "c", 'c'),
                Cache(group + "-foreign", kit.Cid + "d", 'd'),
            ],
            kit.N(string.Empty));
        var epoch = kit.Ep;
        var cursorKey = names.UnitCursor(group, unit.Id, DoneSweep.Replica, epoch);
        var paceKey = names.UnitPace(group, unit.Id, DoneSweep.Replica, epoch);
        var passKey = names.UnitPass(group, unit.Id, DoneSweep.Replica, epoch);
        var faults = new FailSecondKey();
        MoverUnitRunner Runner(IMoveRate rate, string direction) =>
            new(group, unit, epoch, kit.Id, _ => Task.FromResult(true), kit.Plane, space, new Dictionary<string, IMoveTarget>(), string.Empty, MoverKit.Quick, rate, kit.Clock, new ThrottledAlerts(null, kit.Clock, TimeSpan.Zero), direction, sweepPlan: "current-plan", sweepCaches: managed);
        var runner = Runner(faults, DoneSweep.Replica);

        await Assert.ThrowsAsync<TimeoutException>(() => runner.RunOnceAsync(kit.Plane.Data!, ct));

        (await db.KeyExistsAsync(kit.L("a1"))).Should().BeFalse();
        (await db.KeyExistsAsync(kit.L("b1"))).Should().BeTrue();
        (await db.KeyExistsAsync(passKey)).Should().BeFalse();
        var cursor = ScanCursor.Parse(await db.StringGetAsync(cursorKey));
        cursor.Should().NotBeNull();
        cursor!.Pattern.Should().BeGreaterThan(0);

        // A successor resumes the batch without rescanning the completed pattern.
        await db.KeyDeleteAsync(names.UnitLease(group, unit.Id));
        await db.StringSetAsync(kit.L("a1"), "a delete lost on the source");
        runner = Runner(NoLimit.Instance, DoneSweep.Replica);
        await runner.RunOnceAsync(kit.Plane.Data!, ct);

        (await db.KeyExistsAsync(kit.L("a1"))).Should().BeTrue();
        (await db.KeyExistsAsync(kit.L("b1"))).Should().BeFalse();
        (await db.KeyExistsAsync(passKey)).Should().BeFalse("the completed pass found residue");

        await db.KeyDeleteAsync(paceKey);
        await runner.RunOnceAsync(kit.Plane.Data!, ct);
        (await db.KeyExistsAsync(passKey)).Should().BeFalse("the restarted scan found the resurrected key");
        await db.KeyDeleteAsync(paceKey);
        await runner.RunOnceAsync(kit.Plane.Data!, ct);
        (await db.KeyExistsAsync(passKey)).Should().BeTrue("the full scan found no mappable residue");

        await db.KeyDeleteAsync(paceKey);
        await db.StringSetAsync(kit.L("a1"), "resurrected again");
        await Runner(NoLimit.Instance, DoneSweep.Confirm).RunOnceAsync(kit.Plane.Data!, ct);

        (await db.KeyExistsAsync(kit.L("a1"))).Should().BeFalse();
        (await db.KeyExistsAsync(names.UnitPass(group, unit.Id, DoneSweep.Confirm, epoch))).Should().BeTrue();
        (await kit.GetAsync(kit.L("b-weird"))).Should().Be("unmappable");
        (await kit.GetAsync(kit.L("c1"))).Should().Be("unmanaged");
        (await kit.GetAsync(kit.L("d1"))).Should().Be("foreign");
        (await kit.GetAsync(kit.N("a1"))).Should().Be("standard");
        (await mover.ProgressAsync()).Should().ContainKey("skipped:unmappable");

        KeyMoveCache Cache(string registeredGroup, string id, char initial)
        {
            bool Owns(string key) => key.StartsWith(prefix + initial, StringComparison.Ordinal);
            string? Parse(string key)
            {
                if (!Owns(key))
                {
                    return null;
                }

                return key.EndsWith("-weird", StringComparison.Ordinal) ? $"{initial}-another" : key[prefix.Length..];
            }

            return new KeyMoveCache(id, registeredGroup, false, false, false, null, prefix + initial + "*", kit.L, Parse, kit.N(string.Empty) + "*", kit.N, _ => null, Owns) { HasStandardParts = true };
        }
    }

    private sealed class FailSecondKey : IMoveRate
    {
        private int _keys;

        public ValueTask<string?> PauseReasonAsync(string unit, CancellationToken cancellationToken) => ValueTask.FromResult<string?>(null);

        public ValueTask EvaluateAsync(string unit, CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public string? PauseDetail(string unit) => null;

        public void Owe(string unit, long bytes)
        {
        }

        public long TakeDebt(string unit) => 0;

        public TimeSpan Reserve(string unit, int keys, long bytes) =>
            (_keys += keys) == 2 ? throw new TimeoutException("Redis stopped during the next batch") : TimeSpan.Zero;

        public void Observed(string unit, MoveResult result, TimeSpan elapsed)
        {
        }
    }
}
