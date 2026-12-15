using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class RouterMoveClaimTests(RedisContainerFixture fixture)
{
    [Fact]
    public Task A_Done_group_waits_for_the_operator_to_clear_a_hold_before_removal() =>
        CheckRemovalAfterSweepAsync(interrupt: false);

    [Fact]
    public Task A_Done_group_can_be_removed_after_an_interrupted_sweep_confirms_and_settles_its_claim() =>
        CheckRemovalAfterSweepAsync(interrupt: true);

    [Fact]
    public async Task RemoveGroup_reports_a_failed_claim_drop_when_Redis_cannot_read_the_claim()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.SetLeaseFenceAsync();
        await using var claimKit = await ClaimKit.CreateAsync(kit, fixture);
        var state = await kit.PrepareAsync();
        var token = MoveScripts.NewNonce();
        var ct = TestContext.Current.CancellationToken;
        await kit.Kit.Scripts.FieldsAsync(kit.Kit.StateKey, state.Id, [(StateFields.Claim, token)], [], kit.Fence);
        await kit.Kit.Db.StringSetAsync(claimKit.Store.Key, "wrong-type");
        var removal = new GroupRemoval(kit.Kit.Store, kit.Kit.Scripts, kit.Kit.Scripts, kit.Kit.Names, claimKit.Claim.DropAsync);

        (await removal.RemoveGroupAsync(kit.Group, kit.Fence, ct)).Should().Be(RemoveOutcome.ClaimDropFailed);
        (await kit.StateAsync()).Claim.Should().Be(token);
    }

    [Fact]
    public async Task A_claim_read_error_does_not_report_the_token_as_absent()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await using var claimKit = await ClaimKit.CreateAsync(kit, fixture);
        await kit.Kit.Db.StringSetAsync(claimKit.Store.Key, "wrong-type");

        var status = await claimKit.Claim.StatusAsync(kit.Group, MoveScripts.NewNonce(), TestContext.Current.CancellationToken);

        status.Should().Be(ClaimStatus.Unknown);
    }

    [Fact]
    public async Task A_command_using_the_claim_connection_replaced_by_rewire_can_be_retried()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await using var claimKit = await ClaimKit.CreateAsync(kit, fixture);
        var ct = TestContext.Current.CancellationToken;
        await claimKit.Connection.DisposeAsync();

        (await claimKit.Claim.StatusAsync(kit.Group, MoveScripts.NewNonce(), ct)).Should().Be(ClaimStatus.Unknown);
        (await claimKit.Claim.DropAsync(kit.Group, kit.Fence, ct)).Should().Be(ClaimOutcome.Failed);
    }

    [Fact]
    public async Task A_competing_move_blocks_X1_and_a_successful_retry_holds_the_claim_until_S0()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.SetLeaseFenceAsync();
        kit.Facts.Claims = true;
        await kit.PrepareAsync();
        await using var claimKit = await ClaimKit.CreateAsync(kit, fixture);
        var (store, claim) = (claimKit.Store, claimKit.Claim);
        var driver = kit.CreateDriver(claim);
        var token = MoveScripts.NewNonce();
        const string other = "fm:other";
        (await store.PendAsync(other, token, "fmt:a>b", "-")).Should().Be(ClaimCodes.Done);

        await driver.StepAsync(kit.Group, TestContext.Current.CancellationToken);

        var off = await kit.StateAsync();
        off.State.Should().Be(KeyMoveStates.Off);
        off.Field(StateFields.Blocked).Should().Be("start_blocked:start.claim_available:claim_held");
        (await store.ReadAsync()).Moves.Should().ContainSingle();
        (await store.IdleAsync(other, token)).Code.Should().Be(ClaimCodes.Done);

        await driver.StepAsync(kit.Group, TestContext.Current.CancellationToken);

        var preparing = await kit.StateAsync();
        preparing.State.Should().Be(KeyMoveStates.Preparing);
        preparing.Durable.Should().BeTrue();
        (await store.ReadAsync()).Moves[$"rt:{kit.Group}"].Should().Be(new ClaimValue(ClaimGrammar.Open, preparing.Claim, "rt", ""));
        preparing.Field(StateFields.Blocked).Should().BeEmpty();

        kit.Fleet.Nodes[0].Fl = 2;
        await driver.StepAsync(kit.Group, TestContext.Current.CancellationToken);
        kit.Kit.Time.Advance(kit.Options.FlagLowerHold);
        await driver.StepAsync(kit.Group, TestContext.Current.CancellationToken);

        var reversed = await kit.StateAsync();
        reversed.State.Should().Be(KeyMoveStates.Off);
        reversed.Durable.Should().BeTrue();
        (await store.ReadAsync()).Moves[$"rt:{kit.Group}"].Should().Be(new ClaimValue(ClaimGrammar.Idle, preparing.Claim, "rt", $"{reversed.Ep}:S0"));
    }

    [Fact]
    public async Task An_orphan_pending_claim_is_released_only_after_the_hold_and_never_by_a_stale_lease()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.SetLeaseFenceAsync();
        var state = await kit.PrepareAsync();
        await using var claimKit = await ClaimKit.CreateAsync(kit, fixture);
        var (store, claim) = (claimKit.Store, claimKit.Claim);
        var ct = TestContext.Current.CancellationToken;
        var group = kit.Group;
        var field = $"rt:{group}";
        var oldFence = kit.Fence;
        var token = (await claim.AcquireTokenAsync(group, oldFence, ct))!;
        (await claim.PendAsync(group, token, "rt", oldFence, ct)).Should().Be(ClaimOutcome.Done);

        await claim.RefreshAsync(group, state, oldFence, ct);
        kit.Kit.Time.Advance(TimeSpan.FromSeconds(59));
        await claim.RefreshAsync(group, state, oldFence, ct);
        (await store.ReadAsync()).Moves[field].Status.Should().Be(ClaimGrammar.Pending);

        kit.Kit.Time.Advance(TimeSpan.FromSeconds(1));
        await kit.SetLeaseFenceAsync();
        (await claim.OpenAsync(group, token, false, oldFence, ct)).Should().Be(ClaimOutcome.Failed);
        await claim.RefreshAsync(group, state, oldFence, ct);
        (await store.ReadAsync()).Moves[field].Status.Should().Be(ClaimGrammar.Pending);

        await claim.RefreshAsync(group, state, kit.Fence, ct);
        (await store.ReadAsync()).Moves[field].Status.Should().Be(ClaimGrammar.Idle);
        (await claim.AcquireTokenAsync(group, kit.Fence, ct)).Should().NotBeNull().And.NotBe(token);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_old_leader_cannot_retire_a_pending_claim_that_a_successor_took_over(bool scripts)
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.SetLeaseFenceAsync();
        var state = await kit.PrepareAsync();
        await using var claimKit = await ClaimKit.CreateAsync(kit, fixture);
        var ct = TestContext.Current.CancellationToken;
        var group = kit.Group;
        var store = new ClaimStore(claimKit.Connection.GetDatabase(), kit.Kit.Names.Claim(group), scripts, fixture.ServerVersion);
        var tokens = new StateAcquisitionTokens(kit.Kit.Scripts, kit.Kit.Db, kit.Kit.Names.State);
        var oldFence = kit.Fence!;
        Func<Task>? takeover = null;
        var leaderDb = InterceptingProxy.Wrap(kit.Kit.Db, (method, args) =>
            method.Name == nameof(IDatabaseAsync.StringGetAsync) && takeover is { } next && args is [RedisKey key, ..] && key == oldFence.Key
                ? ReadThenAsync(kit.Kit.Db.StringGetAsync(key, CommandFlags.DemandMaster), next)
                : InterceptingProxy.Proceed);
        var leader = new RouterMoveClaim(store, leaderDb, tokens, kit.Kit.Options, kit.Kit.Time);
        var successor = new RouterMoveClaim(store, kit.Kit.Db, tokens, kit.Kit.Options, kit.Kit.Time);
        var token = (await leader.AcquireTokenAsync(group, oldFence, ct))!;
        (await leader.PendAsync(group, token, "rt", oldFence, ct)).Should().Be(ClaimOutcome.Done);
        await leader.RefreshAsync(group, state, oldFence, ct);
        kit.Kit.Time.Advance(TimeSpan.FromSeconds(60));
        string? reused = null;

        // The old leader's lease read passes. The lease then moves, and the successor touches the PEND of the same token.
        takeover = async () =>
        {
            takeover = null;
            await kit.SetLeaseFenceAsync();
            reused = await successor.AcquireTokenAsync(group, kit.Fence, ct);
            (await successor.PendAsync(group, token, "rt", kit.Fence, ct)).Should().Be(ClaimOutcome.Done);
        };
        await leader.RefreshAsync(group, state, oldFence, ct);

        takeover.Should().BeNull("the old leader reached its lease check");
        reused.Should().Be(token);
        (await store.ReadAsync()).Moves[$"rt:{group}"].Should().Be(new ClaimValue(ClaimGrammar.Pending, token, "rt", ""));

        static async Task<RedisValue> ReadThenAsync(Task<RedisValue> read, Func<Task> then)
        {
            var value = await read;
            await then();
            return value;
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_restore_open_raced_by_another_PEND_fails_and_opens_on_the_next_round(bool scripts)
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.SetLeaseFenceAsync();
        _ = await kit.PrepareAsync();
        await using var claimKit = await ClaimKit.CreateAsync(kit, fixture);
        var ct = TestContext.Current.CancellationToken;
        var group = kit.Group;
        var key = kit.Kit.Names.Claim(group);
        var claimDb = claimKit.Connection.GetDatabase();
        Func<Task>? race = null;
        race = () =>
        {
            race = null;

            // Another group's PEND in the same app claim moves the revision after the restore read.
            return claimDb.HashSetAsync(key, ClaimGrammar.PendRevision, MoveScripts.NewNonce());
        };
        var racedDb = InterceptingProxy.Wrap(claimDb, (method, args) =>
            method.Name == nameof(IDatabaseAsync.HashGetAllAsync) && race is { } next && args is [RedisKey read, ..]
                ? ReadThenAsync(claimDb.HashGetAllAsync(read, CommandFlags.DemandMaster), next)
                : InterceptingProxy.Proceed);
        var store = new ClaimStore(racedDb, key, scripts, fixture.ServerVersion);
        var tokens = new StateAcquisitionTokens(kit.Kit.Scripts, kit.Kit.Db, kit.Kit.Names.State);
        var claim = new RouterMoveClaim(store, kit.Kit.Db, tokens, kit.Kit.Options, kit.Kit.Time);
        var token = MoveScripts.NewNonce();

        (await claim.OpenAsync(group, token, restore: true, kit.Fence, ct)).Should().Be(ClaimOutcome.Failed);
        race.Should().BeNull("the revision moved between the read and the OPEN");
        (await claim.OpenAsync(group, token, restore: true, kit.Fence, ct)).Should().Be(ClaimOutcome.Done);
        (await store.ReadAsync()).Moves[$"rt:{group}"].Status.Should().Be(ClaimGrammar.Open);

        static async Task<HashEntry[]> ReadThenAsync(Task<HashEntry[]> read, Func<Task> then)
        {
            var value = await read;
            await then();
            return value;
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_retire_repeat_with_the_revision_read_before_it_reports_the_idle_it_wrote(bool scripts)
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.SetLeaseFenceAsync();
        _ = await kit.PrepareAsync();
        await using var claimKit = await ClaimKit.CreateAsync(kit, fixture);
        var ct = TestContext.Current.CancellationToken;
        var store = new ClaimStore(claimKit.Connection.GetDatabase(), kit.Kit.Names.Claim(kit.Group), scripts, fixture.ServerVersion);
        var field = $"rt:{kit.Group}";
        var token = MoveScripts.NewNonce();
        (await store.PendAsync(field, token, "rt", string.Empty, touchRevision: MoveScripts.NewNonce())).Should().Be(ClaimCodes.Done);
        var revision = await store.ReadPendRevisionAsync(ct);

        (await store.IdleAsync(field, token, confirm: false, expectedRevision: revision)).Code.Should().Be(ClaimCodes.Done);
        (await store.IdleAsync(field, token, confirm: false, expectedRevision: revision)).Code.Should().Be(ClaimCodes.AlreadyDone);

        (await store.ReadFieldAsync(field, ct)).Should().Be($"idle|{token}|rt|");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_retire_by_the_second_leader_refuses_once_the_first_leader_regains_its_lease_and_pends_again(bool scripts)
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.SetLeaseFenceAsync();
        var state = await kit.PrepareAsync();
        await using var claimKit = await ClaimKit.CreateAsync(kit, fixture);
        var ct = TestContext.Current.CancellationToken;
        var group = kit.Group;
        var store = new ClaimStore(claimKit.Connection.GetDatabase(), kit.Kit.Names.Claim(group), scripts, fixture.ServerVersion);
        var tokens = new StateAcquisitionTokens(kit.Kit.Scripts, kit.Kit.Db, kit.Kit.Names.State);
        var first = new RouterMoveClaim(store, kit.Kit.Db, tokens, kit.Kit.Options, kit.Kit.Time);
        var firstFence = kit.Fence!;
        var token = (await first.AcquireTokenAsync(group, firstFence, ct))!;
        (await first.PendAsync(group, token, "rt", firstFence, ct)).Should().Be(ClaimOutcome.Done);
        await kit.SetLeaseFenceAsync();
        var secondFence = kit.Fence!;
        Func<Task>? regain = null;
        var secondDb = InterceptingProxy.Wrap(kit.Kit.Db, (method, args) =>
            method.Name == nameof(IDatabaseAsync.StringGetAsync) && regain is { } next && args is [RedisKey key, ..] && key == secondFence.Key
                ? ReadThenAsync(kit.Kit.Db.StringGetAsync(key, CommandFlags.DemandMaster), next)
                : InterceptingProxy.Proceed);
        var second = new RouterMoveClaim(store, secondDb, tokens, kit.Kit.Options, kit.Kit.Time);
        await second.RefreshAsync(group, state, secondFence, ct);
        kit.Kit.Time.Advance(TimeSpan.FromSeconds(60));

        // The second leader passes its lease check. The first leader then regains the lease with its own fence token and pends the same token again.
        regain = async () =>
        {
            regain = null;
            await kit.Kit.Db.StringSetAsync(firstFence.Key, firstFence.Token);
            (await first.PendAsync(group, token, "rt", firstFence, ct)).Should().Be(ClaimOutcome.Done);
        };
        await second.RefreshAsync(group, state, secondFence, ct);

        regain.Should().BeNull("the second leader reached its lease check");
        (await store.ReadAsync()).Moves[$"rt:{group}"].Should().Be(new ClaimValue(ClaimGrammar.Pending, token, "rt", ""));

        static async Task<RedisValue> ReadThenAsync(Task<RedisValue> read, Func<Task> then)
        {
            var value = await read;
            await then();
            return value;
        }
    }

    [Fact]
    public async Task Recovery_restores_a_missing_live_claim_and_requires_the_sweep_before_closing_it()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.SetLeaseFenceAsync();
        await using var claimKit = await ClaimKit.CreateAsync(kit, fixture);
        var ct = TestContext.Current.CancellationToken;
        var token = MoveScripts.NewNonce();
        var state = (await kit.PrepareAsync()) with { State = KeyMoveStates.Done, Claim = token };
        var field = $"rt:{kit.Group}";

        await claimKit.Claim.RefreshAsync(kit.Group, state, kit.Fence, ct);

        (await claimKit.Store.ReadAsync()).Moves[field].Should().Be(new ClaimValue(ClaimGrammar.Open, token, "rt", ""));

        await claimKit.Claim.RefreshAsync(kit.Group, state with { Swept = state.Id }, kit.Fence, ct);

        (await claimKit.Store.ReadAsync()).Moves[field].Should().Be(new ClaimValue(ClaimGrammar.Closed, token, "rt", $"{state.Ep}:S5"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_reopen_restores_a_router_row_that_a_failover_lost(bool olderIdle)
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.SetLeaseFenceAsync();
        await using var claimKit = await ClaimKit.CreateAsync(kit, fixture);
        var ct = TestContext.Current.CancellationToken;
        var token = MoveScripts.NewNonce();
        var field = $"rt:{kit.Group}";
        if (olderIdle)
        {
            await claimKit.Connection.GetDatabase().HashSetAsync(claimKit.Store.Key, field, $"idle|{MoveScripts.NewNonce()}|rt|");
        }

        (await claimKit.Claim.ReopenAsync(kit.Group, token, kit.Fence, ct)).Should().Be(ClaimOutcome.Done);

        (await claimKit.Store.ReadAsync()).Moves[field].Should().Be(new ClaimValue(ClaimGrammar.Open, token, "rt", ""));
    }

    [Fact]
    public async Task A_competing_move_after_claim_loss_holds_the_live_group_for_the_operator()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.SetLeaseFenceAsync();
        kit.Facts.Claims = true;
        await kit.PrepareAsync();
        await using var claimKit = await ClaimKit.CreateAsync(kit, fixture);
        var (store, claim) = (claimKit.Store, claimKit.Claim);
        var driver = kit.CreateDriver(claim);
        var ct = TestContext.Current.CancellationToken;
        await driver.StepAsync(kit.Group, ct);
        var started = await kit.StateAsync();
        started.State.Should().Be(KeyMoveStates.Preparing);
        await kit.Kit.Db.KeyDeleteAsync(store.Key);
        (await store.PendAsync("fm:other", MoveScripts.NewNonce(), "fmt:a>b", "-")).Should().Be(ClaimCodes.Done);
        kit.Kit.Time.Advance(kit.Options.AckStableWindow);

        await driver.StepAsync(kit.Group, ct);

        var held = await kit.StateAsync();
        held.Id.Should().Be(started.Id);
        held.HoldOp.Should().Be("claim_conflict");
        kit.Alerts.Should().Contain(alert => alert.Code == "claim_conflict");
    }

    private static Func<string, StateRecord, LeaseFence, CancellationToken, Task<bool>> CreateSweepStep(
        DriverKit kit, DoneSweep sweep, string first, string second, RedisKey initialPass, RedisKey confirmingPass, long doneAt, bool interrupt)
    {
        var db = kit.Kit.Db;
        var progressed = false;
        var insertHoldAtConfirmation = !interrupt;
        return StepAsync;

        async Task<bool> StepAsync(string group, StateRecord current, LeaseFence fence, CancellationToken cancellationToken)
        {
            if (!progressed)
            {
                await db.KeyDeleteAsync(first);
                progressed = true;
                ThrowAfterFirstBatch(interrupt);
            }

            if (await sweep.WorkAsync(group, current, cancellationToken) is { Units.Count: > 0 } work)
            {
                if (work.Phase == DoneSweep.Replica)
                {
                    await db.KeyDeleteAsync(second);
                }

                var pass = work.Phase == DoneSweep.Replica ? initialPass : confirmingPass;
                await db.StringSetAsync(pass, PassRecord.Text(current.Id, current.Ep, kit.Kit.Time.GetElapsedTime(doneAt).Ticks, 0, "test-unit", work.Plan));
            }

            if (insertHoldAtConfirmation && await db.KeyExistsAsync(confirmingPass))
            {
                (await kit.Kit.Store.SetHoldAsync(group, HoldKind.Operator, "operator note")).Should().BeTrue();
                insertHoldAtConfirmation = false;
            }

            return await sweep.CompleteAsync(group, current, fence, cancellationToken);
        }
    }

    private static void ThrowAfterFirstBatch(bool interrupt)
    {
        if (interrupt)
        {
            throw new TimeoutException("the first batch completed before Redis became unavailable");
        }
    }

    private async Task CheckRemovalAfterSweepAsync(bool interrupt)
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.SetLeaseFenceAsync();
        await using var claimKit = await ClaimKit.CreateAsync(kit, fixture);
        var ct = TestContext.Current.CancellationToken;
        await kit.PrepareAsync();
        var group = kit.Group;
        var token = MoveScripts.NewNonce();
        var field = $"rt:{group}";
        var off = await kit.StateAsync();
        await kit.Kit.Scripts.FieldsAsync(kit.Kit.StateKey, off.Id, [(StateFields.State, KeyMoveStates.Done), (StateFields.Claim, token)], [], kit.Fence);
        var state = await kit.StateAsync();
        await kit.Kit.Scripts.ControlSyncAsync(kit.Kit.Names.Control(group, 0), state.ToControlRecord([]));
        var first = $"{group}:residue:1";
        var second = $"{group}:residue:2";
        var db = kit.Kit.Db;
        await db.StringSetAsync([new(first, "one"), new(second, "two")]);
        var doneAt = kit.Kit.Time.GetTimestamp();
        var units = new MultiplexerScanUnits(() => claimKit.Connection);
        var sweep = new DoneSweep(units, kit.Kit.Topology, db, kit.Kit.Names, new FakeKeySpace("std", $"{group}:residue:"), kit.Kit.Options, kit.Kit.Time);
        var unit = (await units.ListAsync(ct)).Single();
        var initialPass = kit.Kit.Names.UnitPass(group, unit.Id, DoneSweep.Replica, state.Ep);
        var confirmingPass = kit.Kit.Names.UnitPass(group, unit.Id, DoneSweep.Confirm, state.Ep);
        try
        {
            var removal = new GroupRemoval(kit.Kit.Store, kit.Kit.Scripts, kit.Kit.Scripts, kit.Kit.Names, claimKit.Claim.DropAsync);
            var lag = kit.Kit.Options.ReplicaLagMax;
            var step = CreateSweepStep(kit, sweep, first, second, initialPass, confirmingPass, doneAt, interrupt);
            var driver = kit.CreateDriver(claimKit.Claim, step);
            await driver.StepAsync(group, ct);

            (await db.KeyExistsAsync(first)).Should().BeFalse();
            (await db.KeyExistsAsync(second)).Should().Be(interrupt);
            (await db.KeyExistsAsync(initialPass)).Should().Be(!interrupt);
            (await kit.StateAsync()).Swept.Should().BeEmpty();
            (await claimKit.Store.ReadAsync()).Moves[field].Status.Should().Be(ClaimGrammar.Open);
            (await removal.RemoveGroupAsync(group, kit.Fence, ct)).Should().Be(RemoveOutcome.NotApplicable);

            if (interrupt)
            {
                await driver.StepAsync(group, ct);
                (await db.KeyExistsAsync(initialPass)).Should().BeTrue();
            }

            kit.Kit.Time.Advance(lag - TimeSpan.FromTicks(1));
            await driver.StepAsync(group, ct);
            (await db.KeyExistsAsync(confirmingPass)).Should().BeFalse();
            (await kit.StateAsync()).Swept.Should().BeEmpty();

            kit.Kit.Time.Advance(TimeSpan.FromTicks(1));
            if (interrupt)
            {
                kit.Kit.Topology.Wait = (_, _) => 0;
                await driver.StepAsync(group, ct);
                (await kit.StateAsync()).Swept.Should().BeEmpty("the source barrier failed");

                var previousWaits = kit.Kit.Topology.Waits;
                kit.Kit.Topology.Wait = (_, count) => count == previousWaits + 1 ? 1 : 0;
                await driver.StepAsync(group, ct);
                (await kit.StateAsync()).Swept.Should().Be(state.Id, "the state barrier wrote the marker before its WAIT failed");
                await driver.StepAsync(group, ct);
                (await claimKit.Store.ReadAsync()).Moves[field].Status.Should().Be(ClaimGrammar.Open);
                (await removal.RemoveGroupAsync(group, kit.Fence, ct)).Should().Be(RemoveOutcome.ClaimDropFailed);

                kit.Kit.Topology.Wait = (_, _) => 1;
            }
            else
            {
                await driver.StepAsync(group, ct);
                (await kit.StateAsync()).Swept.Should().BeEmpty();
                (await kit.StateAsync()).HoldOp.Should().Be("operator note");
                (await kit.Kit.Store.ClearHoldAsync(group, HoldKind.Operator)).Should().BeTrue();
            }

            await driver.StepAsync(group, ct);
            await driver.StepAsync(group, ct);

            (await db.KeyExistsAsync(second)).Should().BeFalse();
            (await db.KeyExistsAsync(confirmingPass)).Should().BeTrue();
            (await kit.StateAsync()).Swept.Should().Be(state.Id);
            (await claimKit.Store.ReadAsync()).Moves[field].Status.Should().Be(ClaimGrammar.Closed);
            (await removal.RemoveGroupAsync(group, kit.Fence, ct)).Should().Be(RemoveOutcome.Removed);
        }
        finally
        {
            await db.KeyDeleteAsync([first, second, initialPass, confirmingPass]);
        }
    }

    private sealed class ClaimKit(ConnectionMultiplexer connection, IDatabase stateDatabase, ClaimStore store, RouterMoveClaim claim) : IAsyncDisposable
    {
        public ConnectionMultiplexer Connection => connection;

        public ClaimStore Store => store;

        public RouterMoveClaim Claim => claim;

        public static async Task<ClaimKit> CreateAsync(DriverKit kit, RedisContainerFixture fixture)
        {
            var config = ConfigurationOptions.Parse(fixture.ConnectionString);
            config.AllowAdmin = true;
            var connection = await ConnectionMultiplexer.ConnectAsync(config);
            var db = connection.GetDatabase();
            var state = kit.Kit;
            var store = new ClaimStore(db, state.Names.Claim(kit.Group), true, fixture.ServerVersion);
            var tokens = new StateAcquisitionTokens(state.Scripts, state.Db, state.Names.State);
            return new ClaimKit(connection, state.Db, store, new RouterMoveClaim(store, state.Db, tokens, state.Options, state.Time));
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                await stateDatabase.KeyDeleteAsync(store.Key);
            }
            finally
            {
                await connection.DisposeAsync();
            }
        }
    }
}
