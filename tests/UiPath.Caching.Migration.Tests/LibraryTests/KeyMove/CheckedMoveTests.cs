using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class CheckedMoveTests(RedisContainerFixture fixture)
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_per_command_failure_after_the_effect_is_unknown_pending_and_holds_the_group(bool useScripts)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var keys = await SeedAsync(env);
        var names = new MoveKeyNames(string.Empty, env.KeyPrefix, false);
        var state = names.State("group");
        var store = new StateStore(env.Db, names, env.Scripts, null!, clock);
        await env.Db.HashSetAsync(state, StateFields.State, KeyMoveStates.Copying);
        try
        {
            var alerts = new List<KeyMoveAlert>();
            var database = FailingAfterEffect(env.Db, useScripts, clock);
            var mover = new CheckedMove(new MoveScripts(database, useScripts, env.ServerVersion), store, RecordSide.Src, alerts.Add);
            var result = await mover.ApplyAsync("group", keys, Expected(), "new", MoveScripts.NoExpiry, "token", cancellationToken: TestContext.Current.CancellationToken);

            result.Should().Be(CheckedMoveOutcome.Unknown);
            (await env.Db.StringGetAsync(keys.Data)).Should().Be((RedisValue)"new");
            (await env.Db.SetContainsAsync(keys.Tokens, "token")).Should().BeFalse();
            var hold = await env.Db.HashGetAsync(state, StateFields.HoldAuto);
            hold.ToString().Should().StartWith("contract_broken:").And.Contain("SADD");
            (await env.Db.HashGetAsync(state, StateFields.ContractPendingPrefix + "token")).Should().Be((RedisValue)keys.Data.ToString());
            alerts.Should().ContainSingle(a => a.Code == "move_contract_broken" && a.Group == "group");

            await store.SetHoldAsync("group", HoldKind.Automatic, "canary");
            await store.ClearAutomaticHoldAsync("group", null);
            (await env.Db.HashGetAsync(state, StateFields.HoldAuto)).Should().Be(hold);
        }
        finally
        {
            await env.Db.KeyDeleteAsync(state);
        }
    }

    [Theory]
    [InlineData("control")]
    [InlineData("fence")]
    [InlineData("data")]
    [InlineData("marker")]
    [InlineData("tokens")]
    public async Task An_interfering_write_to_any_checked_key_aborts_exec_without_applying_the_effect(string changed)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts: false);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var keys = await SeedAsync(env);
        var watched = changed switch
        {
            "control" => keys.Control,
            "fence" => keys.Fence,
            "data" => keys.Data,
            "tokens" => keys.Tokens,
            _ => keys.Marker,
        };
        await using var harness = await WatchAbortHarness.CreateAsync(env, fixture.ConnectionString, toForce: 1, watched: watched, touch: db =>
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            return changed switch
            {
                "control" => db.HashSetAsync(watched, StateFields.Id, "conflict"),
                "tokens" => db.SetAddAsync(watched, "token"),
                _ => db.StringSetAsync(watched, "conflict"),
            };
        });
        var writer = new MoveScripts(harness.Database, false, env.ServerVersion);

        var result = await writer.CheckedEffectAsync(keys, Expected(), "new", MoveScripts.NoExpiry, "token", cancellationToken: TestContext.Current.CancellationToken);

        result.Should().Be(new CheckedMoveResult(changed == "tokens" ? CheckedMoveOutcome.AlreadyApplied : CheckedMoveOutcome.Refused));
        harness.Aborted.Should().Be(1);
        (await env.Db.SetContainsAsync(keys.Tokens, "token")).Should().Be(changed == "tokens");
        (await env.Db.StringGetAsync(keys.Data)).Should().Be((RedisValue)(changed == "data" ? "conflict" : "old"));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_data_effect_and_its_token_land_together_with_stable_acl(bool useScripts)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var keys = await SeedAsync(env);
        var token = clock.GetUtcNow().ToUnixTimeMilliseconds().ToString(System.Globalization.CultureInfo.InvariantCulture);

        var result = await env.Scripts.CheckedEffectAsync(keys, Expected(), "new", MoveScripts.NoExpiry, token, cancellationToken: TestContext.Current.CancellationToken);

        result.Should().Be(new CheckedMoveResult(CheckedMoveOutcome.Applied));
        (await env.Db.SetContainsAsync(keys.Tokens, token)).Should().BeTrue();
        (await env.Db.StringGetAsync(keys.Data)).Should().Be((RedisValue)"new");
    }

    [Fact]
    public async Task A_broken_contract_pauses_even_a_transition_already_in_progress()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var state = PlannerKit.State("S3", durable: false);
        var input = PlannerKit.Input(state, conflict: "commit_mismatch");
        (await StepPlanner.DecideAsync(input, PlannerKit.Defaults)).Kind.Should().Be(StepKind.Resume);
        clock.Advance(TimeSpan.FromMinutes(1));
        var reason = StateFields.ContractHoldPrefix + "Src: SADD failed";
        var plan = await StepPlanner.DecideAsync(input with { State = state with { HoldAuto = reason }, Now = clock.GetUtcNow() }, PlannerKit.Defaults);

        plan.Kind.Should().Be(StepKind.None);
        plan.AutoHoldClear.Should().BeFalse();
        plan.AlertList.Should().Equal(new StageAlert("held", "auto:" + reason));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task A_failed_hold_write_keeps_the_local_hold_and_alerts_before_return_or_cancellation(bool cancel, bool keyless)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts: true);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var keys = await SeedAsync(env);
        var names = new MoveKeyNames(string.Empty, env.KeyPrefix, false);
        var fault = cancel ? (Exception)new OperationCanceledException("shutdown") : new ObjectDisposedException("state connection");
        var stateDb = InterceptingProxy.Wrap(env.Db, (method, _) => method.Name == nameof(IDatabase.ScriptEvaluateAsync)
            ? Task.FromException<RedisResult>(fault)
            : InterceptingProxy.Proceed);
        var stateScripts = new MoveScripts(stateDb, true, env.ServerVersion);
        var stateReader = Substitute.For<IDatabase>();
        stateReader.HashGetAllAsync(names.State("group"), CommandFlags.DemandMaster)
            .Returns([new(StateFields.State, KeyMoveStates.Copying), new(StateFields.Ep, 1), new(StateFields.Id, "id")]);
        var store = new StateStore(stateReader, names, stateScripts, null!, clock);
        var commands = new StageCommands(store, stateScripts, names);
        var alerts = new List<KeyMoveAlert>();
        var broken = keyless
            ? RefusingExec(env.Db, "EXECABORT queue refused")
            : FailingAfterEffect(env.Db, useScripts: true, clock);
        var mover = new CheckedMove(new MoveScripts(broken, !keyless, env.ServerVersion), store, RecordSide.Src, alerts.Add);
        var attempt = mover.ApplyAsync("group", keys, Expected(), "new", MoveScripts.NoExpiry, "token", cancellationToken: TestContext.Current.CancellationToken);
        if (cancel)
        {
            var actual = await FluentActions.Awaiting(() => attempt).Should().ThrowAsync<OperationCanceledException>();
            actual.Which.Should().BeSameAs(fault);
        }
        else
        {
            (await attempt).Should().Be(keyless ? CheckedMoveOutcome.Refused : CheckedMoveOutcome.Unknown);
        }

        alerts.Should().ContainSingle(a => a.Code == "move_contract_broken" &&
            a.Detail.Contains("hold write failed", StringComparison.Ordinal));
        (await store.ReadAsync("group", TestContext.Current.CancellationToken))!.HasContractHold.Should().BeTrue();
        if (!keyless)
        {
            alerts[0].Detail.Should().Contain(keys.Data.ToString());
            var refusal = await commands.ResumeAsync("group", TestContext.Current.CancellationToken);
            refusal.Resumed.Should().BeFalse();
            refusal.PendingKeys.Should().Equal(keys.Data.ToString());
            refusal.Detail.Should().Contain("pending");
        }
    }

    [Theory]
    [InlineData("EXECABORT Transaction discarded because of previous errors", false)]
    [InlineData("NOPERM User mover has no permissions to run the 'exec' command", false)]
    [InlineData("NOPERM User mover has no permissions to run the 'multi' command", false)]
    [InlineData("ERR EXEC without MULTI", true)]
    public async Task An_exec_error_holds_and_distinguishes_confirmed_nonwrites(string failure, bool uncertain)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts: false);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var keys = await SeedAsync(env);
        var names = new MoveKeyNames(string.Empty, env.KeyPrefix, false);
        var state = names.State("group");
        await env.Db.HashSetAsync(state, StateFields.State, KeyMoveStates.Copying);
        try
        {
            var database = RefusingExec(env.Db, failure);
            var store = new StateStore(env.Db, names, env.Scripts, null!, clock);
            var alerts = new List<KeyMoveAlert>();
            var mover = new CheckedMove(new MoveScripts(database, false, env.ServerVersion), store, RecordSide.Dst, alerts.Add);
            clock.Advance(TimeSpan.FromSeconds(1));

            (await mover.ApplyAsync("group", keys, Expected(), "new", MoveScripts.NoExpiry, "token", cancellationToken: TestContext.Current.CancellationToken))
                .Should().Be(uncertain ? CheckedMoveOutcome.Unknown : CheckedMoveOutcome.Refused);
            (await env.Db.StringGetAsync(keys.Data)).Should().Be((RedisValue)"old");
            (await env.Db.SetContainsAsync(keys.Tokens, "token")).Should().BeFalse();
            (await env.Db.HashGetAsync(state, StateFields.ContractPendingPrefix + "token")).IsNull.Should().Be(!uncertain);
            (await env.Db.HashGetAsync(state, StateFields.HoldAuto)).ToString().Should().Contain(failure);
            alerts.Should().ContainSingle(a => a.Code == "move_contract_broken" && a.Detail.Contains(failure, StringComparison.Ordinal));

            if (!uncertain)
            {
                (await new StageCommands(store, env.Scripts, names).ResumeAsync("group", TestContext.Current.CancellationToken)).Resumed.Should().BeTrue();
            }
        }
        finally
        {
            await env.Db.KeyDeleteAsync(state);
        }
    }

    [Fact]
    public async Task Watch_contention_backs_off_and_returns_busy_without_an_alert()
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts: false);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var keys = await SeedAsync(env);
        await using var aborts = await WatchAbortHarness.CreateAsync(env, fixture.ConnectionString, toForce: MoveScripts.CheckedWatchAttempts);
        var store = new StateStore(env.Db, new MoveKeyNames(string.Empty, env.KeyPrefix, false), env.Scripts, null!, clock);
        var alerts = new List<KeyMoveAlert>();
        var mover = new CheckedMove(new MoveScripts(aborts.Database, false, env.ServerVersion), store, RecordSide.Src, alerts.Add, clock);
        var pending = mover.ApplyAsync("g", keys, Expected(), "new", MoveScripts.NoExpiry, "token", cancellationToken: TestContext.Current.CancellationToken);
        for (var retry = 0; retry < MoveScripts.CheckedWatchAttempts - 1; retry++)
        {
            await clock.WhenTimersCreatedAsync(retry);
            clock.NextTimerDueIn.Should().BeGreaterThan(TimeSpan.Zero);
            clock.Advance(clock.NextTimerDueIn);
        }

        (await pending).Should().Be(CheckedMoveOutcome.Busy);
        aborts.Aborted.Should().Be(MoveScripts.CheckedWatchAttempts);
        aborts.Aborted.Should().BeGreaterThan(MoveScripts.MaxWatchAborts);
        alerts.Should().BeEmpty();
        (await env.Db.StringGetAsync(keys.Data)).Should().Be((RedisValue)"old");
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task A_transport_failure_after_sending_returns_unknown_and_keeps_the_key_pending(bool script, bool timeout)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, script);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var names = new MoveKeyNames(string.Empty, env.KeyPrefix, false);
        var keys = await SeedAsync(env);
        var state = names.State("group");
        await env.Db.HashSetAsync(state, StateFields.State, KeyMoveStates.Copying);
        try
        {
            Exception failure = timeout
                ? new RedisTimeoutException(CommandFlags.None, "reply lost", CommandStatus.Sent)
                : new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "reply lost", null, CommandStatus.Sent);
            var db = script ? InterceptingProxy.Wrap(env.Db, (method, _) => method.Name == nameof(IDatabase.ScriptEvaluateAsync)
                ? Task.FromException<RedisResult>(failure) : InterceptingProxy.Proceed) : RefusingExec(env.Db, failure);
            var alerts = new List<KeyMoveAlert>();
            var store = new StateStore(env.Db, names, env.Scripts, null!, clock);
            var mover = new CheckedMove(new MoveScripts(db, script, env.ServerVersion), store, RecordSide.Src, alerts.Add, clock);
            clock.Advance(TimeSpan.FromSeconds(1));

            (await mover.ApplyAsync("group", keys, Expected(), "new", MoveScripts.NoExpiry, "token", cancellationToken: TestContext.Current.CancellationToken)).Should().Be(CheckedMoveOutcome.Unknown);
            (await env.Db.HashGetAsync(state, StateFields.ContractPendingPrefix + "token")).Should().Be((RedisValue)keys.Data.ToString());
            alerts.Should().ContainSingle();
        }
        finally
        {
            await env.Db.KeyDeleteAsync(state);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_repeated_token_is_distinct_from_a_precondition_mismatch(bool useScripts)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var keys = await SeedAsync(env);
        await env.Db.SetAddAsync(keys.Tokens, "prior");
        await env.Db.StringSetAsync(keys.Data, "already written");
        (await env.Scripts.CheckedEffectAsync(keys, Expected(), "new", MoveScripts.NoExpiry, "prior", clock, cancellationToken: TestContext.Current.CancellationToken))
            .Should().Be(new CheckedMoveResult(CheckedMoveOutcome.AlreadyApplied));
        (await env.Scripts.CheckedEffectAsync(keys, Expected(), "new", MoveScripts.NoExpiry, "other", clock, cancellationToken: TestContext.Current.CancellationToken))
            .Should().Be(new CheckedMoveResult(CheckedMoveOutcome.Refused));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_write_that_was_never_sent_leaves_no_intent(bool useScripts)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var ct = TestContext.Current.CancellationToken;
        var names = new MoveKeyNames(string.Empty, env.KeyPrefix, false);
        var journal = new ContractJournal((env.Db, env.Scripts, names), (env.Db, env.Scripts, names));
        var store = new StateStore(env.Db, names, env.Scripts, null!, clock, journal);
        var keys = await SeedAsync(env);
        const string group = "not-sent";
        var failure = new RedisTimeoutException(CommandFlags.None, "not sent", CommandStatus.WaitingToBeSent);
        var db = useScripts
            ? InterceptingProxy.Wrap(env.Db, (method, _) => method.Name == nameof(IDatabase.ScriptEvaluateAsync)
                ? Task.FromException<RedisResult>(failure) : InterceptingProxy.Proceed)
            : RefusingExec(env.Db, failure);
        var failed = new CheckedMove(new MoveScripts(db, useScripts, env.ServerVersion), store, RecordSide.Src, _ => { }, clock);
        var healthy = new CheckedMove(env.Scripts, store, RecordSide.Src, _ => { }, clock);
        try
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            await FluentActions.Awaiting(() => healthy.ApplyAsync(group, keys, Expected(), "new", 0, "invalid", cancellationToken: ct))
                .Should().ThrowAsync<ArgumentOutOfRangeException>();
            (await journal.ReadAsync(group, ct)).Should().BeEmpty();
            await FluentActions.Awaiting(() => failed.ApplyAsync(group, keys, Expected(), "new", MoveScripts.NoExpiry, "attempt", cancellationToken: ct))
                .Should().ThrowAsync<RedisTimeoutException>();
            (await journal.ReadAsync(group, ct)).Should().BeEmpty();
            (await healthy.ApplyAsync(group, keys, Expected(), "new", MoveScripts.NoExpiry, "attempt", cancellationToken: ct))
                .Should().Be(CheckedMoveOutcome.Applied);
        }
        finally
        {
            await env.Db.KeyDeleteAsync([names.ContractJournal(group), names.ContractTokens(group)]);
        }
    }

    [Fact]
    public async Task Cancelling_watch_backoff_leaves_no_intent()
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts: false);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var ct = TestContext.Current.CancellationToken;
        var names = new MoveKeyNames(string.Empty, env.KeyPrefix, false);
        var journal = new ContractJournal((env.Db, env.Scripts, names), (env.Db, env.Scripts, names));
        var store = new StateStore(env.Db, names, env.Scripts, null!, clock, journal);
        var keys = await SeedAsync(env);
        await using var aborts = await WatchAbortHarness.CreateAsync(env, fixture.ConnectionString, toForce: 1);
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var mover = new CheckedMove(new MoveScripts(aborts.Database, false, env.ServerVersion), store, RecordSide.Src, _ => { }, clock);
        const string group = "cancel";
        try
        {
            var attempt = mover.ApplyAsync(group, keys, Expected(), "new", MoveScripts.NoExpiry, "attempt", cancellationToken: cancel.Token);
            await clock.WhenTimersCreatedAsync(0);
            await cancel.CancelAsync();
            await FluentActions.Awaiting(() => attempt).Should().ThrowAsync<OperationCanceledException>();
            (await journal.ReadAsync(group, ct)).Should().BeEmpty();
        }
        finally
        {
            await env.Db.KeyDeleteAsync([names.ContractJournal(group), names.ContractTokens(group)]);
        }
    }

    [Fact]
    public async Task Lua_precondition_command_errors_refuse_without_a_pending_key()
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts: true);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var keys = await SeedAsync(env);
        clock.Advance(TimeSpan.FromSeconds(1));
        await env.Db.KeyDeleteAsync(keys.Data);
        await env.Db.HashSetAsync(keys.Data, "unexpected", "hash");
        var result = await env.Scripts.CheckedEffectAsync(keys, Expected(), "new", MoveScripts.NoExpiry, "other", clock, cancellationToken: TestContext.Current.CancellationToken);
        result.Outcome.Should().Be(CheckedMoveOutcome.Refused);
        result.ContractError.Should().Contain("GET").And.Contain("WRONGTYPE");
        (await env.Db.SetContainsAsync(keys.Tokens, "other")).Should().BeFalse();

        var names = new MoveKeyNames(string.Empty, env.KeyPrefix, false);
        var group = "g";
        try
        {
            await env.Db.HashSetAsync(names.State(group), StateFields.State, KeyMoveStates.Copying);
            var alerts = new List<KeyMoveAlert>();
            var store = new StateStore(env.Db, names, env.Scripts, null!, clock);
            var move = new CheckedMove(env.Scripts, store, RecordSide.Src, alerts.Add, clock);
            (await move.ApplyAsync(group, keys, Expected(), "new", MoveScripts.NoExpiry, "other", cancellationToken: TestContext.Current.CancellationToken)).Should().Be(CheckedMoveOutcome.Refused);
            alerts.Should().ContainSingle();
            (await env.Db.HashGetAsync(names.State(group), StateFields.ContractPendingPrefix + "other")).IsNull.Should().BeTrue();
        }
        finally
        {
            await env.Db.KeyDeleteAsync(names.State(group));
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_token_set_uses_the_retry_window_and_is_removed_on_completion(bool script)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, script);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var keys = await SeedAsync(env);
        var store = new StateStore(env.Db, new MoveKeyNames(string.Empty, env.KeyPrefix, false), env.Scripts, null!, clock);
        var mover = new CheckedMove(env.Scripts, store, RecordSide.Src, _ => { }, clock, 180_000);
        (await mover.ApplyAsync("group", keys, Expected(), "new", MoveScripts.NoExpiry, "token", cancellationToken: TestContext.Current.CancellationToken)).Should().Be(CheckedMoveOutcome.Applied);
        (await env.Db.KeyTimeToLiveAsync(keys.Tokens))!.Value.Should().BeGreaterThan(TimeSpan.FromMinutes(2)).And.BeLessThanOrEqualTo(TimeSpan.FromMinutes(3));
        clock.Advance(TimeSpan.FromSeconds(1));
        await mover.CompleteAsync([keys.Tokens], TestContext.Current.CancellationToken);
        (await env.Db.KeyExistsAsync(keys.Tokens)).Should().BeFalse();
        (await env.Db.StringGetAsync(keys.Data)).Should().Be("new");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_new_leader_holds_a_half_applied_key_from_the_journal_and_resume_reconciles_it(bool proveToken)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts: proveToken);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var ct = TestContext.Current.CancellationToken;
        var keys = await SeedAsync(env);
        var peerKey = env.Make("peer");
        var names = new MoveKeyNames(string.Empty, env.KeyPrefix, false);
        var peerNames = new MoveKeyNames(string.Empty, env.KeyPrefix + "peer:", false);
        var journal = new ContractJournal((env.Db, env.Scripts, peerNames), (env.Db, env.Scripts, names));
        const string group = "g";
        var state = names.State(group);
        await env.Db.HashSetAsync(state, [new(StateFields.State, KeyMoveStates.Copying), new(StateFields.Ep, 1), new(StateFields.Id, "held")]);
        await env.Db.StringSetAsync(peerKey, "old");
        try
        {
            var broken = FailingAfterEffect(env.Db, proveToken, clock);
            var blockedState = InterceptingProxy.Wrap(env.Db, (method, _) => method.Name is nameof(IDatabase.CreateTransaction) or nameof(IDatabase.ScriptEvaluateAsync)
                ? throw new ObjectDisposedException("state side")
                : InterceptingProxy.Proceed);
            var store = new StateStore(env.Db, names, new MoveScripts(blockedState, proveToken, env.ServerVersion), null!, clock, journal);
            var retries = new List<string>();
            var mover = new CheckedMove(new MoveScripts(broken, proveToken, env.ServerVersion), store, RecordSide.Src, _ => { }, clock);
            (await mover.ApplyAsync(group, keys, Expected(), "new", MoveScripts.NoExpiry, "attempt", peerKey, ct)).Should().Be(CheckedMoveOutcome.Unknown);
            (await env.Db.HashGetAsync(state, StateFields.ContractPendingPrefix + "attempt")).IsNull.Should().BeTrue();

            clock.Advance(TimeSpan.FromSeconds(1));
            var recovered = new StateStore(env.Db, names, env.Scripts, null!, clock, journal);
            (await recovered.ReadAsync(group, ct))!.HasContractHold.Should().BeTrue();
            var otherLeader = new CheckedMove(env.Scripts, recovered, RecordSide.Src, _ => { }, clock);
            var changed = Expected() with { Data = "new" };
            using var busy = new KeyMoveMeterRecorder(KeyMoveTelemetry.CheckedBusyInstrument, group);
            (await otherLeader.ApplyAsync(group, keys, changed, "wrong", MoveScripts.NoExpiry, "another", peerKey, ct)).Should().Be(CheckedMoveOutcome.Busy);
            busy.Measured.Should().Contain(entry => entry.Value == 1 && entry.Tags["reason"] == "journal_pending");
            await recovered.RetryContractHoldsAsync(group, retries.Add, ct);
            retries.Should().BeEmpty();
            (await env.Db.HashGetAsync(state, StateFields.ContractPendingPrefix + "attempt")).Should().Be((RedisValue)keys.Data.ToString());
            var refusal = await recovered.ResumeAsync(group, [HoldKind.Automatic], ct);
            refusal.Resumed.Should().BeFalse();
            refusal.PendingKeys.Should().Equal(keys.Data.ToString());
            refusal.Detail.Should().Contain("pending");

            if (proveToken)
            {
                await env.Db.SetAddAsync(keys.Tokens, "attempt");
            }
            else
            {
                await env.Db.KeyDeleteAsync([keys.Data, peerKey]);
            }

            clock.Advance(TimeSpan.FromSeconds(1));
            (await recovered.ResumeAsync(group, [HoldKind.Automatic], ct)).Resumed.Should().BeTrue();
            (await env.Db.HashGetAsync(state, StateFields.ContractPendingPrefix + "attempt")).IsNull.Should().BeTrue();
            (await journal.ReadAsync(group, ct)).Should().BeEmpty();
            await journal.CompleteAsync(group, ct);
            (await env.Db.KeyExistsAsync(keys.Tokens)).Should().BeFalse();
        }
        finally
        {
            await env.Db.KeyDeleteAsync([state, peerNames.ContractJournal(group), peerNames.ContractTokens(group)]);
        }
    }

    [Fact]
    public async Task Driver_retries_a_local_hold_and_drops_it_with_an_alert_when_state_is_missing()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var names = new MoveKeyNames(string.Empty, "test:", false);
        var db = Substitute.For<IDatabase>();
        var state = new HashEntry[] { new(StateFields.State, KeyMoveStates.Copying), new(StateFields.Ep, 1), new(StateFields.Id, "id") };
        db.HashGetAllAsync(names.State("g"), CommandFlags.DemandMaster).Returns(state);
        var tries = 0;
        db.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), CommandFlags.DemandMaster).Returns(_ =>
        {
            tries++;
            return clock.GetUtcNow() < DateTimeOffset.UnixEpoch.AddMinutes(2)
                ? Task.FromException<RedisResult>(new ObjectDisposedException("previous state connection"))
                : Task.FromResult(RedisResult.Create(0));
        });
        var scripts = new MoveScripts(db, true, new Version(7, 4));
        var store = new StateStore(db, names, scripts, null!, clock);
        var ct = TestContext.Current.CancellationToken;
        var alerts = new List<KeyMoveAlert>();
        var services = new StageDriverServices(store, scripts, names, null!, null!, null!, null!, null!, new FakeMoveClaim(), null!, null!, _ => true, Alert: alerts.Add);
        var driver = new StageDriver(services, new StageDriverOptions(), new KeyMoveStateOptions(), null!, new ViewStability(clock), clock);
        await FluentActions.Awaiting(() => store.HoldBrokenContractAsync("g", StateFields.ContractHoldPrefix + "test", "token", null))
            .Should().ThrowAsync<ObjectDisposedException>();
        (await store.ReadAsync("g", ct))!.HasContractHold.Should().BeTrue();

        db.HashGetAllAsync(names.State("g"), CommandFlags.DemandMaster).Returns([]);
        clock.Advance(TimeSpan.FromMinutes(1));
        (await driver.StepAsync("g", ct)).Should().BeNull();
        clock.Advance(TimeSpan.FromMinutes(1));
        (await driver.StepAsync("g", ct)).Should().BeNull();
        clock.Advance(TimeSpan.FromMinutes(1));
        (await driver.StepAsync("g", ct)).Should().BeNull();
        tries.Should().Be(3);
        alerts.Should().ContainSingle(alert => alert.Detail.Contains("still unconfirmed", StringComparison.Ordinal));
        alerts.Should().ContainSingle(alert => alert.Detail.Contains("state is missing", StringComparison.Ordinal));
        db.HashGetAllAsync(names.State("g"), CommandFlags.DemandMaster).Returns(state);
        (await store.ReadAsync("g", ct))!.HasContractHold.Should().BeFalse();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_peer_uses_configured_connection_hooks_and_is_opened_again_after_a_connect_failure(bool fail)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts: true);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var options = ConfigurationOptions.Parse(fixture.ConnectionString);
        var failing = fail;
        var called = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        options.BeforeSocketConnect = (_, _, _) =>
        {
            called.TrySetResult();
            if (Volatile.Read(ref failing))
            {
                throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "peer connect failed", null, CommandStatus.WaitingToBeSent);
            }
        };
        var ct = TestContext.Current.CancellationToken;
        var attempt = SideProbe.ProbeAsync(env.Db, env.KeyPrefix, env.KeyPrefix + "*", timeProvider: clock, peerOptions: options, cancellationToken: ct);
        (await Task.WhenAny(called.Task, attempt).WaitAsync(ct)).Should().BeSameAs(called.Task);
        if (fail)
        {
            await clock.WhenTimersCreatedAsync(0);
            clock.Advance(TimeSpan.FromSeconds(2));

            // The second timer is the pause before the next try, which can connect.
            await clock.WhenTimersCreatedAsync(1);
            Volatile.Write(ref failing, false);
            clock.Advance(TimeSpan.FromSeconds(1));
        }

        var caps = await attempt;
        caps.Scripts.Should().BeTrue("a failed connection says nothing about the scripts of the server");
        caps.WatchedTransactions.Should().BeTrue();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Resume_refuses_atomically_and_names_every_unreconciled_key(bool useScripts)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var names = new MoveKeyNames(string.Empty, env.KeyPrefix, false);
        var state = names.State("group");
        var store = new StateStore(env.Db, names, env.Scripts, null!, clock);
        var commands = new StageCommands(store, env.Scripts, names);
        await env.Db.HashSetAsync(state, StateFields.State, KeyMoveStates.Copying);
        try
        {
            await commands.HoldAsync("group", "investigating");
            await store.HoldBrokenContractAsync("group", "contract_broken:source", "first", "a:key");
            clock.Advance(TimeSpan.FromSeconds(1));
            await store.HoldBrokenContractAsync("group", "contract_broken:destination", "second", "b:key");

            var refusal = await commands.ResumeAsync("group", TestContext.Current.CancellationToken);
            refusal.Resumed.Should().BeFalse();
            refusal.PendingKeys.Should().Equal("a:key", "b:key");
            refusal.Detail.Should().Contain("pending");
            (await env.Db.HashGetAsync(state, StateFields.HoldOp)).Should().Be((RedisValue)"investigating");
            (await env.Db.HashGetAsync(state, StateFields.HoldAuto)).Should().Be((RedisValue)"contract_broken:destination");
        }
        finally
        {
            await env.Db.KeyDeleteAsync(state);
        }
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task Release_clears_the_operator_hold_and_never_the_hold_of_a_broken_contract(bool useScripts, bool operatorHold)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts);
        var names = new MoveKeyNames(string.Empty, env.KeyPrefix, false);
        var state = names.State("group");
        var store = new StateStore(env.Db, names, env.Scripts, null!, new ManualTimeProvider(fixture.TimeOrigin));
        var commands = new StageCommands(store, env.Scripts, names);
        await env.Db.HashSetAsync(state, StateFields.State, KeyMoveStates.Copying);
        try
        {
            if (operatorHold)
            {
                await commands.HoldAsync("group", "investigating");
            }

            await store.HoldBrokenContractAsync("group", "contract_broken:source", "first", "a:key");

            var released = await commands.ReleaseHoldAsync("group", TestContext.Current.CancellationToken);
            var resumed = await commands.ResumeAsync("group", TestContext.Current.CancellationToken);

            released.Resumed.Should().BeTrue();
            released.PendingKeys.Should().BeEmpty();
            released.Detail.Should().BeNull();
            (await env.Db.HashExistsAsync(state, StateFields.HoldOp)).Should().BeFalse();
            (await env.Db.HashGetAsync(state, StateFields.HoldAuto)).Should().Be((RedisValue)"contract_broken:source");
            (await env.Db.HashGetAsync(state, StateFields.ContractPendingPrefix + "first")).Should().Be((RedisValue)"a:key");
            resumed.Resumed.Should().BeFalse("the pending key still blocks Resume");
        }
        finally
        {
            await env.Db.KeyDeleteAsync(state);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Release_keeps_the_operator_hold_until_a_recovery_is_published(bool useScripts)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts);
        var names = new MoveKeyNames(string.Empty, env.KeyPrefix, false);
        var state = names.State("group");
        var store = new StateStore(env.Db, names, env.Scripts, null!, new ManualTimeProvider(fixture.TimeOrigin));
        var commands = new StageCommands(store, env.Scripts, names);
        await env.Db.HashSetAsync(state, [new(StateFields.Id, "id"), new(StateFields.RecoveryHoldIdentity, "id"), new(StateFields.HoldOp, "reassert")]);
        try
        {
            var released = await commands.ReleaseHoldAsync("group", TestContext.Current.CancellationToken);

            released.Resumed.Should().BeFalse();
            released.Detail.Should().Contain("recovery");
            (await env.Db.HashGetAsync(state, StateFields.HoldOp)).Should().Be((RedisValue)"reassert");
        }
        finally
        {
            await env.Db.KeyDeleteAsync(state);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Resume_reports_a_journal_outage_with_or_without_known_pending_keys(bool hasPendingKey)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts: true);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var names = new MoveKeyNames(string.Empty, env.KeyPrefix, false);
        var group = "g";
        var state = names.State(group);
        var unavailable = InterceptingProxy.Wrap(env.Db, (method, _) => method.Name == nameof(IDatabase.HashScanAsync)
            ? throw new ObjectDisposedException("old source connection")
            : InterceptingProxy.Proceed);
        var journal = new ContractJournal((unavailable, env.Scripts, names), (env.Db, env.Scripts, names));
        var store = new StateStore(env.Db, names, env.Scripts, null!, clock, journal);
        await env.Db.HashSetAsync(state,
        [
            new(StateFields.State, KeyMoveStates.Copying),
            new(StateFields.Ep, 1),
            new(StateFields.Id, MoveTestEnvironment.Id),
            new(StateFields.HoldAuto, StateFields.ContractHoldPrefix + "test"),
        ]);
        try
        {
            if (hasPendingKey)
            {
                await env.Db.HashSetAsync(state, StateFields.ContractPendingPrefix + "attempt", "affected");
            }

            clock.Advance(TimeSpan.FromSeconds(1));
            var result = await store.ResumeAsync(group, [HoldKind.Automatic], TestContext.Current.CancellationToken);
            result.Resumed.Should().BeFalse();
            result.PendingKeys.Should().Equal(hasPendingKey ? ["affected"] : []);
            result.Detail.Should().Contain("Restore both move connections");
            (await env.Db.HashGetAsync(state, StateFields.HoldAuto)).IsNull.Should().BeFalse();
        }
        finally
        {
            await env.Db.KeyDeleteAsync(state);
        }
    }

    [Fact]
    public async Task Resume_explains_a_state_connection_outage()
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts: true);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var names = new MoveKeyNames(string.Empty, env.KeyPrefix, false);
        var down = InterceptingProxy.Wrap(env.Db, (method, _) => method.Name == nameof(IDatabase.ScriptEvaluateAsync)
            ? throw new RedisTimeoutException(CommandFlags.None, "state connection down", CommandStatus.WaitingToBeSent)
            : InterceptingProxy.Proceed);
        var store = new StateStore(env.Db, names, new MoveScripts(down, true, env.ServerVersion), null!, clock);

        clock.Advance(TimeSpan.FromSeconds(1));
        var result = await store.ResumeAsync("group", [HoldKind.Automatic], TestContext.Current.CancellationToken);

        result.Resumed.Should().BeFalse();
        result.PendingKeys.Should().BeEmpty();
        result.Detail.Should().Contain("state connection");
    }

    [Fact]
    public async Task A_pending_key_inserted_before_watch_prevents_resume_even_if_the_hash_length_is_unchanged()
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts: false);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var names = new MoveKeyNames(string.Empty, env.KeyPrefix, false);
        var state = names.State("group");
        await env.Db.HashSetAsync(state, [new(StateFields.HoldAuto, "contract_broken:source"), new("other", "value")]);
        try
        {
            var inserted = false;
            var db = InterceptingProxy.Wrap(env.Db, (method, _) => method.Name == nameof(IDatabase.CreateTransaction)
                ? InterceptTransaction(env.Db.CreateTransaction())
                : InterceptingProxy.Proceed);
            var scripts = new MoveScripts(db, false, env.ServerVersion);
            var store = new StateStore(env.Db, names, scripts, null!, clock);
            var commands = new StageCommands(store, scripts, names);
            var result = await commands.ResumeAsync("group", TestContext.Current.CancellationToken);
            result.PendingKeys.Should().Equal("late:key");
            result.Detail.Should().Contain("pending");
            (await env.Db.HashGetAsync(state, StateFields.HoldAuto)).Should().Be((RedisValue)"contract_broken:source");

            ITransaction InterceptTransaction(ITransaction transaction) =>
                InterceptingProxy.Wrap(transaction, (method, _) => method.Name == nameof(ITransaction.ExecuteAsync)
                    ? InsertThenExecuteAsync(transaction)
                    : InterceptingProxy.Proceed);

            async Task<bool> InsertThenExecuteAsync(ITransaction transaction)
            {
                if (!inserted)
                {
                    inserted = true;
                    clock.Advance(TimeSpan.FromSeconds(1));
                    await env.Db.HashDeleteAsync(state, "other");
                    await env.Db.HashSetAsync(state, StateFields.ContractPendingPrefix + "late", "late:key");
                }

                return await transaction.ExecuteAsync(CommandFlags.DemandMaster);
            }
        }
        finally
        {
            await env.Db.KeyDeleteAsync(state);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_real_acl_revoke_after_preflight_holds_the_group(bool useScripts)
    {
        var endpoint = Environment.GetEnvironmentVariable("MOVE_CONTRACT_ACL_REDIS");
        Assert.SkipUnless(endpoint is { Length: > 0 }, "Set MOVE_CONTRACT_ACL_REDIS to a disposable Redis server.");
        await using var disposable = new RedisContainerFixture();
        await disposable.InitializeAsync(endpoint!, async options => await ConnectionMultiplexer.ConnectAsync(options));
        await using var env = await MoveTestEnvironment.CreateAsync(disposable, useScripts, allowAdmin: true);
        var clock = new ManualTimeProvider(disposable.TimeOrigin);
        var keys = await SeedAsync(env);
        var names = new MoveKeyNames(string.Empty, env.KeyPrefix, false);
        var state = names.State("group");
        var user = $"move-test-{Guid.NewGuid():N}";
        var server = env.Mux.GetServer(env.Mux.GetEndPoints()[0]);
        var store = new StateStore(env.Db, names, env.Scripts, null!, clock);
        await env.Db.HashSetAsync(state, StateFields.State, KeyMoveStates.Copying);
        await server.ExecuteAsync("ACL", "SETUSER", user, "on", ">move-contract-test", "~*", "&*", "+@all");
        try
        {
            await using var limited = await ConnectionMultiplexer.ConnectAsync($"{endpoint},user={user},password=move-contract-test");
            var data = limited.GetDatabase();
            var caps = await SideProbe.ProbeAsync(data, env.KeyPrefix, env.KeyPrefix + "*", timeProvider: clock, peerOptions: ConfigurationOptions.Parse($"{endpoint},user={user},password=move-contract-test"), cancellationToken: TestContext.Current.CancellationToken);
            caps.Failures("src").Should().BeEmpty();
            caps.Scripts.Should().BeTrue();
            caps.WatchedTransactions.Should().BeTrue();
            clock.Advance(TimeSpan.FromSeconds(1));
            await server.ExecuteAsync("ACL", "SETUSER", user, "-sadd");
            var alerts = new List<KeyMoveAlert>();
            var writer = new CheckedMove(new MoveScripts(data, useScripts, env.ServerVersion), store, RecordSide.Src, alerts.Add);

            var result = await writer.ApplyAsync("group", keys, Expected(), "new", MoveScripts.NoExpiry, "token", cancellationToken: TestContext.Current.CancellationToken);

            result.Should().Be(useScripts ? CheckedMoveOutcome.Unknown : CheckedMoveOutcome.Refused);
            (await env.Db.StringGetAsync(keys.Data)).Should().Be((RedisValue)(useScripts ? "new" : "old"));
            (await env.Db.SetContainsAsync(keys.Tokens, "token")).Should().BeFalse();
            (await env.Db.HashGetAsync(state, StateFields.ContractPendingPrefix + "token")).IsNull.Should().Be(!useScripts);
            (await env.Db.HashGetAsync(state, StateFields.HoldAuto)).ToString().Should().StartWith("contract_broken:");
            alerts.Should().ContainSingle(a => a.Code == "move_contract_broken");
        }
        finally
        {
            await server.ExecuteAsync("ACL", "DELUSER", user);
            await env.Db.KeyDeleteAsync(state);
        }
    }

    private static CheckedMoveExpectation Expected() => new(MoveTestEnvironment.Id, "fence", "old", "marker");

    private static async Task<CheckedMoveKeys> SeedAsync(MoveTestEnvironment env)
    {
        var keys = new CheckedMoveKeys(env.Ctl, env.Fence, env.Dst, env.Make("marker"), env.Make("tokens"));
        await env.Db.StringSetAsync(keys.Fence, "fence");
        await env.Db.StringSetAsync(keys.Data, "old");
        await env.Db.StringSetAsync(keys.Marker, "marker");
        return keys;
    }

    private static IDatabase FailingAfterEffect(IDatabase database, bool useScripts, ManualTimeProvider clock)
    {
        var failure = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR checked move command 'SADD': NOPERM");
        return InterceptingProxy.Wrap(database, (method, args) =>
        {
            if (useScripts && method.Name == nameof(IDatabase.ScriptEvaluateAsync))
            {
                return ApplyThenFailAsync((string)args[0]!, (RedisKey[])args[1]!, (RedisValue[])args[2]!, (CommandFlags)args[3]!);
            }

            if (method.Name == nameof(IDatabase.CreateTransaction))
            {
                var inner = database.CreateTransaction();
                return InterceptingProxy.Wrap<ITransaction>(inner, (called, _) => called.Name == nameof(ITransaction.SetAddAsync)
                    ? Task.FromException<bool>(failure)
                    : InterceptingProxy.Proceed);
            }

            return InterceptingProxy.Proceed;
        });

        Task<RedisResult> ApplyThenFailAsync(string script, RedisKey[] scriptKeys, RedisValue[] values, CommandFlags flags)
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            var broken = script.Replace("check('SADD', KEYS[5], ARGV[11])", "error(\"checked move command 'SADD': NOPERM\")", StringComparison.Ordinal);
            return database.ScriptEvaluateAsync(broken, scriptKeys, values, flags);
        }
    }

    private static IDatabase RefusingExec(IDatabase database, string reason) =>
        RefusingExec(database, new RedisServerException(RedisErrorKind.None, CommandFlags.None, reason));

    private static IDatabase RefusingExec(IDatabase database, Exception fault)
    {
        var transaction = Substitute.For<ITransaction>();
        transaction.ExecuteAsync(CommandFlags.DemandMaster).Returns(Task.FromException<bool>(fault));
        return InterceptingProxy.Wrap(database, (method, _) => method.Name == nameof(IDatabase.CreateTransaction)
            ? transaction
            : InterceptingProxy.Proceed);
    }
}
