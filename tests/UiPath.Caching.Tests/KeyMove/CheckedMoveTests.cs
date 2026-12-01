using StackExchange.Redis;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Tests.KeyMove;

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
            var database = FailingAfterEffect(env.Db, keys, useScripts, clock);
            var mover = new CheckedMove(new MoveScripts(database, useScripts, env.ServerVersion), store, RecordSide.Src, alerts.Add);
            var result = await mover.ApplyAsync("group", keys, Expected(), "new", MoveScripts.NoExpiry, "token");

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
    public async Task An_interfering_write_to_every_checked_key_aborts_exec_then_refuses_the_effect(string changed)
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

        var result = await writer.CheckedEffectAsync(keys, Expected(), "new", MoveScripts.NoExpiry, "token");

        result.Should().Be(new CheckedMoveResult(CheckedMoveOutcome.Refused));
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

        var result = await env.Scripts.CheckedEffectAsync(keys, Expected(), "new", MoveScripts.NoExpiry, token);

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
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_failed_hold_write_keeps_the_key_pending_and_alerts_before_return_or_cancellation(bool cancel)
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
        var commands = new StageCommands(store, stateScripts, names, new StageDriverOptions());
        var alerts = new List<KeyMoveAlert>();
        var broken = FailingAfterEffect(env.Db, keys, useScripts: true, clock);
        var mover = new CheckedMove(new MoveScripts(broken, true, env.ServerVersion), store, RecordSide.Src, alerts.Add);
        var attempt = mover.ApplyAsync("group", keys, Expected(), "new", MoveScripts.NoExpiry, "token");
        if (cancel)
        {
            var actual = await FluentActions.Awaiting(() => attempt).Should().ThrowAsync<OperationCanceledException>();
            actual.Which.Should().BeSameAs(fault);
        }
        else
        {
            (await attempt).Should().Be(CheckedMoveOutcome.Unknown);
        }

        alerts.Should().ContainSingle(a => a.Code == "move_contract_broken" &&
            a.Detail.Contains("hold write failed", StringComparison.Ordinal) &&
            a.Detail.Contains(keys.Data.ToString(), StringComparison.Ordinal));
        (await store.ReadAsync("group", TestContext.Current.CancellationToken))!.HasContractHold.Should().BeTrue();
        await FluentActions.Awaiting(() => commands.ResumeAsync("group")).Should().ThrowAsync<InvalidOperationException>().WithMessage($"*{keys.Data}*");
    }

    [Theory]
    [InlineData("EXECABORT Transaction discarded because of previous errors", false)]
    [InlineData("NOPERM User mover has no permissions to run the 'exec' command", true)]
    [InlineData("ERR EXEC without MULTI", true)]
    [InlineData(null, false)]
    public async Task An_exec_error_or_exhausted_watch_holds_and_distinguishes_confirmed_nonwrites(string? failure, bool uncertain)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts: false);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var keys = await SeedAsync(env);
        var names = new MoveKeyNames(string.Empty, env.KeyPrefix, false);
        var state = names.State("group");
        await env.Db.HashSetAsync(state, StateFields.State, KeyMoveStates.Copying);
        try
        {
            await using var aborts = await WatchAbortHarness.CreateAsync(env, fixture.ConnectionString, toForce: MoveScripts.MaxWatchAborts);
            var database = failure is null ? aborts.Database : RefusingExec(env.Db, failure);
            var store = new StateStore(env.Db, names, env.Scripts, null!, clock);
            var alerts = new List<KeyMoveAlert>();
            var mover = new CheckedMove(new MoveScripts(database, false, env.ServerVersion), store, RecordSide.Dst, alerts.Add);
            clock.Advance(TimeSpan.FromSeconds(1));

            (await mover.ApplyAsync("group", keys, Expected(), "new", MoveScripts.NoExpiry, "token"))
                .Should().Be(uncertain ? CheckedMoveOutcome.Unknown : CheckedMoveOutcome.Refused);
            (await env.Db.StringGetAsync(keys.Data)).Should().Be((RedisValue)"old");
            (await env.Db.SetContainsAsync(keys.Tokens, "token")).Should().BeFalse();
            (await env.Db.HashGetAsync(state, StateFields.ContractPendingPrefix + "token")).IsNull.Should().Be(!uncertain);
            var reason = failure ?? $"aborted {MoveScripts.MaxWatchAborts} times";
            (await env.Db.HashGetAsync(state, StateFields.HoldAuto)).ToString().Should().Contain(reason);
            alerts.Should().ContainSingle(a => a.Code == "move_contract_broken" && a.Detail.Contains(reason, StringComparison.Ordinal));
            if (failure is null)
            {
                aborts.Aborted.Should().Be(MoveScripts.MaxWatchAborts);
            }

            if (!uncertain)
            {
                (await new StageCommands(store, env.Scripts, names, new StageDriverOptions()).ResumeAsync("group")).Should().BeTrue();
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
    public async Task Resume_refuses_atomically_and_names_every_unreconciled_key(bool useScripts)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var names = new MoveKeyNames(string.Empty, env.KeyPrefix, false);
        var state = names.State("group");
        var store = new StateStore(env.Db, names, env.Scripts, null!, clock);
        var commands = new StageCommands(store, env.Scripts, names, new StageDriverOptions());
        await env.Db.HashSetAsync(state, StateFields.State, KeyMoveStates.Copying);
        try
        {
            await commands.HoldAsync("group", "investigating");
            await store.HoldBrokenContractAsync("group", "contract_broken:source", "first", "a:key");
            clock.Advance(TimeSpan.FromSeconds(1));
            await store.HoldBrokenContractAsync("group", "contract_broken:destination", "second", "b:key");

            var refusal = await FluentActions.Awaiting(() => commands.ResumeAsync("group")).Should().ThrowAsync<InvalidOperationException>();
            refusal.Which.Message.Should().Contain("a:key").And.Contain("b:key");
            (await env.Db.HashGetAsync(state, StateFields.HoldOp)).Should().Be((RedisValue)"investigating");
            (await env.Db.HashGetAsync(state, StateFields.HoldAuto)).Should().Be((RedisValue)"contract_broken:destination");
        }
        finally
        {
            await env.Db.KeyDeleteAsync(state);
        }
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
            var commands = new StageCommands(store, scripts, names, new StageDriverOptions());
            await FluentActions.Awaiting(() => commands.ResumeAsync("group")).Should().ThrowAsync<InvalidOperationException>().WithMessage("*late:key*");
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
            var caps = await SideProbe.ProbeAsync(data, env.KeyPrefix, env.KeyPrefix + "*", timeProvider: clock, cancellationToken: TestContext.Current.CancellationToken);
            caps.Failures("src").Should().BeEmpty();
            caps.Scripts.Should().BeTrue();
            caps.WatchedTransactions.Should().BeTrue();
            clock.Advance(TimeSpan.FromSeconds(1));
            await server.ExecuteAsync("ACL", "SETUSER", user, "-sadd");
            var alerts = new List<KeyMoveAlert>();
            var writer = new CheckedMove(new MoveScripts(data, useScripts, env.ServerVersion), store, RecordSide.Src, alerts.Add);

            var result = await writer.ApplyAsync("group", keys, Expected(), "new", MoveScripts.NoExpiry, "token");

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

    private static IDatabase FailingAfterEffect(IDatabase database, CheckedMoveKeys keys, bool useScripts, ManualTimeProvider clock)
    {
        var failure = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR checked move command 'SADD': NOPERM");
        return InterceptingProxy.Wrap(database, (method, _) =>
        {
            if (useScripts && method.Name == nameof(IDatabase.ScriptEvaluateAsync))
            {
                return ApplyThenFailAsync();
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

        async Task<RedisResult> ApplyThenFailAsync()
        {
            await database.StringSetAsync(keys.Data, "new");
            clock.Advance(TimeSpan.FromSeconds(1));
            throw failure;
        }
    }

    private static IDatabase RefusingExec(IDatabase database, string reason)
    {
        var transaction = Substitute.For<ITransaction>();
        transaction.ExecuteAsync(CommandFlags.DemandMaster).Returns(Task.FromException<bool>(new RedisServerException(RedisErrorKind.None, CommandFlags.None, reason)));
        return InterceptingProxy.Wrap(database, (method, _) => method.Name == nameof(IDatabase.CreateTransaction)
            ? transaction
            : InterceptingProxy.Proceed);
    }
}
