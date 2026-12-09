using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using StackExchange.Redis.Profiling;
using UiPath.Caching.Config;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Redis;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Tests.KeyMove;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class ContractJournalTests(RedisContainerFixture fixture)
{
    private const string Group = "journal";

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_failed_cleanup_leaves_the_token_and_the_atomic_intent_recoverable_until_resume(bool useScripts)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var keys = Keys(env);
        await env.Db.StringSetAsync(keys.Data, "before");
        var names = Names(env);
        var failCleanup = true;
        var writes = 0;
        var effect = InterceptingProxy.Wrap(env.Db, (method, args) =>
        {
            if (method.Name == nameof(IDatabase.ScriptEvaluateAsync) && ((RedisKey[])args[1]!).Length == 6)
            {
                writes++;
            }
            else if (method.Name == nameof(IDatabase.CreateTransaction))
            {
                return InterceptingProxy.Wrap(env.Db.CreateTransaction(), (queued, _) =>
                {
                    if (queued.Name == nameof(ITransaction.HashSetAsync))
                    {
                        writes++;
                    }

                    return InterceptingProxy.Proceed;
                });
            }

            return InterceptingProxy.Proceed;
        });
        var cleanup = InterceptingProxy.Wrap(env.Db, (method, args) =>
        {
            ObjectDisposedException.ThrowIf(
                failCleanup && method.Name == nameof(IDatabase.ScriptEvaluateAsync) && ((string)args[0]!).Contains("ZREMRANGEBYSCORE", StringComparison.Ordinal),
                typeof(ContractJournalTests));

            if (method.Name == nameof(IDatabase.CreateTransaction))
            {
                return InterceptingProxy.Wrap(env.Db.CreateTransaction(), (queued, _) => failCleanup && queued.Name == nameof(ITransaction.SortedSetAddAsync)
                    ? throw new ObjectDisposedException("cleanup connection")
                    : InterceptingProxy.Proceed);
            }

            return InterceptingProxy.Proceed;
        });
        var journal = MakeJournal(env, clock, scripts: new MoveScripts(cleanup, useScripts, env.ServerVersion));
        var store = new StateStore(env.Db, names, env.Scripts, null!, clock, journal);
        var move = new CheckedMove(new MoveScripts(effect, useScripts, env.ServerVersion), store, RecordSide.Src, _ => { }, clock, 1_000);
        var ct = TestContext.Current.CancellationToken;
        await SeedStateAsync(env, names);
        try
        {
            (await move.ApplyAsync(Group, keys, new(MoveTestEnvironment.Id, RedisValue.Null, "before", RedisValue.Null), "after", MoveScripts.NoExpiry, "attempt", cancellationToken: ct))
                .Should().Be(CheckedMoveOutcome.Unknown);
            writes.Should().Be(1, "the intent is queued together with the effect");
            (await env.Db.KeyTimeToLiveAsync(keys.Tokens)).Should().BeNull("an outstanding intent keeps its proof");
            clock.Advance(TimeSpan.FromMinutes(5));
            failCleanup = false;
            (await store.ResumeAsync(Group, [HoldKind.Automatic], ct)).Resumed.Should().BeTrue();
            (await env.Db.HashLengthAsync(names.ContractJournal(Group))).Should().Be(0);
            (await env.Db.KeyTimeToLiveAsync(keys.Tokens)).Should().NotBeNull();
            (await env.Db.HashGetAsync(names.State(Group), StateFields.ContractPendingPrefix + "attempt")).IsNull.Should().BeTrue();
            await journal.CompleteAsync(Group, ct);
            (await env.Db.KeyExistsAsync(keys.Tokens)).Should().BeFalse();
        }
        finally
        {
            await CleanupAsync(env, names);
        }
    }

    [Fact]
    public async Task Resume_retires_an_unsent_intent_and_an_orphaned_pending_field()
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts: true);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var names = Names(env);
        var journal = MakeJournal(env, clock);
        var store = new StateStore(env.Db, names, env.Scripts, null!, clock, journal);
        var keys = Keys(env);
        var ct = TestContext.Current.CancellationToken;
        await SeedStateAsync(env, names);
        await env.Db.StringSetAsync(keys.Data, "before");
        var prepared = (await journal.PrepareAsync(Group, RecordSide.Src, Evidence(keys))).GetValueOrDefault();
        await env.Db.HashSetAsync(prepared.Key, prepared.Field, prepared.Payload);
        await env.Db.HashSetAsync(names.State(Group), StateFields.ContractPendingPrefix + "orphan", "missing:key");
        try
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            (await store.ResumeAsync(Group, [HoldKind.Automatic], ct)).Resumed.Should().BeTrue();
            (await journal.ReadAsync(Group, ct)).Should().BeEmpty();
            (await env.Db.HashGetAsync(names.State(Group), StateFields.ContractPendingPrefix + "orphan")).IsNull.Should().BeTrue();
            (await env.Db.SortedSetLengthAsync(names.ContractTokens(Group))).Should().BeLessThanOrEqualTo(1);
        }
        finally
        {
            await CleanupAsync(env, names);
        }
    }

    [Fact]
    public async Task A_tick_with_an_earlier_journal_view_cannot_restore_a_settled_pending_field()
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts: true);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var ct = TestContext.Current.CancellationToken;
        var names = Names(env);
        var journal = MakeJournal(env, clock);
        var store = new StateStore(env.Db, names, env.Scripts, null!, clock, journal);
        var keys = Keys(env);
        await SeedStateAsync(env, names);
        await env.Db.StringSetAsync(keys.Data, "after");
        await env.Db.SetAddAsync(keys.Tokens, "attempt");
        var evidence = Evidence(keys) with { Reason = StateFields.ContractHoldPrefix + "test" };
        var prepared = (await journal.PrepareAsync(Group, RecordSide.Src, evidence)).GetValueOrDefault();
        await env.Db.HashSetAsync(prepared.Key, prepared.Field, prepared.Payload);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var proceed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var staleWriter = InterceptingProxy.Wrap(env.Db, (method, args) => method.Name == nameof(IDatabase.ScriptEvaluateAsync)
            ? FinishRetryAsync((string)args[0]!, (RedisKey[])args[1]!, (RedisValue[])args[2]!, (CommandFlags)args[3]!)
            : InterceptingProxy.Proceed);
        var stale = new StateStore(env.Db, names, new MoveScripts(staleWriter, true, env.ServerVersion), null!, clock, journal);
        var tick = stale.RetryContractHoldsAsync(Group, _ => { }, ct);
        try
        {
            await started.Task.WaitAsync(ct);
            clock.Advance(TimeSpan.FromSeconds(1));
            (await store.ResumeAsync(Group, [HoldKind.Automatic], ct)).Resumed.Should().BeTrue();
            proceed.TrySetResult();
            await tick;
            (await env.Db.HashGetAsync(names.State(Group), StateFields.ContractPendingPrefix + "attempt")).IsNull.Should().BeTrue();
            (await store.ReadAsync(Group, ct))!.HasContractHold.Should().BeFalse();
        }
        finally
        {
            proceed.TrySetResult();
            await tick;
            await CleanupAsync(env, names);
        }

        async Task<RedisResult> FinishRetryAsync(string command, RedisKey[] scriptKeys, RedisValue[] arguments, CommandFlags flags)
        {
            started.TrySetResult();
            await proceed.Task.WaitAsync(ct);
            return await env.Db.ScriptEvaluateAsync(command, scriptKeys, arguments, flags);
        }
    }

    [Fact]
    public async Task A_tick_pages_only_indexed_slots_and_a_journal_outage_still_allows_the_way_back()
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts: true);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var ct = TestContext.Current.CancellationToken;
        var keys = Keys(env);
        var names = new MoveKeyNames(string.Empty, env.KeyPrefix, true);
        var reads = 0;
        var failed = false;
        var database = InterceptingProxy.Wrap(env.Db, (method, _) =>
        {
            if (method.Name == nameof(IDatabase.HashScanAsync))
            {
                reads++;
                ObjectDisposedException.ThrowIf(failed, typeof(ContractJournalTests));
            }

            return InterceptingProxy.Proceed;
        });
        var journal = new ContractJournal(side => side == RecordSide.Src ? (database, env.Scripts, names) : (env.Db, env.Scripts, PeerNames(env)), clock);
        var store = new StateStore(env.Db, names, env.Scripts, null!, clock, journal);
        await SeedStateAsync(env, names);
        try
        {
            var prepared = (await journal.PrepareAsync(Group, RecordSide.Src, Evidence(keys))).GetValueOrDefault();
            (await env.Db.SetMembersAsync(names.ContractSlotIndex(Group))).Should().Equal((RedisValue)names.SlotOfContractKey(keys.Data));
            (await store.ReadForStepAsync(Group, _ => { }, ct))!.HasContractHold.Should().BeFalse();
            reads.Should().Be(1);
            await env.Db.HashSetAsync(prepared.Key, prepared.Field, prepared.Payload);
            (await store.ReadForStepAsync(Group, _ => { }, ct))!.HasContractHold.Should().BeTrue();
            reads.Should().Be(2);

            failed = true;
            clock.Advance(TimeSpan.FromSeconds(1));
            var sample = (await store.ReadForStepAsync(Group, _ => { }, ct))!;
            sample.ContractJournalUnavailable.Should().BeTrue();
            var input = PlannerKit.Input(sample, flag: PlannerKit.Verdict(min: 3, lowered: 2));
            (await StepPlanner.DecideAsync(input, PlannerKit.Defaults)).Spec!.WayBack.Should().BeTrue();
            var forward = await StepPlanner.DecideAsync(input with { Flag = PlannerKit.Verdict(min: 3) }, PlannerKit.Defaults);
            forward.AlertList.Should().Contain(alert => alert.Detail.Contains("journal unavailable", StringComparison.Ordinal));
        }
        finally
        {
            await env.Db.KeyDeleteAsync([names.State(Group), names.ContractJournal(Group, keys.Data), names.ContractSlotIndex(Group)]);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_write_racing_with_token_cleanup_keeps_its_proof_and_its_slot(bool useScripts)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var ct = TestContext.Current.CancellationToken;
        var names = new MoveKeyNames(string.Empty, env.KeyPrefix, true);
        var keys = Keys(env);
        var expected = new CheckedMoveExpectation(MoveTestEnvironment.Id, RedisValue.Null, RedisValue.Null, RedisValue.Null);
        var inventory = names.ContractTokens(Group, keys.Data);
        var indexedSlot = names.SlotOfContractKey(keys.Data);
        var indexedJournal = names.ContractJournal(Group, keys.Data);
        var raw = env.Db;
        var first = Evidence(keys) with { Token = "first" };
        var racing = first with { Token = "racing", Value = "raced"u8.ToArray(), Prior = "after"u8.ToArray() };
        var writer = new ContractJournal((raw, env.Scripts, names), (raw, env.Scripts, PeerNames(env)));
        var entered = false;
        var db = InterceptingProxy.Wrap(raw, (method, args) =>
            method.Name == nameof(IDatabase.SortedSetScanAsync) && (RedisKey)args[0]! == inventory ? DuringCleanupAsync() : InterceptingProxy.Proceed);
        var journal = new ContractJournal(side => side == RecordSide.Src ? (db, env.Scripts, names) : (raw, env.Scripts, PeerNames(env)), clock);
        try
        {
            var prepared = (await journal.PrepareAsync(Group, RecordSide.Src, first)).GetValueOrDefault();
            (await env.Scripts.CheckedEffectAsync(keys, expected, "after", MoveScripts.NoExpiry, first.Token, clock, journal: prepared, cancellationToken: ct))
                .Outcome.Should().Be(CheckedMoveOutcome.Applied);
            (await journal.RemoveAsync(Group, RecordSide.Src, first)).Should().Be(MoveScripts.Written);
            (await journal.ReadAsync(Group, ct)).Should().BeEmpty();

            await journal.CompleteAsync(Group, ct);

            entered.Should().BeTrue();
            (await raw.SetContainsAsync(keys.Tokens, racing.Token)).Should().BeTrue("the intent still needs its token");
            (await raw.SetMembersAsync(names.ContractSlotIndex(Group))).Should().Contain((RedisValue)indexedSlot);
            (await journal.ReadAsync(Group, ct)).Should().ContainSingle(entry => entry.Evidence.Token == racing.Token);
        }
        finally
        {
            await raw.KeyDeleteAsync([inventory, indexedJournal, names.ContractSlotIndex(Group)]);
        }

        async IAsyncEnumerable<SortedSetEntry> DuringCleanupAsync()
        {
            entered = true;
            clock.Advance(TimeSpan.FromSeconds(1));
            var prepared = (await writer.PrepareAsync(Group, RecordSide.Src, racing)).GetValueOrDefault();
            (await env.Scripts.CheckedEffectAsync(keys, expected with { Data = "after" }, "raced", MoveScripts.NoExpiry, racing.Token, clock, journal: prepared, cancellationToken: ct))
                .Outcome.Should().Be(CheckedMoveOutcome.Applied);
            yield return new SortedSetEntry((byte[]?)keys.Tokens, clock.GetUtcNow().ToUnixTimeMilliseconds());
        }
    }

    [Fact]
    public async Task Settling_removes_the_active_field_and_prunes_expired_retry_inventory_entries()
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts: true);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var names = Names(env);
        var journal = MakeJournal(env, clock);
        var keys = Keys(env);
        var evidence = Evidence(keys);
        var prepared = (await journal.PrepareAsync(Group, RecordSide.Src, evidence)).GetValueOrDefault();
        var inventory = names.ContractTokens(Group);
        try
        {
            await env.Db.HashSetAsync(prepared.Key, prepared.Field, prepared.Payload);
            await env.Db.SortedSetAddAsync(inventory, "expired", clock.GetUtcNow().ToUnixTimeMilliseconds());
            clock.Advance(TimeSpan.FromSeconds(1));
            (await journal.RemoveAsync(Group, RecordSide.Src, evidence)).Should().Be(MoveScripts.Written);
            (await env.Db.HashLengthAsync(prepared.Key)).Should().Be(0);
            (await env.Db.SortedSetRangeByRankAsync(inventory)).Should().Equal((RedisValue)(byte[]?)keys.Tokens);
            (await env.Db.KeyTimeToLiveAsync(inventory)).Should().NotBeNull();
        }
        finally
        {
            await CleanupAsync(env, names);
        }
    }

    [Fact]
    public async Task A_started_node_reads_the_configured_instance_journal()
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts: true);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var journal = MakeJournal(env, clock);
        var names = Names(env);
        var connector = Substitute.For<IRedisConnector>();
        connector.Database.Returns(env.Db);
        connector.Version.Returns(env.ServerVersion);
        var setup = new KeyMoveSetup(
            [new GroupRegistration(Group, true, true, InstanceMove: true)],
            new IntFlagStageSource((_, _, _) => ValueTask.FromResult(3)),
            new FakeGroupFacts(),
            new FakeKeySpace(env.KeyPrefix, env.KeyPrefix),
            new FakeMoveClaim(),
            env.KeyPrefix)
        {
            ContractJournal = journal,
        };
        var node = new KeyMoveNode(setup, clock);
        var ct = TestContext.Current.CancellationToken;
        var prepared = (await journal.PrepareAsync(Group, RecordSide.Src, Evidence(Keys(env)))).GetValueOrDefault();
        await SeedStateAsync(env, names);
        await env.Db.HashSetAsync(prepared.Key, prepared.Field, prepared.Payload);
        try
        {
            await node.StartAsync(connector, string.Empty, null, null, ct);
            clock.Advance(TimeSpan.FromSeconds(1));
            node.Runtime!.Store.Journal.Should().BeSameAs(journal);
            (await node.Runtime.Store.ReadAsync(Group, ct))!.HasContractHold.Should().BeTrue();
        }
        finally
        {
            await node.StopAsync();
            await CleanupAsync(env, names);
        }
    }

    [Fact]
    public async Task The_native_cache_baseline_sends_one_get_while_a_key_move_node_runs()
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts: true);
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var connector = Substitute.For<IRedisConnector>();
        connector.Database.Returns(env.Db);
        connector.Version.Returns(env.ServerVersion);
        connector.IsConnected.Returns(true);
        var group = env.KeyPrefix;
        var stages = new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0));
        var setup = new KeyMoveSetup(
            [new GroupRegistration(group, true, true, InstanceMove: true)],
            stages,
            new FakeGroupFacts(),
            new FakeKeySpace(env.KeyPrefix, env.KeyPrefix),
            new FakeMoveClaim(),
            env.KeyPrefix);
        var node = new KeyMoveNode(setup, clock);
        var ct = TestContext.Current.CancellationToken;
        var profile = new ProfilingSession();
        var background = new ProfilingSession();
        var active = new AsyncLocal<ProfilingSession?>();
        env.Mux.RegisterProfiler(() => active.Value ?? background);
        using var provider = new ServiceCollection()
            .AddSingleton<TimeProvider>(clock)
            .AddSingleton<IRedisConnector>(connector)
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString);
                    b.AddRedis(o =>
                    {
                        o.InstanceMove = new InstanceMoveOptions(group, [group], connector, stages) { ClockRegressionBound = TimeSpan.Zero };
                        o.FormatNegotiation.Mode = FormatNegotiationMode.Force;
                    });
                },
                o => o.KeyNamespace = "keymove")
            .BuildServiceProvider();
        var cache = provider.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis);
        var key = env.KeyPrefix + "single-get";
        var stateKey = Names(env).State(group);
        var caches = StateRecord.EncodeCaches(["cache"]);
        await env.Scripts.InitAsync(stateKey, caches, StateRecord.HashOfCaches(caches), 0, 1);
        try
        {
            await node.StartAsync(connector, string.Empty, null, null, ct);
            (await node.Runtime!.Store.ReadAsync(group, ct))!.State.Should().Be(KeyMoveStates.Off);
            (await cache.SetAsync(key, "value", TimeSpan.FromMinutes(1), token: ct)).Should().BeTrue();

            active.Value = profile;
            (await cache.GetAsync<string>(key, token: ct)).Should().Be("value");
            active.Value = null;

            profile.FinishProfiling().Select(command => command.Command).Should().Equal("GET");
        }
        finally
        {
            active.Value = null;
            await node.StopAsync();
            await cache.RemoveAsync<string>(key, token: ct);
            await env.Db.KeyDeleteAsync(stateKey);
        }
    }

    private static CheckedMoveKeys Keys(MoveTestEnvironment env) => new(env.Ctl, env.Fence, env.Dst, env.Make("marker"), env.Make("tokens"));

    private static MoveKeyNames Names(MoveTestEnvironment env) => new(string.Empty, env.KeyPrefix, false);

    private static MoveKeyNames PeerNames(MoveTestEnvironment env) => new(string.Empty, env.KeyPrefix + "peer:", false);

    private static ContractJournal MakeJournal(MoveTestEnvironment env, TimeProvider time, MoveScripts? scripts = null) =>
        new(side => side == RecordSide.Src ? (env.Db, scripts ?? env.Scripts, Names(env)) : (env.Db, env.Scripts, PeerNames(env)), time);

    private static ContractEvidence Evidence(CheckedMoveKeys keys) =>
        new("attempt", ((byte[]?)keys.Data)!, ((byte[]?)keys.Tokens)!, "after"u8.ToArray(), null, Prior: "before"u8.ToArray(), HasPrior: true);

    private static Task SeedStateAsync(MoveTestEnvironment env, MoveKeyNames names) => env.Db.HashSetAsync(names.State(Group),
    [
        new(StateFields.State, KeyMoveStates.Preparing),
        new(StateFields.Direction, "fwd"),
        new(StateFields.Ep, 1),
        new(StateFields.Id, MoveTestEnvironment.Id),
        new(StateFields.Durable, 1),
    ]);

    private static Task<long> CleanupAsync(MoveTestEnvironment env, MoveKeyNames names) =>
        env.Db.KeyDeleteAsync([names.State(Group), names.ContractJournal(Group), names.ContractTokens(Group)]);
}
