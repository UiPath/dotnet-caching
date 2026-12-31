using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;
using InstanceWitness = UiPath.Caching.Migration.KeyMove.InstanceWitness;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed partial class InstancePromotionTests(TwoServerFixture fixture)
{
    // Fragments that tell the scripts of one promotion step apart.
    private const string CaptureStep = "local marker = redis.call('GET', KEYS[3])";
    private const string SnapshotStep = "redis.call('PTTL', KEYS[2])";
    private const string PublishStep = "if ARGV[3] == 'nx'";
    private const string EffectStep = "checked move command";
    private const string WitnessStep = "local limit = tonumber(ARGV[3])";
    private const string RoomStep = "local room = redis.call('SCARD', KEYS[2]) < limit";
    private const string CheckStep = "local present = redis.call('SISMEMBER', KEYS[2], ARGV[2])";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_promotion_moves_the_value_and_proves_both_effects(bool scripts, bool reverse)
    {
        await using var kit = await OpenAsync(scripts, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "moved";
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        var (sourceDb, targetDb) = (Raw(kit, source), Raw(kit, target));
        var (from, to) = (Records(kit, source, logical), Records(kit, target, logical));
        await sourceDb.StringSetAsync(from.Effect.Data, "v1", TimeSpan.FromHours(1));
        var witness = Witness(kit);

        (await witness.PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Moved);

        (await targetDb.StringGetAsync(to.Effect.Data)).Should().Be((RedisValue)"v1");
        (await sourceDb.KeyExistsAsync(from.Effect.Data)).Should().BeFalse();
        var published = (await targetDb.SetMembersAsync(to.Effect.Tokens)).Should().ContainSingle().Which;
        published.ToString().Should().StartWith(state.Id + "/");
        (await sourceDb.SetContainsAsync(from.PeerWitnesses, published)).Should().BeTrue();
        var deleted = (await sourceDb.SetMembersAsync(from.Effect.Tokens)).Should().ContainSingle().Which;
        (await targetDb.SetContainsAsync(to.PeerWitnesses, deleted)).Should().BeTrue();
        (await witness.ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"v1");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Nothing_is_published_for_an_absent_source(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "absent";

        (await Witness(kit).PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.SourceAbsent);

        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeFalse();
        (await kit.RawDst.SetLengthAsync(Records(kit, RecordSide.Dst, logical).Effect.Tokens)).Should().Be(0);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_fence_of_a_promotion_that_found_no_source_goes_with_the_completion(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "absent-fenced";
        var witness = Witness(kit);
        var fence = Records(kit, RecordSide.Dst, logical).Effect.Fence;
        (await witness.PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.SourceAbsent);
        (await kit.RawDst.KeyExistsAsync(fence)).Should().BeTrue("the capture took the fence before it found no source");

        (await witness.CompleteAsync(kit.Group, state.Id, () => true, Ct)).Should().BeTrue();

        (await kit.RawDst.KeyExistsAsync(fence)).Should().BeFalse();
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    public async Task The_copy_record_of_a_promoted_key_goes_with_the_completion(bool scripts, bool hash)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "copy-recorded";
        var witness = Witness(kit);
        var record = Records(kit, RecordSide.Dst, logical).Effect.Marker.Append(CopyRecordSuffix);
        await (hash ? kit.RawSrc.HashSetAsync(L(kit, logical), "f", "v1") : kit.RawSrc.StringSetAsync(L(kit, logical), "v1"));
        await kit.RawSrc.KeyExpireAsync(L(kit, logical), TimeSpan.FromHours(1));
        (await witness.PromoteAsync(kit.Group, logical, hash ? KeyMoveKind.Hash : KeyMoveKind.String, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Moved);
        (await kit.RawDst.KeyExistsAsync(record)).Should().BeTrue("a forward copy of a value with an expiry records the expiry it was bounded by");

        (await witness.CompleteAsync(kit.Group, state.Id, () => true, Ct)).Should().BeTrue();

        (await kit.RawDst.KeyExistsAsync(record)).Should().BeFalse("a leftover record refuses the next move as a destination that is not empty");
        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeTrue();
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    public async Task A_rolled_source_is_reported_and_never_published(bool scripts, bool reverse)
    {
        await using var kit = await OpenAsync(scripts, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "rolled";
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        await Raw(kit, source).StringSetAsync(Records(kit, source, logical).Effect.Data, "restored");
        await Raw(kit, target).SetAddAsync(Records(kit, target, logical).PeerWitnesses, state.Id + "/lost");
        var reported = new List<(string Group, string Key, RecordSide Side)>();

        (await Witness(kit, report: (group, key, side) => reported.Add((group, key, side))).PromoteAsync(kit.Group, logical, state, Options(kit), Ct))
            .Should().Be(InstancePromotionOutcome.SourceRolled);

        reported.Should().Equal((kit.Group, logical, source));
        (await Raw(kit, target).KeyExistsAsync(Records(kit, target, logical).Effect.Data)).Should().BeFalse();
        (await Raw(kit, source).StringGetAsync(Records(kit, source, logical).Effect.Data)).Should().Be((RedisValue)"restored");
    }

    [Theory]
    [InlineData(KeyMoveStates.Copied, "fwd", false)]
    [InlineData(KeyMoveStates.Copying, "fwd", true)]
    public async Task Only_an_adopted_copying_state_promotes(string stage, string direction, bool pending)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())! with { State = stage, Direction = direction, Durable = !pending };
        var logical = kit.LibraryPrefix + "state";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1");

        (await Witness(kit).PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Refused);

        (await kit.RawSrc.StringGetAsync(L(kit, logical))).Should().Be((RedisValue)"v1");
        (await kit.RawDst.KeyExistsAsync(Records(kit, RecordSide.Dst, logical).Effect.Fence)).Should().BeFalse();
    }

    [Theory]
    [InlineData("connection")]
    [InlineData("cancelled")]
    [InlineData("fault")]
    public async Task The_replica_wait_follows_each_promotion_effect_and_never_stops_it(string failure)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "waited";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1");
        var trace = new List<string>();
        var src = Trace(kit.RawSrc, "src", trace);
        var dst = Trace(kit.RawDst, "dst", trace);
        var options = Options(kit) with
        {
            ReplicaWait = (side, key, _) =>
            {
                trace.Add($"wait:{side}:{key}");
                Exception thrown = failure switch
                {
                    "cancelled" => new OperationCanceledException("The hook cancelled its own wait."),
                    "fault" => new InvalidOperationException("The hook failed."),
                    _ => new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "replica gone"),
                };
                return Task.FromException(thrown);
            },
        };

        (await Witness(kit, src, dst).PromoteAsync(kit.Group, logical, state, options, Ct)).Should().Be(InstancePromotionOutcome.Moved);

        trace.Should().ContainInConsecutiveOrder("dst:publish", $"wait:Dst:{N(kit, logical)}", "src:witness", "dst:check");
        trace.Should().ContainInConsecutiveOrder("src:effect", $"wait:Src:{L(kit, logical)}", "dst:witness", "src:check");
    }

    [Fact]
    public async Task The_default_replica_wait_asks_only_a_side_whose_probe_proved_wait_with_a_bounded_timeout()
    {
        await using var kit = await OpenAsync(scripts: true);
        var sent = new List<object[]>();
        using var views = MoveViews.Create(kit.RawSrc, WaitStub(kit, sent), kit.SrcPrefix);
        Placement(kit, views, src: false, dst: false).ReplicaWait(TimeSpan.FromMilliseconds(1)).Should().BeNull();
        var instant = Placement(kit, views, src: false, dst: true).ReplicaWait(TimeSpan.Zero)!;
        var endless = Placement(kit, views, src: false, dst: true).ReplicaWait(TimeSpan.FromHours(1))!;

        // The Src probe did not prove WAIT, so nothing is sent there. WAIT 0 never returns, so the timeout is always between 1 ms and the bound.
        instant(RecordSide.Src, "missing", Ct).IsCompletedSuccessfully.Should().BeTrue();
        await instant(RecordSide.Dst, "missing", Ct);
        await endless(RecordSide.Dst, "missing", Ct);

        sent.Should().BeEquivalentTo([new object[] { 1, 1L }, [1, MoveScripts.MaxReplicaWaitMilliseconds]], o => o.WithStrictOrdering());
        var scripts = kit.Placement.WitnessScripts(RecordSide.Dst);
        await FluentActions.Awaiting(() => scripts.ReplicaWaitAsync("missing", 0)).Should().ThrowAsync<ArgumentOutOfRangeException>();
        await FluentActions.Awaiting(() => scripts.ReplicaWaitAsync("missing", MoveScripts.MaxReplicaWaitMilliseconds + 1)).Should().ThrowAsync<ArgumentOutOfRangeException>();
    }

    // A Dst database whose server records each WAIT and answers one acknowledgement without asking the server.
    private static IDatabase WaitStub(TwoServerKit kit, List<object[]> sent)
    {
        var stubbed = InterceptingProxy.Wrap<IConnectionMultiplexer>(kit.DstMux, (method, args) =>
            method.Name == nameof(IConnectionMultiplexer.GetServer) && args is [System.Net.EndPoint endpoint, ..] ? Server(kit.DstMux.GetServer(endpoint)) : InterceptingProxy.Proceed);
        return InterceptingProxy.Wrap(kit.RawDst, (method, _) => method.Name == "get_" + nameof(IDatabase.Multiplexer) ? stubbed : InterceptingProxy.Proceed);

        IServer Server(IServer server) => InterceptingProxy.Wrap(server, (method, args) =>
        {
            if (method.Name != nameof(IServer.ExecuteAsync) || args is not ["WAIT", object[] values])
            {
                return InterceptingProxy.Proceed;
            }

            sent.Add(values);
            return Task.FromResult(RedisResult.Create((RedisValue)1));
        });
    }

    private static MovePlacement Placement(TwoServerKit kit, MoveViews views, bool src, bool dst)
    {
        return new MovePlacement(views, TwoServerKit.App, kit.LibraryPrefix, Proven(kit.SrcCapabilities, src), Proven(kit.DstCapabilities, dst), dstCluster: false);

        static SideCapabilities Proven(SideCapabilities side, bool wait) => side with { Masters = [.. side.Masters.Select(master => master with { Wait = wait })] };
    }

    private static InstanceKeyRecords Records(TwoServerKit kit, RecordSide side, string logical) =>
        kit.Placement.Names(side).WitnessRecords(side, kit.Group, logical);

    private static RedisKey L(TwoServerKit kit, string logical) => Records(kit, RecordSide.Src, logical).Effect.Data;

    private static RedisKey N(TwoServerKit kit, string logical) => Records(kit, RecordSide.Dst, logical).Effect.Data;

    private static IDatabase Raw(TwoServerKit kit, RecordSide side) => side == RecordSide.Src ? kit.RawSrc : kit.RawDst;

    private static InstancePromotionOptions Options(TwoServerKit kit) => new(TimeSpan.FromHours(1), TimeSpan.FromSeconds(5), kit.Views.Changes);

    private static InstanceWitness Witness(TwoServerKit kit, IDatabase? src = null, IDatabase? dst = null, Action<string, string, RecordSide>? report = null, Microsoft.Extensions.Logging.ILogger? logger = null)
    {
        return new InstanceWitness(kit.Placement, Scripts, kit.Generations, kit.Time, report, logger: logger);

        MoveScripts Scripts(RecordSide side) => side == RecordSide.Src
            ? kit.SrcCapabilities.MoveScriptsOn(src ?? kit.RawSrc, "src")
            : kit.DstCapabilities.MoveScriptsOn(dst ?? kit.RawDst, "dst");
    }

    // Runs the first script that contains the fragment with work before and after it, and lets the test replace its reply.
    private static IDatabase At(IDatabase database, string fragment, Func<Task>? before = null, Func<Task>? after = null, Func<RedisResult, RedisResult>? reply = null)
    {
        var fired = 0;
        return InterceptingProxy.Wrap(database, (method, args) =>
            method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args is [string script, RedisKey[] keys, RedisValue[] values, CommandFlags flags] &&
            script.Contains(fragment, StringComparison.Ordinal) && Interlocked.Exchange(ref fired, 1) == 0
                ? RunAsync(script, keys, values, flags)
                : InterceptingProxy.Proceed);

        async Task<RedisResult> RunAsync(string script, RedisKey[] keys, RedisValue[] values, CommandFlags flags)
        {
            if (before is not null)
            {
                await before();
            }

            var result = await database.ScriptEvaluateAsync(script, keys, values, flags);
            if (after is not null)
            {
                await after();
            }

            return reply is null ? result : reply(result);
        }
    }

    // Runs the work after the first script or transaction of this database has executed: the snapshot on the source.
    private static IDatabase AfterFirstCall(IDatabase database, Func<Task> after) => AtCall(database, 1, after: after);

    // Runs work before or after the n-th script or transaction this database sends, on either path. The room read before a write's first step is not counted.
    private static IDatabase AtCall(IDatabase database, int call, Func<Task>? before = null, Func<Task>? after = null)
    {
        var calls = 0;
        return InterceptingProxy.Wrap(database, (method, args) =>
        {
            var script = method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args is [string text, RedisKey[], RedisValue[], CommandFlags] && !text.Contains(RoomStep, StringComparison.Ordinal);
            if ((!script && method.Name != nameof(IDatabase.CreateTransaction)) || (call != EveryCall && Interlocked.Increment(ref calls) != call))
            {
                return InterceptingProxy.Proceed;
            }

            if (script)
            {
                return AroundAsync(() => database.ScriptEvaluateAsync((string)args[0]!, (RedisKey[])args[1]!, (RedisValue[])args[2]!, (CommandFlags)args[3]!));
            }

            var asyncState = args.Length > 0 ? args[0] : null;
            return AroundTransaction(database.CreateTransaction(asyncState));
        });

        ITransaction AroundTransaction(ITransaction transaction) => InterceptingProxy.Wrap(transaction, (method, args) =>
            method.Name == nameof(ITransaction.ExecuteAsync) && args is [CommandFlags flags] ? AroundAsync(() => transaction.ExecuteAsync(flags)) : InterceptingProxy.Proceed);

        async Task<T> AroundAsync<T>(Func<Task<T>> send)
        {
            if (before is not null)
            {
                await before();
            }

            var result = await send();
            if (after is not null)
            {
                await after();
            }

            return result;
        }
    }

    // The n-th transaction of this database aborts once with every condition of its own met, as a write between WATCH and EXEC makes it.
    private static IDatabase AbortingOnce(IDatabase database, int transaction, RedisKey data, Action during)
    {
        var transactions = 0;
        return InterceptingProxy.Wrap(database, (method, args) =>
        {
            if (method.Name != nameof(IDatabase.CreateTransaction) || Interlocked.Increment(ref transactions) != transaction)
            {
                return InterceptingProxy.Proceed;
            }

            var asyncState = args.Length > 0 ? args[0] : null;
            return Aborting(database.CreateTransaction(asyncState));
        });

        ITransaction Aborting(ITransaction created) => InterceptingProxy.Wrap(created, (method, args) =>
        {
            if (method.Name == nameof(ITransaction.ExecuteAsync) && args is [CommandFlags])
            {
                during();
                created.AddCondition(Condition.KeyExists(data.Append(":absent")));
            }

            return InterceptingProxy.Proceed;
        });
    }

    private static IDatabase Trace(IDatabase database, string side, List<string> trace)
    {
        (string Fragment, string Name)[] steps = [(PublishStep, "publish"), (EffectStep, "effect"), (WitnessStep, "witness"), (CheckStep, "check")];
        return InterceptingProxy.Wrap(database, (method, args) =>
        {
            if (method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args is [string script, ..] && steps.FirstOrDefault(step => script.Contains(step.Fragment, StringComparison.Ordinal)) is { Name: { } name })
            {
                trace.Add($"{side}:{name}");
            }

            return InterceptingProxy.Proceed;
        });
    }

    // The image a failover restores: every per-key record of one side, as it was when the image was taken.
    private static async Task<Func<Task>> ImageAsync(TwoServerKit kit, RecordSide side, string logical)
    {
        var db = Raw(kit, side);
        var records = Records(kit, side, logical);
        RedisKey[] keys = [records.Effect.Data, records.Effect.Fence, records.Effect.Marker, records.Effect.Tokens, records.PeerWitnesses, records.TokenDigest, records.PeerDigest, records.Proven];
        var image = new List<(RedisKey Key, byte[]? Dump, TimeSpan? Ttl)>();
        foreach (var key in keys)
        {
            image.Add((key, await db.KeyDumpAsync(key), await db.KeyTimeToLiveAsync(key)));
        }

        return async () =>
        {
            foreach (var (key, dump, ttl) in image)
            {
                await db.KeyDeleteAsync(key);
                if (dump is not null)
                {
                    await db.KeyRestoreAsync(key, dump, ttl);
                }
            }
        };
    }

    private Task<TwoServerKit> OpenAsync(bool scripts, bool reverse = false) => OpenAsync(scripts, scripts, reverse);

    private async Task<TwoServerKit> OpenAsync(bool srcScripts, bool dstScripts, bool reverse)
    {
        var kit = await TwoServerKit.CreateAsync(fixture, new(SrcScripts: srcScripts, DstScripts: dstScripts));
        try
        {
            var state = await kit.SeedAsync();
            (await kit.RunAsync(state, TwoServerKit.Target(state, KeyMoveStates.Copying) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
            if (reverse)
            {
                var copying = (await kit.ReadStateAsync())!;
                (await kit.RunAsync(copying, TwoServerKit.Target(copying, KeyMoveStates.Preparing, MoverPasses.Reverse) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
                var preparing = (await kit.ReadStateAsync())!;
                (await kit.RunAsync(preparing, TwoServerKit.Target(preparing, KeyMoveStates.Copying, MoverPasses.Reverse) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
            }

            return kit;
        }
        catch
        {
            await kit.DisposeAsync();
            throw;
        }
    }
}
