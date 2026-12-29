using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Migration.KeyMove;
using InterceptingProxy = UiPath.Caching.Tests.Redis.InterceptingProxy;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The scripts of the mark on a real server: when the id stays, when it is new, and a receipt that passes once.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class MarkScriptsTests(TwoServerFixture fixture)
{
    private const string Receipt = "p:n1:g1";
    private const string Guarded = MarkScripts.Check + "\nif not receipted(KEYS[1], ARGV[1], ARGV[2], ARGV[3]) then return -6 end\nreturn 1";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task The_first_raise_makes_an_id_and_the_next_one_keeps_it()
    {
        await using var kit = await Kit.CreateAsync(fixture);

        var first = await kit.RaiseAsync("run1");
        var second = await kit.RaiseAsync("run1");

        first.Created.Should().BeTrue();
        second.Created.Should().BeFalse();
        second.Id.Should().Be(first.Id).And.MatchRegex("^m[0-9a-f]{32}$");
        ((long)second.RaisedAt).Should().BeGreaterThanOrEqualTo((long)first.RaisedAt);
        (await kit.FieldsAsync()).Should().BeEquivalentTo(new Dictionary<string, string> { ["g"] = first.Id, ["r"] = "run1", ["t"] = second.RaisedAt.ToString() });
        (await kit.Record.RaisedAtAsync(Ct)).Should().Be(second.RaisedAt);
        (await kit.Db.KeyTimeToLiveAsync(kit.Key)).Should().BeNull();
    }

    [Fact]
    public async Task Another_run_id_makes_a_new_id_and_drops_the_receipts()
    {
        await using var kit = await Kit.CreateAsync(fixture);
        var first = await kit.RaiseAsync("run1", Receipt, "token");

        var second = await kit.RaiseAsync("run2");
        var back = await kit.RaiseAsync("run1");

        second.Created.Should().BeTrue();
        new[] { first.Id, second.Id, back.Id }.Should().OnlyHaveUniqueItems("the way back to the first process is another history");
        (await kit.FieldsAsync()).Keys.Should().BeEquivalentTo("g", "r", "t");
    }

    [Fact]
    public async Task A_raise_that_closes_a_proof_leaves_another_mark_as_it_is()
    {
        await using var kit = await Kit.CreateAsync(fixture);
        var write = await kit.RaiseAsync("run1");
        var promoted = await kit.RaiseAsync("run2", Receipt, "token");
        var fields = await kit.FieldsAsync();

        var close = await kit.CloseAsync("run1", write.Id);

        close!.Value.Id.Should().Be(promoted.Id, "the proof then compares it with the id at its write");
        (await kit.FieldsAsync()).Should().BeEquivalentTo(fields);
        (await kit.RaiseAsync("run2")).Id.Should().Be(promoted.Id, "one failover is one change");
    }

    [Fact]
    public async Task A_raise_that_closes_a_proof_renews_its_own_mark_and_makes_none()
    {
        await using var kit = await Kit.CreateAsync(fixture);
        (await kit.CloseAsync("run1", "m" + new string('0', 32))).Should().BeNull();
        (await kit.Db.KeyExistsAsync(kit.Key)).Should().BeFalse();
        var write = await kit.RaiseAsync("run1");
        await kit.Db.HashSetAsync(kit.Key, "t", (long)write.RaisedAt - 7_000);

        var close = await kit.CloseAsync("run1", write.Id);

        close!.Value.Id.Should().Be(write.Id);
        ((long)close.Value.RaisedAt).Should().BeGreaterThanOrEqualTo((long)write.RaisedAt);
    }

    [Theory]
    [InlineData(-11_000, false)]
    [InlineData(-7_000, true)]
    [InlineData(7_000, true)]
    [InlineData(20_000, false)]
    public async Task A_time_more_than_ten_seconds_away_in_either_direction_makes_a_new_id(int offset, bool kept)
    {
        await using var kit = await Kit.CreateAsync(fixture);
        var first = await kit.RaiseAsync("run1", Receipt, "token");
        await kit.Db.HashSetAsync(kit.Key, "t", (long)first.RaisedAt + offset);

        var second = await kit.RaiseAsync("run1");

        second.Created.Should().Be(!kept);
        (second.Id == first.Id).Should().Be(kept);
        (await kit.Db.HashExistsAsync(kit.Key, Receipt)).Should().Be(kept);
        ((long)second.RaisedAt).Should().BeInRange((long)first.RaisedAt, (long)first.RaisedAt + 5_000);
    }

    [Theory]
    [InlineData("t", "")]
    [InlineData("t", "x")]
    [InlineData("t", "nan")]
    [InlineData("t", "inf")]
    [InlineData("t", null)]
    [InlineData("r", null)]
    [InlineData("g", null)]
    [InlineData("g", "")]
    [InlineData("g", "m-")]
    [InlineData("g", "m0123456789abcdef:123456789abcdef0")]
    [InlineData("g", "m0123456789ABCDEF0123456789ABCDEF")]
    public async Task A_field_that_is_missing_or_unreadable_makes_a_new_id(string field, string? text)
    {
        await using var kit = await Kit.CreateAsync(fixture);
        var first = await kit.RaiseAsync("run1");
        _ = text is null ? await kit.Db.HashDeleteAsync(kit.Key, field) : await kit.Db.HashSetAsync(kit.Key, field, text);

        var second = await kit.RaiseAsync("run1");

        second.Created.Should().BeTrue();
        second.Id.Should().NotBe(first.Id);
    }

    [Fact]
    public async Task A_key_of_another_type_is_an_error_and_stays()
    {
        await using var kit = await Kit.CreateAsync(fixture);
        await kit.Db.StringSetAsync(kit.Key, "x");

        await FluentActions.Awaiting(() => kit.RaiseAsync("run1")).Should().ThrowAsync<RedisServerException>();

        (await kit.Db.StringGetAsync(kit.Key)).Should().Be("x");
        (await kit.Source("n1").ReadAsync(RecordSide.Dst, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_receipt_passes_once_and_never_twice()
    {
        await using var kit = await Kit.CreateAsync(fixture);
        var raise = await kit.RaiseAsync("run1", Receipt, "token");

        (await kit.CheckAsync(raise.Id, Receipt, "token")).Should().Be(1);
        (await kit.CheckAsync(raise.Id, Receipt, "token")).Should().Be(-6);
        (await kit.FieldsAsync()).Should().NotContainKey(Receipt);
    }

    [Theory]
    [InlineData(true, "other")]
    [InlineData(true, "")]
    [InlineData(false, "token")]
    public async Task A_wrong_token_or_id_is_refused_and_the_receipt_stays(bool sameId, string token)
    {
        await using var kit = await Kit.CreateAsync(fixture);
        var raise = await kit.RaiseAsync("run1", Receipt, "token");

        (await kit.CheckAsync(sameId ? raise.Id : "m" + new string('0', 32), Receipt, token)).Should().Be(-6);

        (await kit.CheckAsync(raise.Id, Receipt, "token")).Should().Be(1);
    }

    [Theory]
    [InlineData("-11000")]
    [InlineData("20000")]
    [InlineData("x")]
    [InlineData("nan")]
    [InlineData(null)]
    public async Task A_receipt_of_a_mark_that_nobody_raised_in_time_is_refused_for_good(string? age)
    {
        await using var kit = await Kit.CreateAsync(fixture);
        var raise = await kit.RaiseAsync("run1", Receipt, "token");
        _ = age is null
            ? await kit.Db.HashDeleteAsync(kit.Key, "t")
            : await kit.Db.HashSetAsync(kit.Key, "t", long.TryParse(age, out var offset) ? (long)raise.RaisedAt + offset : age);

        (await kit.CheckAsync(raise.Id, Receipt, "token")).Should().Be(-6);

        await kit.Db.HashSetAsync(kit.Key, "t", raise.RaisedAt);
        (await kit.CheckAsync(raise.Id, Receipt, "token")).Should().Be(-6, "a refused receipt does not come back");
    }

    [Theory]
    [InlineData(-7_000)]
    [InlineData(7_000)]
    public async Task A_receipt_passes_while_the_mark_is_within_ten_seconds(int offset)
    {
        await using var kit = await Kit.CreateAsync(fixture);
        var raise = await kit.RaiseAsync("run1", Receipt, "token");
        await kit.Db.HashSetAsync(kit.Key, "t", (long)raise.RaisedAt + offset);

        (await kit.CheckAsync(raise.Id, Receipt, "token")).Should().Be(1);
    }

    [Fact]
    public async Task The_mark_lands_under_the_prefix_and_in_the_database_of_the_connection()
    {
        await using var kit = await Kit.CreateAsync(fixture, database: 3);

        var generation = await kit.Source("n1").ReadAsync(RecordSide.Dst, Ct);

        var physical = kit.Prefix + "lib:mg:mark";
        (await kit.Mux.GetDatabase(3).HashGetAsync(physical, "g")).Should().Be(generation!.Value.ReplicationId);
        (await kit.Mux.GetDatabase(0).KeyExistsAsync(physical)).Should().BeFalse();
        (await kit.Mux.GetDatabase(3).KeyExistsAsync("lib:mg:mark")).Should().BeFalse();
        (await kit.Record.RaisedAtAsync(Ct)).IsNull.Should().BeFalse("the look reads the same key");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_read_after_the_end_of_a_move_keeps_the_id_and_removes_the_expiry(bool receipt)
    {
        await using var kit = await Kit.CreateAsync(fixture);
        var source = kit.Source("n1");
        var generation = (await source.ReadAsync(RecordSide.Dst, Ct))!.Value;
        await kit.Record.ExpireAsync(Ct);
        (await kit.Db.KeyTimeToLiveAsync(kit.Key)).Should().BeCloseTo(TimeSpan.FromHours(1), TimeSpan.FromMinutes(1));

        if (receipt)
        {
            (await source.TakeReceiptAsync(RecordSide.Dst, "g1", generation, Ct)).Should().NotBeNull();
        }
        else
        {
            (await source.ReadAsync(RecordSide.Dst, Ct)).Should().Be(generation);
        }

        (await kit.Db.HashGetAsync(kit.Key, "g")).Should().Be(generation.ReplicationId);
        (await kit.Db.KeyTimeToLiveAsync(kit.Key)).Should().BeNull();
    }

    [Theory]
    [InlineData(-3_000, true)]
    [InlineData(-11_000, false)]
    public async Task A_raise_of_a_ticker_keeps_the_expiry_with_the_old_id_and_with_a_new_one(int offset, bool kept)
    {
        await using var kit = await Kit.CreateAsync(fixture);
        var source = kit.Source("n1");
        var generation = (await source.ReadAsync(RecordSide.Dst, Ct))!.Value;
        var seen = (long)await kit.Record.RaisedAtAsync(Ct) + offset;
        await kit.Db.HashSetAsync(kit.Key, "t", seen);
        await kit.Record.ExpireAsync(Ct);

        var raisedAt = await source.RaiseSeenAsync(RecordSide.Dst, seen, Ct);

        ((long)raisedAt!.Value).Should().BeGreaterThan(seen);
        (await kit.Db.HashGetAsync(kit.Key, "g") == generation.ReplicationId).Should().Be(kept);
        (await kit.Db.KeyTimeToLiveAsync(kit.Key)).Should().BeCloseTo(TimeSpan.FromHours(1), TimeSpan.FromMinutes(1));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_raise_of_a_ticker_writes_nothing_when_the_mark_is_gone_or_another_one_raised_it(bool gone)
    {
        await using var kit = await Kit.CreateAsync(fixture);
        await kit.Source("n0").ReadAsync(RecordSide.Dst, Ct);
        var raisedAt = await kit.Record.RaisedAtAsync(Ct);
        await kit.Db.HashSetAsync(kit.Key, "t", (long)raisedAt - 3_000);
        var tickers = new List<MarkTicker>();
        var between = Task.CompletedTask;
        var slow = kit.Source("n1", beforeRaise: () => between = gone ? kit.Db.KeyDeleteAsync(kit.Key) : tickers[1].TickAsync(0, Ct));
        tickers.Add(new MarkTicker(slow, [RecordSide.Dst], () => true, new ManualTimeProvider()));
        tickers.Add(new MarkTicker(kit.Source("n2"), [RecordSide.Dst], () => true, new ManualTimeProvider()));
        await tickers[0].TickAsync(0, Ct);
        await tickers[1].TickAsync(0, Ct);

        await tickers[0].TickAsync(0, Ct);
        await between;

        var after = await kit.Record.RaisedAtAsync(Ct);
        after.Should().Be(gone ? RedisValue.Null : kit.LastEval[1]);
        kit.LastEval.Should().Equal(RedisValue.EmptyString, gone ? RedisValue.EmptyString : after, 0);
    }

    [Fact]
    public async Task A_check_without_a_mark_is_refused()
    {
        await using var kit = await Kit.CreateAsync(fixture);

        (await kit.CheckAsync("m" + new string('0', 32), Receipt, "token")).Should().Be(-6);
        (await kit.CheckAsync(string.Empty, Receipt, string.Empty)).Should().Be(-6);
    }

    [Fact]
    public async Task A_raise_goes_through_after_the_server_forgot_the_script()
    {
        await using var kit = await Kit.CreateAsync(fixture);
        var first = await kit.RaiseAsync("run1");

        // Sent on another connection, so the client still takes the script for loaded.
        await using (var other = await ConnectionMultiplexer.ConnectAsync($"{TwoServerFixture.Dst},allowAdmin=true"))
        {
            await other.GetServers().Single().ScriptFlushAsync();
        }

        (await kit.RaiseAsync("run1")).Id.Should().Be(first.Id);
    }

    [Fact]
    public async Task Two_nodes_read_one_generation_and_their_receipts_are_apart()
    {
        await using var kit = await Kit.CreateAsync(fixture);
        var (one, two) = (kit.Source("n1"), kit.Source("n2"));

        var generation = (await one.ReadAsync(RecordSide.Dst, Ct))!.Value;
        (await two.ReadAsync(RecordSide.Dst, Ct)).Should().Be(generation);
        generation.RunId.Should().Be(ConnectionProof.InfoField((string?)await kit.Mux.GetServers().Single().ExecuteAsync("INFO", "server"), "run_id:"));

        var receipts = new[]
        {
            await one.TakeReceiptAsync(RecordSide.Dst, "g1", generation, Ct),
            await one.TakeReceiptAsync(RecordSide.Dst, "g2", generation, Ct),
            await two.TakeReceiptAsync(RecordSide.Dst, "g1", generation, Ct),
        };

        foreach (var receipt in receipts)
        {
            (await kit.CheckAsync(receipt!.Id, receipt.Field, receipt.Token)).Should().Be(1);
            (await kit.CheckAsync(receipt.Id, receipt.Field, receipt.Token)).Should().Be(-6);
        }
    }

    [Fact]
    public async Task A_script_prepared_before_the_mark_was_replaced_is_refused()
    {
        await using var kit = await Kit.CreateAsync(fixture);
        var source = kit.Source("n1");
        var generation = (await source.ReadAsync(RecordSide.Dst, Ct))!.Value;
        var receipt = (await source.TakeReceiptAsync(RecordSide.Dst, "g1", generation, Ct))!;
        var raisedAt = await kit.Record.RaisedAtAsync(Ct);
        await kit.Db.HashSetAsync(kit.Key, "t", (long)raisedAt - 11_000);

        var next = await kit.Source("n2").ReadAsync(RecordSide.Dst, Ct);

        next.Should().NotBeNull().And.NotBe(generation);
        (await kit.CheckAsync(receipt.Id, receipt.Field, receipt.Token)).Should().Be(-6);
        (await source.TakeReceiptAsync(RecordSide.Dst, "g1", generation, Ct)).Should().BeNull();
    }

    private sealed class Kit : IAsyncDisposable
    {
        private Kit(ConnectionMultiplexer mux, int database)
        {
            Mux = mux;
            Db = mux.GetDatabase(database).WithKeyPrefix(Prefix);
            Record = new MarkRecord(Db, Key);
        }

        public ConnectionMultiplexer Mux { get; }

        public string Prefix { get; } = $"k{Guid.NewGuid():N}:";

        public IDatabase Db { get; }

        public RedisKey Key { get; } = new MoveKeyNames(string.Empty, "lib:", cluster: false).Mark;

        public MarkRecord Record { get; }

        /// <summary>The reply of the last raise that a source with a hook sent.</summary>
        public RedisValue[] LastEval { get; private set; } = [];

        public static async Task<Kit> CreateAsync(TwoServerFixture fixture, int database = 0)
        {
            Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1, TWO_SERVER_SRC and TWO_SERVER_DST to run.");
            return new Kit(await ConnectionMultiplexer.ConnectAsync($"{TwoServerFixture.Dst},allowAdmin=true"), database);
        }

        /// <summary>A source of one node; the hook ends before its raise is sent.</summary>
        public MarkedGenerationSource Source(string node, Func<Task>? beforeRaise = null) =>
            new(_ => beforeRaise is null ? Record : new MarkRecord(Hooked(beforeRaise), Key), node, new ManualTimeProvider());

        public async Task<MarkRaise> RaiseAsync(string runId, string? field = null, string? token = null) =>
            (await Record.RaiseAsync(Mux.GetServers().Single(), runId, field is null ? null : new MarkReceipt(string.Empty, field, token!), Ct))!.Value;

        public Task<MarkRaise?> CloseAsync(string runId, string id) => Record.RaiseHeldAsync(Mux.GetServers().Single(), runId, id, Ct);

        public async Task<long> CheckAsync(string id, string field, string token) =>
            (long)await Db.ScriptEvaluateAsync(Guarded, [Key], [id, field, token]);

        public async Task<Dictionary<string, string>> FieldsAsync() =>
            (await Db.HashGetAllAsync(Key)).ToDictionary(entry => entry.Name.ToString(), entry => entry.Value.ToString());

        public async ValueTask DisposeAsync()
        {
            await Db.KeyDeleteAsync(Key);
            await Mux.DisposeAsync();
        }

        private IDatabase Hooked(Func<Task> beforeRaise)
        {
            var server = InterceptingProxy.Wrap(Mux.GetServers().Single(), (method, args) =>
                method.Name == nameof(IServer.ExecuteAsync) && args is [int database, "EVAL", ICollection<object> call, CommandFlags flags] ? EvalAsync(database, call, flags) : InterceptingProxy.Proceed);
            var connection = InterceptingProxy.Wrap<IConnectionMultiplexer>(Mux, (method, _) => method.Name == nameof(IConnectionMultiplexer.GetServer) ? server : InterceptingProxy.Proceed);
            return InterceptingProxy.Wrap(Db, (method, _) => method.Name == "get_" + nameof(IDatabase.Multiplexer) ? connection : InterceptingProxy.Proceed);

            async Task<RedisResult> EvalAsync(int database, ICollection<object> call, CommandFlags flags)
            {
                await beforeRaise();
                var reply = await Mux.GetServers().Single().ExecuteAsync(database, "EVAL", call, flags);
                LastEval = (RedisValue[])reply!;
                return reply;
            }
        }
    }
}
