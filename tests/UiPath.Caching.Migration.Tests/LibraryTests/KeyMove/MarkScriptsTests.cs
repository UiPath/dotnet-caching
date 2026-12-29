using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Migration.KeyMove;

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
        private Kit(ConnectionMultiplexer mux)
        {
            Mux = mux;
            Db = mux.GetDatabase().WithKeyPrefix($"k{Guid.NewGuid():N}:");
            Record = new MarkRecord(Db, Key);
        }

        public ConnectionMultiplexer Mux { get; }

        public IDatabase Db { get; }

        public RedisKey Key { get; } = new MoveKeyNames(string.Empty, "lib:", cluster: false).Mark;

        public MarkRecord Record { get; }

        public static async Task<Kit> CreateAsync(TwoServerFixture fixture)
        {
            Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1, TWO_SERVER_SRC and TWO_SERVER_DST to run.");
            return new Kit(await ConnectionMultiplexer.ConnectAsync($"{TwoServerFixture.Dst},allowAdmin=true"));
        }

        public MarkedGenerationSource Source(string node) => new(_ => Record, node, new ManualTimeProvider());

        public async Task<MarkRaise> RaiseAsync(string runId, string? field = null, string? token = null) =>
            (await Record.RaiseAsync(runId, field, token, Ct))!.Value;

        public async Task<long> CheckAsync(string id, string field, string token) =>
            (long)await Db.ScriptEvaluateAsync(Guarded, [Key], [id, field, token]);

        public async Task<Dictionary<string, string>> FieldsAsync() =>
            (await Db.HashGetAllAsync(Key)).ToDictionary(entry => entry.Name.ToString(), entry => entry.Value.ToString());

        public async ValueTask DisposeAsync()
        {
            await Db.KeyDeleteAsync(Key);
            await Mux.DisposeAsync();
        }
    }
}
