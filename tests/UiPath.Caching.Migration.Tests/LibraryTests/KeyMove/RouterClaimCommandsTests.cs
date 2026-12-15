using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The operator's release and certify of a router claim, over the end its durable state and committed records show.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class RouterClaimCommandsTests(RedisContainerFixture fixture) : IAsyncLifetime
{
    private const string Skip = "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.";
    private const string Token = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    private const string Group = "g1";
    private const string Field = "rt:" + Group;
    private const string Open = "open|" + Token + "|rt|";
    private const string Confirm = "n";
    private const string Id = "i7";

    private readonly RedisKey _key = $"routerclaimcmd:mx:{{{Guid.NewGuid():N}}}";
    private ConnectionMultiplexer? _mux;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private IDatabase Db => _mux!.GetDatabase();

    public async ValueTask InitializeAsync()
    {
        if (fixture.Enabled)
        {
            _mux = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_mux is not null)
        {
            await Db.KeyDeleteAsync(_key);
            await _mux.DisposeAsync();
        }
    }

    [Theory]
    [InlineData(KeyMoveStates.Done, "closed|" + Token + "|rt|7:S5")]
    [InlineData(KeyMoveStates.Off, "idle|" + Token + "|rt|7:S0")]
    public async Task An_open_router_claim_under_an_ended_move_needs_certify_and_certify_settles_it(string end, string settled)
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await Db.HashSetAsync(_key, Field, Open);
        var state = State(end, durable: true, swept: end == KeyMoveStates.Done ? Id : string.Empty);
        var commands = Commands(state, Record(end, committed: true));

        (await commands.ReleaseAsync(Group, Open, Confirm, Ct)).Should().Be(ClaimCommandOutcome.NeedsCertify);
        (await Db.HashGetAsync(_key, Field)).ToString().Should().Be(Open);

        (await commands.CertifyAsync(Group, Open, Confirm, Ct)).Should().Be(ClaimCommandOutcome.DoneUnconfirmed, "the test server has no replica to confirm the settle");
        (await Db.HashGetAsync(_key, Field)).ToString().Should().Be(settled);
    }

    [Theory]
    [InlineData("done_not_swept")]
    [InlineData("record_not_committed")]
    [InlineData("record_of_another_identity")]
    [InlineData("off_not_durable")]
    [InlineData("record_of_another_ep")]
    [InlineData("record_of_another_state")]
    [InlineData("done_swept_by_another_id")]
    public async Task Without_a_committed_record_of_a_durable_end_the_claim_has_no_evidence(string gap)
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await Db.HashSetAsync(_key, Field, Open);
        var (state, record) = gap switch
        {
            "done_not_swept" => (State(KeyMoveStates.Done, durable: true, swept: string.Empty), Record(KeyMoveStates.Done, committed: true)),
            "record_not_committed" => (State(KeyMoveStates.Done, durable: true, swept: Id), Record(KeyMoveStates.Done, committed: false)),
            "record_of_another_identity" => (State(KeyMoveStates.Done, durable: true, swept: Id), Record(KeyMoveStates.Done, committed: true, id: "i6")),
            "record_of_another_ep" => (State(KeyMoveStates.Done, durable: true, swept: Id), Record(KeyMoveStates.Done, committed: true, ep: "6")),
            "record_of_another_state" => (State(KeyMoveStates.Done, durable: true, swept: Id), Record(KeyMoveStates.Copying, committed: true)),
            "done_swept_by_another_id" => (State(KeyMoveStates.Done, durable: true, swept: "i6"), Record(KeyMoveStates.Done, committed: true)),
            _ => (State(KeyMoveStates.Off, durable: false, swept: string.Empty), Record(KeyMoveStates.Off, committed: true)),
        };

        (await Commands(state, record).CertifyAsync(Group, Open, Confirm, Ct)).Should().Be(ClaimCommandOutcome.NoEvidence);

        (await Db.HashGetAsync(_key, Field)).ToString().Should().Be(Open);
    }

    [Theory]
    [InlineData("DoneUnconfirmed", true)]
    [InlineData("Done", false)]
    [InlineData("Changed", false)]
    [InlineData("Unknown", false)]
    public void Only_a_claim_command_no_replica_confirmed_raises_wait_skipped(string name, bool alerted)
    {
        var outcome = Enum.Parse<ClaimCommandOutcome>(name);
        var alerts = new List<KeyMoveAlert>();

        KeyMoveNode.Reported(Group, outcome, alerts.Add).Should().Be(outcome);

        alerts.Should().BeEquivalentTo(alerted ? [new KeyMoveAlert(Group, "wait_skipped", "claim")] : Array.Empty<KeyMoveAlert>());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_router_claim_of_a_move_that_shows_no_end_is_released_only_by_its_exact_value(bool lostState)
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await Db.HashSetAsync(_key, Field, Open);
        var commands = lostState ? Commands(null) : Commands(State(KeyMoveStates.Copying, durable: true, swept: string.Empty), Record(KeyMoveStates.Copying, committed: true));

        (await commands.ReleaseAsync(Group, "open|bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb|rt|", Confirm, Ct)).Should().Be(ClaimCommandOutcome.Changed);
        (await Db.HashGetAsync(_key, Field)).ToString().Should().Be(Open);

        (await commands.ReleaseAsync(Group, Open, Confirm, Ct)).Should().Be(ClaimCommandOutcome.Done);
        (await Db.HashExistsAsync(_key, Field)).Should().BeFalse();
    }

    [Theory]
    [InlineData(KeyMoveStates.Done)]
    [InlineData(KeyMoveStates.Off)]
    public async Task A_state_that_shows_an_end_with_no_record_needs_certify(string end)
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await Db.HashSetAsync(_key, Field, Open);

        (await Commands(State(end, durable: true, swept: string.Empty)).ReleaseAsync(Group, Open, Confirm, Ct)).Should().Be(ClaimCommandOutcome.NeedsCertify);

        (await Db.HashGetAsync(_key, Field)).ToString().Should().Be(Open);
    }

    [Theory]
    [InlineData(true, "DoneUnconfirmed")]
    [InlineData(false, "Refused")]
    public async Task A_node_claim_command_reports_the_outcome_of_its_claims_and_is_refused_without_them(bool kept, string expected)
    {
        var alerts = new List<KeyMoveAlert>();
        var claims = kept ? new Unconfirmed() : null;

        (await KeyMoveNode.RunClaimAsync(claims, Group, c => c.ReleaseAsync(Group, Open, Confirm, Ct), alerts.Add)).Should().Be(Enum.Parse<ClaimCommandOutcome>(expected));

        alerts.Should().BeEquivalentTo(kept ? [new KeyMoveAlert(Group, "wait_skipped", "claim")] : Array.Empty<KeyMoveAlert>());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_certify_whose_end_moved_after_its_evidence_read_refuses_the_close_and_a_later_certify_settles_it(bool movedToAnotherEnd)
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await Db.HashSetAsync(_key, Field, Open);
        var claims = new ClaimOperator(new ClaimStore(Db, _key, useScripts: true, fixture.ServerVersion), new MovedEnd(movedToAnotherEnd ? new ClaimTerminal(8, false, $"{Token}:8:{KeyMoveStates.Off}") : null));

        (await claims.CertifyAsync(Field, Open, Confirm, Ct)).Should().Be(ClaimCommandOutcome.Refused);

        var left = (await Db.HashGetAsync(_key, Field)).ToString();
        left.Should().Be($"open|{Token}|rt|7:{KeyMoveStates.Done}", "a state that moved during the command must not see its claim closed");
        var commands = Commands(State(KeyMoveStates.Done, durable: true, swept: Id), Record(KeyMoveStates.Done, committed: true));
        (await commands.CertifyAsync(Group, left, Confirm, Ct)).Should().Be(ClaimCommandOutcome.DoneUnconfirmed, "the cert matches the end the evidence shows again");
        (await Db.HashGetAsync(_key, Field)).ToString().Should().Be($"closed|{Token}|rt|7:{KeyMoveStates.Done}");
    }

    [Fact]
    public async Task A_certify_over_a_cert_of_another_end_is_refused()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var left = $"open|{Token}|rt|6:{KeyMoveStates.Done}";
        await Db.HashSetAsync(_key, Field, left);

        (await Commands(State(KeyMoveStates.Done, durable: true, swept: Id), Record(KeyMoveStates.Done, committed: true)).CertifyAsync(Group, left, Confirm, Ct)).Should().Be(ClaimCommandOutcome.Refused);

        (await Db.HashGetAsync(_key, Field)).ToString().Should().Be(left);
    }

    [Fact]
    public async Task A_record_that_shows_an_end_after_a_lost_state_needs_certify()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await Db.HashSetAsync(_key, Field, Open);

        (await Commands(null, Record(KeyMoveStates.Off, committed: true)).ReleaseAsync(Group, Open, Confirm, Ct)).Should().Be(ClaimCommandOutcome.NeedsCertify);

        (await Db.HashGetAsync(_key, Field)).ToString().Should().Be(Open);
    }

    private static StateRecord State(string state, bool durable, string swept) =>
        new(state, "fwd", 7, Id, durable, 0, string.Empty, null, string.Empty, string.Empty, string.Empty, swept, Token, state == KeyMoveStates.Off ? $"{Token}:7:{KeyMoveStates.Off}" : string.Empty);

    private static Dictionary<string, string> Record(string state, bool committed, string id = Id, string ep = "7") => new()
    {
        [StateFields.State] = state,
        [StateFields.Ep] = ep,
        [StateFields.Id] = id,
        [StateFields.Durable] = committed ? "1" : "0",
    };

    private RouterClaimCommands Commands(StateRecord? state, params Dictionary<string, string>[] records)
    {
        var store = new ClaimStore(Db, _key, useScripts: true, fixture.ServerVersion);
        return new(new ClaimOperator(store, new RouterClaimEvidence(new Records(records), (_, _) => Task.FromResult(state))), store);
    }

    private sealed class MovedEnd(ClaimTerminal? moved) : IClaimEvidence
    {
        private int _reads;

        public Task<ClaimTerminal?> ReadTerminalAsync(string group, CancellationToken cancellationToken) =>
            Task.FromResult(Interlocked.Increment(ref _reads) == 1 ? new ClaimTerminal(7, true, null) : moved);

        public Task<bool> ShowsTerminalAsync(string group, CancellationToken cancellationToken) => Task.FromResult(true);

        public Task<bool> RemovableAsync(string group, CancellationToken cancellationToken) => Task.FromResult(false);
    }

    private sealed class Unconfirmed : IClaimCommands
    {
        public Task<ClaimCommandOutcome> ReleaseAsync(string group, string expected, string confirm, CancellationToken cancellationToken) => Task.FromResult(ClaimCommandOutcome.DoneUnconfirmed);

        public Task<ClaimCommandOutcome> CertifyAsync(string group, string expected, string confirm, CancellationToken cancellationToken) => Task.FromResult(ClaimCommandOutcome.DoneUnconfirmed);

        public Task<string?> ReadAsync(string group) => Task.FromResult<string?>(null);
    }

    private sealed class Records(Dictionary<string, string>[] records) : IRecordReader
    {
        public Task<IReadOnlyList<(RecordSide Side, int Slot, IReadOnlyDictionary<string, string> Fields)>> ReadAllAsync(string group, CancellationToken cancellationToken) =>
            Task.FromResult<IReadOnlyList<(RecordSide Side, int Slot, IReadOnlyDictionary<string, string> Fields)>>([.. records.Select((fields, slot) => (RecordSide.Src, slot, (IReadOnlyDictionary<string, string>)fields))]);

        public Task<IReadOnlyDictionary<string, string>> ReadSampledAsync(string group, ControlSample sample, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
    }
}
