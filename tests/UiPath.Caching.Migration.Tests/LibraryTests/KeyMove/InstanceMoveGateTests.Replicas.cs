using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceMoveGateTests
{
    [Theory]
    [InlineData(null, 0, false, null)]
    [InlineData(null, 0, true, null)]
    [InlineData(1, 0, true, null)]
    [InlineData(1, 0, false, "replica_unhealthy")]
    [InlineData(2, 1, true, "replica_unhealthy")]
    [InlineData(0, 1, true, "replicas_mismatch")]
    [InlineData(null, null, false, null)]
    [InlineData(null, null, true, null)]
    [InlineData(1, null, true, null)]
    [InlineData(1, null, false, "replica_unhealthy")]
    [InlineData(0, null, false, null)]
    [InlineData(0, null, true, null)]
    [Trait("Category", "Integration")]
    public async Task A_start_judges_the_replicas_of_a_side_by_its_count_and_by_what_WAIT_answered(int? expected, int? listed, bool confirmed, string? refusal)
    {
        await using var fixture = new RedisContainerFixture();
        await fixture.InitializeAsync();
        await using var replicas = await ReplicaSide.OpenAsync(fixture, expected, listed);
        var input = replicas.Wire(Ready(), confirmed);

        var failures = await CheckAsync(input);

        IEnumerable<string> wanted = refusal is null ? [] : ["src:" + refusal];
        failures.Where(failure => failure.Gate == KeyMoveGateIds.StartServerPreflight).Select(failure => failure.Reason)
            .Should().Equal(wanted);
    }

    [Theory]
    [InlineData("copy", false, null, null, true, null)]
    [InlineData("copy", false, null, null, false, "src:replica_unhealthy")]
    [InlineData("copy", false, ReplicaMode.Confirmed, null, false, null)]
    [InlineData("copy", false, ReplicaMode.Unconfirmed, null, true, "src:replica_unhealthy")]
    [InlineData("copy", true, null, null, false, "dst:replica_unhealthy")]
    [InlineData("close", false, null, null, true, null)]
    [InlineData("close", false, null, null, false, "src:replica_unhealthy")]
    [InlineData("close", false, ReplicaMode.Unconfirmed, null, true, "src:replica_unhealthy")]
    [InlineData("close", true, null, null, false, "dst:replica_unhealthy")]
    [InlineData("resume", false, null, null, true, null)]
    [InlineData("resume", false, null, null, false, "src:replica_unhealthy")]
    [InlineData("resume", false, ReplicaMode.Unconfirmed, null, true, "src:replica_unhealthy")]
    [InlineData("resume", false, null, "Confirmed", false, null)]
    [InlineData("resume", false, null, "Unconfirmed", true, "src:replica_unhealthy")]
    [Trait("Category", "Integration")]
    public async Task A_hidden_list_passes_by_the_approved_or_stored_mode_and_without_one_only_when_the_writes_wait(
        string step, bool destination, object? stored, string? approved, bool probed, string? refusal)
    {
        await using var fixture = new RedisContainerFixture();
        await fixture.InitializeAsync();
        await using var replicas = await ReplicaSide.OpenAsync(fixture, 1, 0);
        var judged = destination ? RecordSide.Dst : RecordSide.Src;
        var modes = Substitute.For<IReplicaModes>();
        modes.ReadAsync(judged, Arg.Any<CancellationToken>()).Returns((ReplicaMode?)stored);

        // The other side answers the opposite, so a check that asks about it gets the row wrong.
        var rules = new ReplicaRules(modes, side => side == judged ? probed : !probed);

        var failures = step switch
        {
            "copy" => await CopyAsync(replicas.Wire(Ready(), confirmed: true, judged) with { ReplicaModes = rules }),
            "close" => await CloseAsync(replicas, rules, judged),
            _ => await ResumeAsync(replicas, rules, approved),
        };

        IEnumerable<string> wanted = refusal is null ? [] : [refusal];
        failures.Where(failure => failure.Gate == KeyMoveGateIds.StartServerPreflight).Select(failure => failure.Reason)
            .Should().Equal(wanted);
    }

    private static async Task<IReadOnlyList<GateFailure>> CloseAsync(ReplicaSide replicas, ReplicaRules rules, RecordSide judged)
    {
        var input = WithOwnClaims(Ready());
        var copied = PlannerKit.State(KeyMoveStates.Copied, nPop: 1, claim: OwnToken, residue: new Dictionary<string, long> { ["a"] = 0 })
            .With((StateFields.CopiedAt, "1"));
        var start = PlannerKit.Input(copied, [PlannerKit.Advert("node", fl: 5, acks: copied)], PlannerKit.Verdict(5));
        input = WithViews(input with { Start = start, ReadCanary = (_, _, _) => Task.FromResult<InstanceCanaryEvidence?>(Canary(copied, input.Time.GetUtcNow(), input.Time)) });
        input = replicas.Wire(input, confirmed: true, judged) with { ReplicaModes = rules };
        var target = TwoServerKit.Target(copied, KeyMoveStates.Done) with { NPop = 1 };
        var options = PlannerKit.Defaults with { CloseDelay = TimeSpan.Zero, CloseConfirm = TimeSpan.Zero };

        return (await InstanceMoveGates.BeforeCloseAsync(input, options, target, Ct)).Failures;
    }

    private static async Task<IReadOnlyList<GateFailure>> ResumeAsync(ReplicaSide replicas, ReplicaRules rules, string? approved)
    {
        var (input, pending) = PendingStart(durable: false, approved is null ? null : $"{{id}}:{approved}:Confirmed", marker: false);
        input = replicas.Wire(input, confirmed: true) with { ReplicaModes = rules };

        return (await InstanceMoveGates.WithRecovery(new SequenceOptions(), input, PlannerKit.Defaults).RecheckInstanceGate!(Group, pending, Ct)).Failures;
    }

    // One side read by the real checker over the test server, with the answer to ROLE replaced.
    private sealed class ReplicaSide(ConnectionMultiplexer mux, ConnectionMultiplexer admin, PreflightChecker checker) : IAsyncDisposable
    {
        public static async Task<ReplicaSide> OpenAsync(RedisContainerFixture fixture, int? expected, int? listed)
        {
            Assert.SkipUnless(fixture.Enabled && !fixture.IsCluster, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
            var mux = await SettledConnections.ConnectAsync(fixture.ConnectionString);
            var admin = await SettledConnections.ConnectAsync(fixture.ConnectionString + ",allowAdmin=true");
            var options = new KeyMoveStateOptions
            {
                ExpectedReplicasPerMaster = expected,
                ExpectedReplicasFromSettings = expected is not null,
                EvictionPolicy = "noeviction",
                ClockSkewBound = Timeout.InfiniteTimeSpan,
            };
            var topology = new MultiplexerTopology(RoleAnswering(mux, listed), string.Empty, true, mux.GetServers()[0].Version, expected);
            return new ReplicaSide(mux, admin, new PreflightChecker(topology, options));
        }

        public InstanceMoveGateInput Wire(InstanceMoveGateInput input, bool confirmed, RecordSide role = RecordSide.Src)
        {
            InstanceMoveGateSide Read(InstanceMoveGateSide side) => side with
            {
                // The reading is of the real server, so the side's capabilities name that primary.
                Capabilities = side.Capabilities! with { Masters = [side.Capabilities.Masters[0] with { EndPoint = mux.GetEndPoints()[0] }] },
                ReadPreflight = token => checker.CheckInstanceAsync(role, input.Time, token, admin),
                ReadStartWait = (_, _) => Task.FromResult<InstanceDurabilityReading?>(Reading(role, input.Time, confirmed, confirmed ? null : "wait_unconfirmed:one:1")),
            };

            return role == RecordSide.Src ? input with { Source = Read(input.Source) } : input with { Destination = Read(input.Destination) };
        }

        public async ValueTask DisposeAsync()
        {
            await mux.DisposeAsync();
            await admin.DisposeAsync();
        }

        // Null answers ROLE as a server that refuses it.
        private static IConnectionMultiplexer RoleAnswering(ConnectionMultiplexer mux, int? listed) => InterceptingProxy.Wrap<IConnectionMultiplexer>(mux, (method, args) =>
            method.Name == nameof(IConnectionMultiplexer.GetServer) && args[0] is EndPoint endpoint
                ? InterceptingProxy.Wrap(mux.GetServer(endpoint), (command, sent) => command.Name == nameof(IServer.ExecuteAsync) && sent[0] is "ROLE" ? Role(listed) : InterceptingProxy.Proceed)
                : InterceptingProxy.Proceed);

        private static Task<RedisResult> Role(int? listed)
        {
            if (listed is not { } count)
            {
                return Task.FromException<RedisResult>(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM this user has no permissions to run the 'role' command"));
            }

            var peers = Enumerable.Range(0, count).Select(i => RedisResult.Create([(RedisValue)"127.0.0.1", (RedisValue)(1 + i), (RedisValue)0])).ToArray();
            return Task.FromResult(RedisResult.Create([RedisResult.Create((RedisValue)"master"), RedisResult.Create((RedisValue)0), RedisResult.Create(peers)]));
        }
    }
}
