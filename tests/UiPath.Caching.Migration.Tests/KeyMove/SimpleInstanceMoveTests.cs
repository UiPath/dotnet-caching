using System.Text.RegularExpressions;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;
using UiPath.Caching.Tests.Redis;
using Load = UiPath.Caching.Migration.Tests.KeyMove.InstanceMoveEndToEndTests.Load;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>A move between two servers with the simple failover evidence: the mark holds through restarts, no script or transaction asks what a server may refuse there, and the app reads no old value.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed partial class SimpleInstanceMoveTests(TwoServerFixture fixture)
{
    private const int Copying = 3;
    private const int Copied = 4;
    private const int Done = 5;

    private static readonly Dictionary<string, string> Forced = new() { ["KeyMove:FailoverEvidence"] = nameof(FailoverEvidence.Simple) };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static string[] Sides => [TwoServerFixture.Src!, TwoServerFixture.Dst!];

    [Fact]
    public async Task A_simple_move_goes_there_and_back_and_then_to_its_end_and_the_app_reads_no_old_value()
    {
        await using var fleet = await StartAsync();
        var history = new InstanceMoveHistory();
        var load = new Load(fleet, history);
        await load.StageAsync("S0");
        await ForwardAsync(fleet, load, Copied);

        await fleet.SetFlagAsync(InstanceMoveFleet.Off);
        await fleet.AdvanceAsync(KeyMoveStates.Off, MoverPasses.Reverse);
        await EndAsync(fleet, state => state.State == KeyMoveStates.Off);
        await load.StageAsync("back at S0");

        await ForwardAsync(fleet, load, Done);
        await InstanceMoveEndToEndTests.SourceDrainedAsync(fleet);
        await fleet.StepUntilSweptAsync();
        await EndAsync(fleet, state => state.MoveFinished);
        await load.StageAsync("ended");

        history.Violations.Should().BeEmpty();
        var life = new List<TimeSpan?>();
        for (var step = 0; step < 20 && !(life.Count > 0 && life.TrueForAll(ttl => ttl is not null)); step++)
        {
            await fleet.StepAsync();
            life = await LifeAsync(fleet);
        }

        life.Should().OnlyContain(ttl => ttl > TimeSpan.Zero && ttl <= TimeSpan.FromHours(1), "the marks of a finished move expire");
    }

    [Fact]
    public async Task A_rolling_restart_of_every_node_while_the_group_copies_keeps_the_marks_of_both_servers()
    {
        await using var fleet = await StartAsync();
        var history = new InstanceMoveHistory();
        var load = new Load(fleet, history);
        await load.StageAsync("S0");
        await ForwardAsync(fleet, load, Copying);
        var marks = await MarksAsync(fleet);
        marks.Should().OnlyContain(mark => mark.StartsWith('m'));

        foreach (var node in new[] { 1, 0 })
        {
            await fleet.ReleaseLeaseAsync();
            await fleet.ReplaceNodeAsync(node);
            await fleet.ApplyAsync();
            await load.StageAsync($"node {node} replaced");
            (await MarksAsync(fleet)).Should().Equal(marks);
        }

        await fleet.SetFlagAsync(Copied);
        await fleet.AdvanceAsync(KeyMoveStates.Copied, steps: 90);
        await load.StageAsync("S4");
        (await MarksAsync(fleet)).Should().Equal(marks);
        fleet.Alerts.Should().NotContain(alert => alert.Detail.Contains("generation", StringComparison.Ordinal));
        history.Violations.Should().BeEmpty();
    }

    [Fact]
    public async Task A_node_that_would_use_the_strong_evidence_follows_the_move_of_a_leader_that_is_set_to_the_simple_one()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { NodeRouterSettings = node => node == "n0" ? Forced : null });
        var history = new InstanceMoveHistory();
        var load = new Load(fleet, history);
        EvidenceRun.StrongOnly("the second node chooses the mode by what the servers give.");
        fleet.EvidenceOf(1).Simple.Should().BeFalse("both servers give the strong evidence");
        await load.StageAsync("S0");
        await ForwardAsync(fleet, load, Copying);

        for (var look = 0; look < 200 && !fleet.EvidenceOf(1).Simple; look++)
        {
            fleet.Clock.Advance(TimeSpan.FromMilliseconds(500));
            await fleet.ApplyAsync();
        }

        fleet.EvidenceOf(1).Simple.Should().BeTrue(fleet.Diagnostics());
        await load.StageAsync("S3, one mode");
        await fleet.SetFlagAsync(Copied);
        await fleet.AdvanceAsync(KeyMoveStates.Copied);
        await load.StageAsync("S4");
        history.Violations.Should().BeEmpty();
    }

    [Fact]
    public async Task No_script_and_no_transaction_of_a_simple_move_asks_for_the_server_info_the_client_or_the_role()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1, TWO_SERVER_SRC and TWO_SERVER_DST to run.");
        await using var src = await RedisMonitor.StartAsync(TwoServerFixture.Src!, Ct);
        await using var dst = await RedisMonitor.StartAsync(TwoServerFixture.Dst!, Ct);
        await using (var fleet = await StartAsync())
        {
            var load = new Load(fleet, new InstanceMoveHistory());
            await load.StageAsync("S0");
            await ForwardAsync(fleet, load, Done);
            await fleet.StepUntilSweptAsync();
            await EndAsync(fleet, state => state.MoveFinished);
        }

        foreach (var (monitor, side) in new[] { (src, TwoServerFixture.Src!), (dst, TwoServerFixture.Dst!) })
        {
            await using var mux = await ConnectionMultiplexer.ConnectAsync(side);
            var inside = Inside(await monitor.SettleLinesAsync(mux.GetDatabase(), Ct));
            inside.Should().HaveCountGreaterThan(20, "the monitor saw what the scripts and transactions of the move ran");
            inside.Where(line => Refused().IsMatch(line)).Should().BeEmpty();
        }
    }

    // The commands that a script or a transaction ran, by the client the server names on each line.
    private static List<string> Inside(IReadOnlyList<string> lines)
    {
        var open = new HashSet<string>(StringComparer.Ordinal);
        var inside = new List<string>();
        foreach (var match in lines.Select(line => Shown().Match(line)).Where(match => match.Success))
        {
            var (client, command) = (match.Groups["client"].Value, match.Groups["command"].Value.ToUpperInvariant());
            if (command is "EXEC" or "DISCARD")
            {
                open.Remove(client);
            }
            else if (command == "MULTI")
            {
                open.Add(client);
            }
            else if (client == "lua" || open.Contains(client))
            {
                inside.Add(command);
            }
        }

        return inside;
    }

    // The mark of a side lives under the key prefix of the connection to it.
    private static RedisKey MarkOf(InstanceMoveFleet fleet, string side) => (side == TwoServerFixture.Src ? fleet.SourcePrefix : string.Empty) + MoveKeyNames.MarkOf(fleet.LibraryPrefix);

    private static async Task<string[]> MarksAsync(InstanceMoveFleet fleet)
    {
        var marks = new List<string>();
        foreach (var side in Sides)
        {
            await using var mux = await ConnectionMultiplexer.ConnectAsync(side);
            marks.Add((await mux.GetDatabase().HashGetAsync(MarkOf(fleet, side), "g")).ToString());
        }

        return [.. marks];
    }

    private static async Task<List<TimeSpan?>> LifeAsync(InstanceMoveFleet fleet)
    {
        var life = new List<TimeSpan?>();
        foreach (var side in Sides)
        {
            await using var mux = await ConnectionMultiplexer.ConnectAsync(side);
            life.Add(await mux.GetDatabase().KeyTimeToLiveAsync(MarkOf(fleet, side)));
        }

        return life;
    }

    private static async Task ForwardAsync(InstanceMoveFleet fleet, Load load, int last)
    {
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        foreach (var (stage, flag) in InstanceMoveEndToEndTests.Forward.Append((KeyMoveStates.Done, Done)).Where(step => step.Item2 <= last))
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
            (await fleet.StateAsync()).Field(StateFields.FailoverEvidence).Should().Be("s");
            await load.StageAsync(stage);
        }
    }

    // The leader takes the mode away with the last proof of the move.
    private static async Task EndAsync(InstanceMoveFleet fleet, Func<StateRecord, bool> ended)
    {
        for (var step = 0; step < 20 && (await fleet.StateAsync()).Field(StateFields.FailoverEvidence).Length > 0; step++)
        {
            fleet.Clock.Advance(TimeSpan.FromSeconds(10));
            await fleet.StepAsync();
        }

        var state = await fleet.StateAsync();
        state.Field(StateFields.FailoverEvidence).Should().BeEmpty(fleet.Diagnostics());
        ended(state).Should().BeTrue();
    }

    [GeneratedRegex(@"^\+?[\d.]+ \[\d+ (?<client>[^\]]+)\] ""(?<command>[^""]*)""")]
    private static partial Regex Shown();

    [GeneratedRegex("^(INFO|CLIENT|ROLE)$")]
    private static partial Regex Refused();

    private Task<InstanceMoveFleet> StartAsync() => InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions
    {
        RouterSettings = Forced,
    });
}
