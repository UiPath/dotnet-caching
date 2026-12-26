using System.Globalization;
using System.Text;
using StackExchange.Redis;
using UiPath.Caching.Migration.Tests.KeyMove.Harness;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// Runs the harness scenarios with the real client and servers. At each Redis command the scheduler chooses which actor proceeds.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class KeyMoveInterleavingTests(RedisFixture fixture) : IClassFixture<RedisFixture>
{
    private const string NoReplica = "Set REDIS_CONNECTION_STRING to a master and its replica to run.";
    private const string Wait = "WAIT";
    private const string Client = "CLIENT";
    private const string Pause = "PAUSE";
    private const string Unpause = "UNPAUSE";
    private const string BlockedFlag = "b";

    // The longest the final read waits for the replicas to take the history, so a lost replica fails instead of hanging.
    private static readonly TimeSpan ReplicaWaitBound = TimeSpan.FromSeconds(30);
    private static readonly CompositeFormat NeverWaited = CompositeFormat.Parse("The master showed no client waiting for the replica within {0} s.");

    private static readonly InterleavingScenario[] Scenarios =
    [
        new("promotion against an origin write", "S3", false, "v0", null, c => [c.Read(), c.Write("v1")]),
        new("promotion against a delete", "S3", false, "v0", null, c => [c.Read(), c.Delete()]),
        new("promotion against a NoOrigin write", "S3", true, "v0", null, c => [c.Read(), c.Write("v1")]),
        new("promotion against a fill", "S3", false, "v0", null, c => [c.Read(), c.Fill("fv")]),
        new("promotion against a fill on a missing key", "S3", false, null, null, c => [c.Read(), c.Fill("fv")]),
        new("origin write against origin write", "S3", false, "v0", null, c => [c.Write("v1"), c.Write("v2")]),
        new("NoOrigin write against NoOrigin write", "S3", true, "v0", "v00", c => [c.Write("v1"), c.Write("v2")]),
        new("write against delete", "S3", false, "v0", "v00", c => [c.Write("v1"), c.Delete()]),
        new("promotion against a NoOrigin delete", "S3", true, "v0", null, c => [c.Read(), c.Delete()]),
        new("NoOrigin write against NoOrigin delete", "S3", true, "v0", "v00", c => [c.Write("v1"), c.Delete()]),
        new("a NoOrigin delete against a reader", "S3", true, "v0", "v00", c => [c.Read(), c.Delete()]),
        new("promotion against a write on S4", "S4", false, "v0", null, c => [c.Read(), c.Write("v1")]),
        new("S5 write against read with residue", "S5", false, "v0", "v00", c => [c.Read(), c.Write("v1")]),
        new("S1 write against read", "S1", false, "v0", null, c => [c.Read(), c.Write("v1")]),
        new("two promoters against a write", "S3", false, "v0", null, c => [c.Read(), c.Read(), c.Write("v1")], 150, true),
        new("promotion against a fill that asks for L first", "S3", false, "v0", null, c => [c.Read(), c.Fill("fv", readKnown: false)]),
    ];

    public static TheoryData<int, string, bool> Cases()
    {
        var data = new TheoryData<int, string, bool>();
        for (var i = 0; i < Scenarios.Length; i++)
        {
            data.Add(i, Placement.One, true);
        }

        // The fallback on one server, the scenarios that cross slots on a cluster, and L and N on two servers.
        foreach (var i in new[] { 0, 1, 2, 3, 5 })
        {
            data.Add(i, Placement.One, false);
        }

        foreach (var i in new[] { 0, 1, 2, 6 })
        {
            data.Add(i, Placement.Cluster, true);
        }

        foreach (var i in new[] { 0, 1, 2, 3, 6, 7, 8, 11 })
        {
            data.Add(i, Placement.Two, true);
        }

        foreach (var i in new[] { 0, 1, 5 })
        {
            data.Add(i, Placement.Two, false);
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public async Task No_schedule_of_the_scenario_breaks_the_invariants_of_the_history(int scenarioIndex, string placement, bool scripts)
    {
        var scenario = Scenarios[scenarioIndex];
        await using var sides = await Placement.OpenAsync(fixture, placement, scripts, scenario.NoOrigin);
        var kit = sides.Kit;
        var scheduler = new StepScheduler();
        kit.Schedule.Hook = (_, _) => scheduler.ParkAsync();
        await kit.PrepareAsync("k");

        var (runs, violations) = await Interleaver.ExploreAsync(choose => RunAsync(sides, scenario, scheduler, choose), scenario.MaxRuns, scenario.Random);

        runs.Should().BeGreaterThan(1, scenario.Name);
        violations.Should().BeEmpty(scenario.Name);
    }

    [Fact]
    public async Task Two_creators_of_a_NoOrigin_claim_have_exactly_one_winner_in_every_schedule()
    {
        await using var sides = await Placement.OpenAsync(fixture, Placement.One, true, noOrigin: true);
        var kit = sides.Kit;
        var scheduler = new StepScheduler();
        kit.Schedule.Hook = (_, _) => scheduler.ParkAsync();
        await kit.PrepareAsync("k");
        var winners = new List<int>();
        var scenario = new InterleavingScenario("two creators", "S3", true, null, null, c => [c.TryAdd("claim-a"), c.TryAdd("claim-b")]);

        var (runs, violations) = await Interleaver.ExploreAsync(
            async choose =>
            {
                var result = await RunAsync(sides, scenario, scheduler, choose, context => winners.Add(context.Created));
                return result;
            },
            scenario.MaxRuns,
            false);

        runs.Should().BeGreaterThan(1);
        violations.Should().BeEmpty();
        winners.Should().OnlyContain(w => w == 1);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_source_write_requires_the_current_control_record_on_the_source_server(bool scripts)
    {
        await using var sides = await Placement.OpenAsync(fixture, Placement.Two, scripts, noOrigin: false);
        var kit = sides.Kit;
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S1", nPop: 0);
        await sides.SyncAsync("k");

        (await kit.Client.SetAsync("k", new Item("v1"), null, CancellationToken.None)).Outcome.Should().Be(WriteOutcome.Committed);
        ((string?)await sides.LDb.StringGetAsync(kit.L("k"))).Should().Be("v1");

        await kit.SetStateAsync("S1", nPop: 0);
        (await kit.Client.SetAsync("k", new Item("v2"), null, CancellationToken.None)).Outcome.Should().Be(WriteOutcome.NotSent);
        ((string?)await sides.LDb.StringGetAsync(kit.L("k"))).Should().Be("v1");

        await sides.SyncAsync("k");
        (await kit.Client.SetAsync("k", new Item("v2"), null, CancellationToken.None)).Outcome.Should().Be(WriteOutcome.Committed);
        ((string?)await sides.LDb.StringGetAsync(kit.L("k"))).Should().Be("v2");
        (await kit.Db.KeyExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    [Fact]
    public async Task A_read_served_by_a_lagging_replica_is_judged_as_a_replica_hit()
    {
        await using var sides = await Placement.OpenAsync(fixture, Placement.One, true, noOrigin: false);
        var kit = sides.Kit;
        var replica = kit.Mux.GetServers().FirstOrDefault(s => s.IsReplica && s.IsConnected);
        Assert.SkipWhen(replica is null, NoReplica);
        await kit.PrepareAsync("k");
        var scenario = Scenarios[0];
        await ResetAsync(sides, scenario);
        var oracle = new HistoryOracle([new OracleKey("k", scenario.NoOrigin, scenario.InitialL, scenario.InitialN)]);
        var violations = new List<string>();
        var context = new InterleavingContext(kit, oracle, violations);

        // The first read promotes v0 into N, and the replica acknowledges it.
        await context.Read()();
        ((long)await kit.Db.ExecuteAsync(Wait, 1, (long)ReplicaWaitBound.TotalMilliseconds)).Should().Be(1, "the replica takes the promoted value before it is paused");
        await replica!.ExecuteAsync(Client, Pause, 60_000, "WRITE");
        try
        {
            await context.Write("v1")();
            ((string?)await kit.Db.StringGetAsync(kit.N("k"), CommandFlags.DemandReplica)).Should().Be("v0");
            await context.Read()();
        }
        finally
        {
            await replica.ExecuteAsync(Client, Unpause);
        }

        violations.Should().BeEmpty();
    }

    [Fact]
    public async Task The_final_read_of_a_schedule_waits_for_a_replica_that_has_not_taken_the_history_yet()
    {
        await using var sides = await Placement.OpenAsync(fixture, Placement.One, true, noOrigin: false);
        var kit = sides.Kit;
        var replica = kit.Mux.GetServers().FirstOrDefault(s => s.IsReplica && s.IsConnected);
        Assert.SkipWhen(replica is null, NoReplica);
        await kit.PrepareAsync("k");
        // A connection of its own: on the kit's, the poll would queue behind the WAIT it looks for.
        var options = new ConfigurationOptions { AllowAdmin = true };
        options.EndPoints.Add(kit.Db.IdentifyEndpoint(kit.N("k"))!);
        await using var watch = await ConnectionMultiplexer.ConnectAsync(options);
        var master = watch.GetServers().Single();
        var scheduler = new StepScheduler();
        kit.Schedule.Hook = (_, _) => scheduler.ParkAsync();
        var scenario = new InterleavingScenario("a delete the replica takes late", "S3", false, "v0", "v0", c => [c.Delete()]);

        var paused = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            var run = RunAsync(sides, scenario, scheduler, (_, _) => 0, started: async () =>
            {
                ((long)await kit.Db.ExecuteAsync(Wait, 1, (long)ReplicaWaitBound.TotalMilliseconds)).Should().Be(1, "the replica takes the initial values before it is paused");
                // The replica keeps v0 after the delete until the row ends the pause: a final read it serves early returns the deleted value.
                await replica!.ExecuteAsync(Client, Pause, (long)ReplicaWaitBound.TotalMilliseconds, "WRITE");
                paused.SetResult();
            });
            await Task.WhenAny(paused.Task, run).WaitAsync(ReplicaWaitBound, TestContext.Current.CancellationToken);
            await UnpauseOnceTheMasterWaitsAsync(master, replica!, run);

            (await run).Violations.Should().BeEmpty();
        }
        finally
        {
            await replica!.ExecuteAsync(Client, Unpause);
        }
    }

    [Fact]
    public void The_ported_oracle_flags_a_read_of_a_value_a_completed_write_replaced_and_a_miss_of_a_stored_key()
    {
        var oracle = new HistoryOracle([new OracleKey("k", false, "v0")]);
        var write = oracle.BeginMutation(0, "v1");
        oracle.EndMutation(0, write);

        var stale = oracle.EndRead(0, oracle.BeginRead(0), "v0", "fwd", false);
        var miss = oracle.EndRead(0, oracle.BeginRead(0), null, "fwd", false);

        stale!.Kind.Should().Be(OracleViolations.Stale);
        miss!.Kind.Should().Be(OracleViolations.FalseMiss);
    }

    private static async Task<InterleavingRun> RunAsync(Placement sides, InterleavingScenario scenario, StepScheduler scheduler, Func<int, int, int> choose, Action<InterleavingContext>? after = null, Func<Task>? started = null)
    {
        var kit = sides.Kit;
        await ResetAsync(sides, scenario);
        if (started is not null)
        {
            await started();
        }

        var oracle = new HistoryOracle([new OracleKey("k", scenario.NoOrigin, scenario.InitialL, scenario.InitialN)]);
        var violations = new List<string>();
        var context = new InterleavingContext(kit, oracle, violations);
        var trace = await scheduler.RunAsync(scenario.Actors(context), choose);

        // After every actor ended, a read that starts later must agree with the history. The client reads N from a replica
        // first, so the replicas take the history before that read, and the read stays a strict check.
        await ReplicasCaughtUpAsync(kit);
        var id = oracle.BeginRead(0);
        var final = await kit.Client.ReadAsync("k", CancellationToken.None);
        if (final.Kind is not (ReadOutcome.Found or ReadOutcome.Absent))
        {
            violations.Add($"the final read answered {final.Kind}");
        }

        if (final.Kind is ReadOutcome.Found or ReadOutcome.Absent && oracle.EndRead(0, id, final.Kind == ReadOutcome.Found ? final.Value!.Name : null, "fwd", true) is { } violation)
        {
            violations.Add(violation.Message);
        }

        after?.Invoke(context);
        return new InterleavingRun(trace, violations);
    }

    /// <summary>Ends the replica's pause once the master holds a client blocked in WAIT, or once the run ended without one.</summary>
    private static async Task UnpauseOnceTheMasterWaitsAsync(IServer master, IServer replica, Task run)
    {
        using var bound = new CancellationTokenSource(ReplicaWaitBound);
        while (!run.IsCompleted && await BlockedAsync(master) == 0)
        {
            if (bound.IsCancellationRequested)
            {
                throw new TimeoutException(string.Format(CultureInfo.InvariantCulture, NeverWaited, ReplicaWaitBound.TotalSeconds));
            }

            await Task.Yield();
        }

        await replica.ExecuteAsync(Client, Unpause);
    }

    // A client blocked in WAIT now: its last command is WAIT and it carries the blocked flag. A WAIT that returned keeps the command but not the flag.
    private static async Task<long> BlockedAsync(IServer master) =>
        (await master.ClientListAsync()).Count(client => string.Equals(client.LastCommand, Wait, StringComparison.OrdinalIgnoreCase) && client.FlagsRaw is { } flags && flags.Contains(BlockedFlag, StringComparison.Ordinal));

    private static async Task ReplicasCaughtUpAsync(KeyMoveKit kit)
    {
        if (!kit.Mux.GetServers().Any(s => s.IsReplica))
        {
            return;
        }

        var master = kit.Mux.GetServer(kit.Db.IdentifyEndpoint(kit.N("k"))!);
        if (await master.RoleAsync() is not Role.Master { Replicas.Count: > 0 } role)
        {
            return;
        }

        var acknowledged = (long)await master.ExecuteAsync(Wait, role.Replicas.Count, (long)ReplicaWaitBound.TotalMilliseconds);
        acknowledged.Should().Be(role.Replicas.Count, $"every replica of N's master takes the history within {ReplicaWaitBound.TotalSeconds} s before the final read");
    }

    private static async Task ResetAsync(Placement sides, InterleavingScenario scenario)
    {
        var kit = sides.Kit;
        await sides.LDb.KeyDeleteAsync(kit.L("k"));
        foreach (var key in new[] { kit.N("k"), kit.Names.ForwardFence(kit.N("k")).ToString() })
        {
            await kit.Db.KeyDeleteAsync(key);
        }

        if (scenario.InitialL is { } l)
        {
            await sides.LDb.StringSetAsync(kit.L("k"), l);
        }

        if (scenario.InitialN is { } n)
        {
            await kit.Db.StringSetAsync(kit.N("k"), n);
        }

        await kit.SetStateAsync(scenario.State);
        await sides.SyncAsync("k");
        kit.Client.Gap();
    }
}
