using AwesomeAssertions.Execution;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;
using InstanceWitness = UiPath.Caching.Migration.KeyMove.InstanceWitness;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The leader cleans the markers an orphan writer left in the two-copy states, on the marking side of either direction, once they outlive the orphan time.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMarkerSweeperTests(TwoServerFixture fixture)
{
    private const int MaxSteps = 50;
    private static readonly TimeSpan OrphanAfter = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan Poll = TimeSpan.FromSeconds(2);
    private static readonly TimeSpan Between = TimeSpan.FromMinutes(1);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_orphan_marker_is_kept_for_the_orphan_time_and_then_cleaned_through_the_other_instance(bool reverse)
    {
        await using var kit = await OpenAsync(reverse);
        var (marking, other) = reverse ? (RecordSide.Src, RecordSide.Dst) : (RecordSide.Dst, RecordSide.Src);
        var logical = kit.LibraryPrefix + "c1:marked";
        var foreign = kit.LibraryPrefix + "c2:foreign";
        await MarkAsync(kit, marking, other, logical, "m1");
        await MarkAsync(kit, marking, other, foreign, "m1");
        var sweeper = Sweeper(kit, _ => kit.ReadStateAsync());

        await PassAsync(sweeper);
        var kept = await Raw(kit, marking).KeyExistsAsync(Marker(kit, marking, logical));
        kit.Time.Advance(OrphanAfter);
        await PassAsync(sweeper);

        using var scope = new AssertionScope();
        kept.Should().BeTrue("a marker younger than the orphan time may belong to a writer that still runs");
        (await Raw(kit, marking).KeyExistsAsync(Marker(kit, marking, logical))).Should().BeFalse();
        (await Raw(kit, other).KeyExistsAsync(Records(kit, other, logical).Effect.Data)).Should().BeFalse();
        (await Raw(kit, marking).StringGetAsync(Records(kit, marking, logical).Effect.Data)).Should().Be((RedisValue)"written");
        (await Raw(kit, marking).StringGetAsync(Marker(kit, marking, foreign))).Should().Be((RedisValue)"m1", "the key belongs to a cache of another group");
        (await Raw(kit, other).KeyExistsAsync(Records(kit, other, foreign).Effect.Data)).Should().BeTrue();
    }

    [Fact]
    public async Task An_orphan_marker_of_a_hash_cache_is_cleaned_by_the_digest_of_the_other_copy()
    {
        await using var kit = await OpenAsync(reverse: false);
        var logical = kit.LibraryPrefix + "c1:hash";
        var (src, dst) = (Records(kit, RecordSide.Src, logical).Effect, Records(kit, RecordSide.Dst, logical).Effect);
        await kit.RawSrc.HashSetAsync(src.Data, "f", "old");
        await kit.RawDst.HashSetAsync(dst.Data, "f", "written");
        await kit.RawDst.StringSetAsync(dst.Marker, "m1");
        var sweeper = Sweeper(kit, _ => kit.ReadStateAsync(), hashFields: 16);

        await PassAsync(sweeper);
        kit.Time.Advance(OrphanAfter);
        await PassAsync(sweeper);

        using var scope = new AssertionScope();
        (await kit.RawDst.KeyExistsAsync(dst.Marker)).Should().BeFalse();
        (await kit.RawSrc.KeyExistsAsync(src.Data)).Should().BeFalse();
        (await kit.RawDst.HashGetAsync(dst.Data, "f")).Should().Be((RedisValue)"written");
    }

    [Fact]
    public async Task A_marker_that_a_writer_sets_again_starts_its_orphan_time_again()
    {
        await using var kit = await OpenAsync(reverse: false);
        var logical = kit.LibraryPrefix + "c1:rewritten";
        await MarkAsync(kit, RecordSide.Dst, RecordSide.Src, logical, "m1");
        var sweeper = Sweeper(kit, _ => kit.ReadStateAsync());

        await PassAsync(sweeper);
        kit.Time.Advance(OrphanAfter / 2);
        await kit.RawDst.StringSetAsync(Marker(kit, RecordSide.Dst, logical), "m2");
        await PassAsync(sweeper);
        kit.Time.Advance(OrphanAfter / 2);
        await PassAsync(sweeper);

        await KeptAsync(kit, logical, "m2");
    }

    [Fact]
    public async Task A_marker_that_was_gone_for_a_whole_pass_starts_its_orphan_time_again()
    {
        await using var kit = await OpenAsync(reverse: false);
        var logical = kit.LibraryPrefix + "c1:returned";
        await MarkAsync(kit, RecordSide.Dst, RecordSide.Src, logical, "m1");
        var sweeper = Sweeper(kit, _ => kit.ReadStateAsync());

        await PassAsync(sweeper);
        await kit.RawDst.KeyDeleteAsync(Marker(kit, RecordSide.Dst, logical));
        await PassAsync(sweeper);
        kit.Time.Advance(OrphanAfter);
        await kit.RawDst.StringSetAsync(Marker(kit, RecordSide.Dst, logical), "m1");
        await PassAsync(sweeper);

        await KeptAsync(kit, logical, "m1");
    }

    [Fact]
    public async Task A_cleanup_that_meets_a_connection_change_of_the_effect_instances_is_abandoned_and_the_marker_stays()
    {
        await using var kit = await OpenAsync(reverse: false);
        var logical = kit.LibraryPrefix + "c1:reconnected";
        await MarkAsync(kit, RecordSide.Dst, RecordSide.Src, logical, "m1");

        // Only the cleanup calls the source in a forward pass; the destination connection changes before its first call.
        var changed = 0;
        var src = InterceptingProxy.Wrap(kit.RawSrc, (_, _) =>
        {
            if (Interlocked.Exchange(ref changed, 1) == 0)
            {
                kit.Views.Changes.Observe(RecordSide.Dst);
            }

            return InterceptingProxy.Proceed;
        });
        var sweeper = Sweeper(kit, _ => kit.ReadStateAsync(), src: src);

        await PassAsync(sweeper);
        kit.Time.Advance(OrphanAfter);
        await PassAsync(sweeper);

        changed.Should().Be(1, "the cleanup ran");
        await KeptAsync(kit, logical, "m1");
    }

    [Theory]
    [InlineData("held")]
    [InlineData("identity")]
    public async Task A_state_that_stops_applying_or_a_new_identity_starts_every_orphan_time_again(string change)
    {
        await using var kit = await OpenAsync(reverse: false);
        var logical = kit.LibraryPrefix + "c1:interrupted";
        await MarkAsync(kit, RecordSide.Dst, RecordSide.Src, logical, "m1");
        var held = false;
        var sweeper = Sweeper(kit, async _ => (await kit.ReadStateAsync())! with { HoldAuto = held ? "auto" : string.Empty });

        await PassAsync(sweeper);
        if (change == "held")
        {
            held = true;
            (await sweeper.StepAsync(Ct)).Should().BeFalse();
            held = false;
        }
        else
        {
            var copying = (await kit.ReadStateAsync())!;
            (await kit.RunAsync(copying, TwoServerKit.Target(copying, KeyMoveStates.Copied) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
        }

        kit.Time.Advance(OrphanAfter);
        await PassAsync(sweeper);

        await KeptAsync(kit, logical, "m1");
    }

    [Theory]
    [InlineData("off")]
    [InlineData("done")]
    [InlineData("held")]
    [InlineData("volatile")]
    [InlineData("no direction")]
    public async Task No_marker_is_cleaned_outside_the_durable_unheld_two_copy_states(string shape)
    {
        await using var kit = await OpenAsync(reverse: false);
        var logical = kit.LibraryPrefix + "c1:outside";
        await MarkAsync(kit, RecordSide.Dst, RecordSide.Src, logical, "m1");
        Func<StateRecord, StateRecord> shaped = shape switch
        {
            "off" => state => state with { State = KeyMoveStates.Off },
            "done" => state => state with { State = KeyMoveStates.Done },
            "held" => state => state with { HoldAuto = "auto" },
            "volatile" => state => state with { Durable = false },
            _ => state => state with { Direction = string.Empty },
        };
        var scans = new List<(int Unit, object[] Arguments)>();
        var sweeper = Sweeper(kit, async _ => shaped((await kit.ReadStateAsync())!), scans);

        (await sweeper.StepAsync(Ct)).Should().BeFalse();
        kit.Time.Advance(OrphanAfter);
        (await sweeper.StepAsync(Ct)).Should().BeFalse();

        scans.Should().BeEmpty();
        await KeptAsync(kit, logical, "m1");
    }

    [Theory]
    [InlineData(false, StateFields.HoldOp, "operator", true)]
    [InlineData(true, StateFields.HoldOp, "operator", false)]
    [InlineData(true, StateFields.HoldOp, RouterMoveClaim.ConflictReason, true)]
    [InlineData(true, StateFields.HoldOp, StateRecovery.QuarantineHold, true)]
    [InlineData(true, StateFields.HoldAuto, "failure:src:failover", true)]
    public async Task Only_the_way_back_cleans_a_marker_under_an_operators_hold(bool reverse, string field, string hold, bool stops)
    {
        await using var kit = await OpenAsync(reverse);
        var (marking, other) = reverse ? (RecordSide.Src, RecordSide.Dst) : (RecordSide.Dst, RecordSide.Src);
        var logical = kit.LibraryPrefix + "c1:held";
        await MarkAsync(kit, marking, other, logical, "m1");
        await kit.RawDst.HashSetAsync(kit.StateKey, field, hold);
        var sweeper = Sweeper(kit, _ => kit.ReadStateAsync());

        await PassAsync(sweeper);
        kit.Time.Advance(OrphanAfter);
        await PassAsync(sweeper);

        (await Raw(kit, marking).KeyExistsAsync(Marker(kit, marking, logical))).Should().Be(stops);
        (await Raw(kit, other).KeyExistsAsync(Records(kit, other, logical).Effect.Data)).Should().Be(stops);
    }

    [Fact]
    public async Task A_pass_scans_every_primary_of_the_marking_side_once_with_one_pattern()
    {
        await using var kit = await OpenAsync(reverse: false);
        var scans = new List<(int Unit, object[] Arguments)>();
        var sweeper = Sweeper(kit, _ => kit.ReadStateAsync(), scans, units: 2);

        await PassAsync(sweeper);

        scans.Where(scan => (string)scan.Arguments[0] == "0").Select(scan => scan.Unit).Should().Equal(0, 1);
        scans.Select(scan => scan.Arguments[2]).Distinct().Should().ContainSingle();
    }

    [Fact]
    public async Task A_step_that_finds_an_instance_unreachable_keeps_the_pass_and_the_next_step_goes_on_from_it()
    {
        await using var kit = await OpenAsync(reverse: false);
        var scans = new List<(int Unit, object[] Arguments)>();
        var reads = 0;
        Task<StateRecord?> ReadAsync(CancellationToken cancellationToken) =>
            ++reads == 2 ? throw new TimeoutException("down") : kit.ReadStateAsync();
        var sweeper = Sweeper(kit, ReadAsync, scans, units: 2);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var created = kit.Time.TimersCreated;
        var loop = sweeper.LoopAsync(() => true, Poll, Between, stop.Token);

        await kit.Time.WaitForTimersAsync(created + 1);
        var before = scans.Count;
        kit.Time.Advance(Between);
        await kit.Time.WaitForTimersAsync(created + 2);

        scans.Count.Should().BeGreaterThan(before);
        scans.Count(scan => scan.Unit == 0 && (string)scan.Arguments[0] == "0").Should().Be(1, "the pass goes on after the failed step, not from the first primary");
        await stop.CancelAsync();
        await loop;
    }

    [Fact]
    public async Task A_node_that_does_not_lead_scans_nothing_and_waits_one_poll()
    {
        await using var kit = await OpenAsync(reverse: false);
        var logical = kit.LibraryPrefix + "c1:unled";
        await MarkAsync(kit, RecordSide.Dst, RecordSide.Src, logical, "m1");
        var scans = new List<(int Unit, object[] Arguments)>();
        var sweeper = Sweeper(kit, _ => kit.ReadStateAsync(), scans);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var created = kit.Time.TimersCreated;
        var loop = sweeper.LoopAsync(() => false, Poll, Between, stop.Token);

        await kit.Time.WaitForTimersAsync(created + 1);
        var due = kit.Time.NextTimerDueIn;
        kit.Time.Advance(OrphanAfter);
        await kit.Time.WaitForTimersAsync(created + 2);

        due.Should().Be(Poll);
        scans.Should().BeEmpty();
        await KeptAsync(kit, logical, "m1");
        await stop.CancelAsync();
        await loop;
    }

    [Fact]
    public async Task A_sweeper_that_keeps_failing_raises_its_alert_once_per_run_and_waits_the_interval_between_steps()
    {
        await using var kit = await OpenAsync(reverse: false);
        var alerts = new List<string>();
        var sweeper = Sweeper(kit, _ => throw new InvalidOperationException("disposed"), report: (kind, _) => alerts.Add(kind));
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var created = kit.Time.TimersCreated;
        var loop = sweeper.LoopAsync(() => true, Poll, Between, stop.Token);

        await kit.Time.WaitForTimersAsync(created + 1);
        kit.Time.Advance(Between);
        await kit.Time.WaitForTimersAsync(created + 2);

        alerts.Should().Equal(InstanceMarkerSweeper.FailedAlert);
        kit.Time.NextTimerDueIn.Should().Be(Between);
        await stop.CancelAsync();
        await loop;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_marker_of_a_key_the_stored_record_allows_is_left_alone_by_a_node_that_does_not_know_it(bool reverse)
    {
        await using var kit = await OpenAsync(reverse);
        var (marking, other) = reverse ? (RecordSide.Src, RecordSide.Dst) : (RecordSide.Dst, RecordSide.Src);
        var allowed = kit.LibraryPrefix + "c1:allowed";
        var ordinary = kit.LibraryPrefix + "c1:ordinary";
        await MarkAsync(kit, marking, other, allowed, "m1");
        await MarkAsync(kit, marking, other, ordinary, "m1");
        var hex = "v1:" + Convert.ToHexString(System.Text.Encoding.UTF8.GetBytes((marking == RecordSide.Src ? kit.SrcPrefix : kit.DstPrefix) + (string)Records(kit, marking, allowed).Effect.Data!));
        await kit.WriteAllowedAsync(keys: marking == RecordSide.Src ? (hex, "v1:") : ("v1:", hex));
        var sweeper = Sweeper(kit, _ => kit.ReadStateAsync());

        await PassAsync(sweeper);
        kit.Time.Advance(OrphanAfter);
        await PassAsync(sweeper);

        (await Raw(kit, marking).KeyExistsAsync(Marker(kit, marking, allowed))).Should().BeTrue();
        (await Raw(kit, other).KeyExistsAsync(Records(kit, other, allowed).Effect.Data)).Should().BeTrue();
        (await Raw(kit, marking).KeyExistsAsync(Marker(kit, marking, ordinary))).Should().BeFalse();
    }

    [Fact]
    public async Task A_record_with_no_readable_allowed_keys_makes_the_sweep_touch_nothing_and_say_so()
    {
        await using var kit = await OpenAsync(reverse: false);
        var logical = kit.LibraryPrefix + "c1:marked";
        await MarkAsync(kit, RecordSide.Dst, RecordSide.Src, logical, "m1");
        await kit.RawDst.KeyDeleteAsync(kit.AllowedKey(RecordSide.Dst));
        var reports = new List<(string Kind, string Detail)>();
        var sweeper = Sweeper(kit, _ => kit.ReadStateAsync(), report: (kind, detail) => reports.Add((kind, detail)));

        (await sweeper.StepAsync(Ct)).Should().BeFalse();
        kit.Time.Advance(OrphanAfter);
        (await sweeper.StepAsync(Ct)).Should().BeFalse();

        (await kit.RawDst.KeyExistsAsync(Marker(kit, RecordSide.Dst, logical))).Should().BeTrue();
        reports.Should().ContainSingle(report => report.Kind == InstanceMover.AllowedKeysAlert);
    }

    private static async Task MarkAsync(TwoServerKit kit, RecordSide marking, RecordSide other, string logical, string marker)
    {
        await Raw(kit, other).StringSetAsync(Records(kit, other, logical).Effect.Data, "old");
        await Raw(kit, marking).StringSetAsync(Records(kit, marking, logical).Effect.Data, "written");
        await Raw(kit, marking).StringSetAsync(Marker(kit, marking, logical), marker);
    }

    // A forward marker on the destination that no cleanup touched: the marker and the source copy both stay.
    private static async Task KeptAsync(TwoServerKit kit, string logical, string marker)
    {
        (await kit.RawDst.StringGetAsync(Marker(kit, RecordSide.Dst, logical))).Should().Be((RedisValue)marker);
        (await kit.RawSrc.KeyExistsAsync(Records(kit, RecordSide.Src, logical).Effect.Data)).Should().BeTrue();
    }

    private static async Task PassAsync(InstanceMarkerSweeper sweeper)
    {
        for (var i = 0; i < MaxSteps; i++)
        {
            if (!await sweeper.StepAsync(Ct))
            {
                return;
            }
        }

        throw new InvalidOperationException($"No pass ended in {MaxSteps} steps.");
    }

    private static InstanceKeyRecords Records(TwoServerKit kit, RecordSide side, string logical) => kit.Placement.Names(side).WitnessRecords(side, kit.Group, logical);

    private static RedisKey Marker(TwoServerKit kit, RecordSide side, string logical) => Records(kit, side, logical).Effect.Marker;

    private static IDatabase Raw(TwoServerKit kit, RecordSide side) => side == RecordSide.Src ? kit.RawSrc : kit.RawDst;

    // Records the arguments of every SCAN a primary sends, with the index of that primary.
    private static IServer Recording(IServer server, int unit, List<(int Unit, object[] Arguments)> scans) => InterceptingProxy.Wrap(server, (method, args) =>
    {
        if (method.Name == nameof(IServer.ExecuteAsync) && args is [_, "SCAN", object[] arguments, ..])
        {
            scans.Add((unit, arguments));
        }

        return InterceptingProxy.Proceed;
    });

    // A leader's marker sweeper over the kit, as the node builds it, for a group of cache c1; the one test server stands for each primary.
    private static InstanceMarkerSweeper Sweeper(
        TwoServerKit kit,
        Func<CancellationToken, Task<StateRecord?>> readState,
        List<(int Unit, object[] Arguments)>? scans = null,
        Action<string, string>? report = null,
        int units = 1,
        IDatabase? src = null,
        int hashFields = 0)
    {
        var rolls = new InstanceRollWatch();
        var witness = new InstanceWitness(kit.Placement, side => side == RecordSide.Src ? kit.SrcCapabilities.MoveScriptsOn(src ?? kit.RawSrc, "src") : kit.DstCapabilities.MoveScriptsOn(kit.RawDst, "dst"), kit.Generations, kit.Time, rolls.Report);
        var sides = new InstanceMoverSides(
            new InstanceSide(kit.Views, RecordSide.Src, kit.Placement.Names(RecordSide.Src), kit.SrcCapabilities, [kit.LibraryPrefix]),
            new InstanceSide(kit.Views, RecordSide.Dst, kit.Placement.Names(RecordSide.Dst), kit.DstCapabilities, [kit.LibraryPrefix]),
            (side, _) =>
            {
                var mux = side == RecordSide.Src ? kit.SrcMux : kit.DstMux;
                var server = mux.GetServer(mux.GetEndPoints()[0]);
                return Task.FromResult<IReadOnlyList<IServer>>([.. Enumerable.Range(0, units).Select(unit => scans is null ? server : Recording(server, unit, scans))]);
            },
            kit.Generations,
            kit.Views.Changes,
            rolls);
        var space = new FakeKeySpace(kit.LibraryPrefix, kit.LibraryPrefix);
        space.CachesByGroup[kit.Group] = ["c1"];
        if (hashFields > 0)
        {
            space.Kinds["c1"] = KeyMoveKind.Hash;
        }

        return new InstanceMarkerSweeper(
            kit.Group, witness, sides, InstanceKeyOwners.Of(space, kit.Group), readState, kit.Views.Changes, OrphanAfter, kit.Time, report, hashFields: InstanceKeyOwners.HashFieldsOf(space, kit.Group, hashFields), records: kit.AllowedRecords);
    }

    private async Task<TwoServerKit> OpenAsync(bool reverse)
    {
        var kit = await TwoServerKit.CreateAsync(fixture);
        try
        {
            var state = await kit.SeedAsync();
            await kit.WriteAllowedAsync();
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
