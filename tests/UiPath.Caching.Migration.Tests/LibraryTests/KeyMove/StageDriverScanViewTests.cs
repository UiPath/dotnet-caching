using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// A scan of many keys before a transition can take longer than an advert lives. What the transition is judged by is how long the node lists stayed the same, so the step reads them on while the scan runs.
// The driver has the gate inputs of an instance move over two servers, and a probe sequence whose scan lasts as long as the test says.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class StageDriverScanViewTests(TwoServerFixture fixture)
{
    private const int Ticks = 5;

    private static readonly TimeSpan Tick = TimeSpan.FromSeconds(2);
    private static readonly GenerationPair Pair = new(new ServerGeneration("src-run", "src-replication"), new ServerGeneration("dst-run", "dst-replication"));

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public async Task A_scan_that_outlasts_an_advert_does_not_put_the_way_back_off(int failed)
    {
        await using var run = await RunAsync(fixture, MoverPasses.Forward);
        run.ScanLasts(failed: failed);

        await run.StepUntilScannedAsync();

        run.Probe.Prefenced.Should().HaveCount(failed + 1);
        run.Probe.Scans.Should().Equal(Pair);
        (await run.Kit.StateAsync()).Should().Match<StateRecord>(state => state.Durable && state.State == "S1" && state.Direction == "rev");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_node_list_that_changed_or_was_not_read_during_the_scan_puts_the_way_back_off_and_the_scan_is_kept(bool joined)
    {
        await using var run = await RunAsync(fixture, MoverPasses.Forward);
        run.ScanLasts(tick => run.Disturb(joined, tick == 2));

        await run.StepUntilScannedAsync();

        (await run.Kit.StateAsync()).Should().Match<StateRecord>(state => state.Durable && state.State == "S4", "the node list has not been the same for the whole window");
        run.Probe.Calls.Should().BeEmpty();

        var steps = await run.StepUntilRunAsync();

        steps.Should().BeGreaterThan(1, "the window started over during the scan");
        run.Probe.Prefenced.Should().ContainSingle("nothing changed that the scan read");
        run.Probe.Scans.Should().Equal(Pair);
        (await run.Kit.StateAsync()).Should().Match<StateRecord>(state => state.Durable && state.State == "S1" && state.Direction == "rev");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_node_list_that_changed_while_only_the_generations_were_read_puts_the_way_back_off(bool changes)
    {
        await using var run = await RunAsync(fixture, MoverPasses.Forward);
        run.ScanLasts(tick => run.Disturb(joined: false, tick == 2));
        await run.StepUntilScannedAsync();
        run.Probe.Calls.Should().BeEmpty();
        run.KeptLasts(tick => run.Disturb(joined: true, changes && tick == 2));

        await run.StepUntilKeptAsync();

        run.Probe.Prefenced.Should().ContainSingle();
        (await run.Kit.StateAsync()).State.Should().Be(changes ? "S4" : "S1", "the step plans again on what it saw during the reads");
    }

    [Fact]
    public async Task A_scan_before_an_exit_that_outlasts_an_advert_does_not_start_the_stable_time_over()
    {
        await using var run = await RunAsync(fixture, MoverPasses.Reverse);
        run.ScanLasts();
        var reads = 0;
        run.Probe.DuringPrefence = () => reads = run.Source.Reads;

        await run.StepUntilScannedAsync();

        run.Probe.Calls.Should().StartWith("publish");
        (await run.StableAsync()).Should().BeGreaterThanOrEqualTo(Tick * Ticks);
        (run.Source.Reads - reads).Should().BeGreaterThanOrEqualTo(Ticks - 1, "both node lists are read on during the scan");
    }

    private static async Task<Run> RunAsync(TwoServerFixture fixture, string direction)
    {
        var two = await TwoServerKit.CreateAsync(fixture);
        var kit = DriverKit.Over(StateKit.OverSource(two));
        try
        {
            await kit.PrepareAsync();
            await kit.StepUntilAsync("S3");
            kit.Mover.Report = FakeMoverStatus.Drained(0, ("a", 0));
            kit.Mover.Inventory = new Dictionary<string, long> { ["a"] = 0 };
            await kit.StepUntilAsync("S4");
            kit.Fleet.All(node => node.Fl = 2);
            if (direction == MoverPasses.Reverse)
            {
                await kit.StepUntilAsync("S4", direction, advance: TimeSpan.FromSeconds(10));
                kit.Fleet.All(node => node.Fl = 0);
            }

            return await Run.OverAsync(two, kit);
        }
        catch
        {
            await kit.DisposeAsync();
            await two.DisposeAsync();
            throw;
        }
    }

    // A copied group whose next steps judge both node lists by the time they stayed the same.
    private sealed class Run(TwoServerKit two, DriverKit kit, ExitProbeSequence probe, InstanceGateInputs gates, SimulatedFleet source) : IAsyncDisposable
    {
        private readonly StageDriver _driver = kit.CreateDriver(sequence: probe, options: kit.Options with { NodeListStableWindow = null }, gates: gates);

        public DriverKit Kit => kit;

        public ExitProbeSequence Probe => probe;

        public SimulatedFleet Source => source;

        public static async Task<Run> OverAsync(TwoServerKit two, DriverKit kit)
        {
            var source = new SimulatedFleet(kit.Kit.Store, kit.Group);
            var probed = await CapabilitySnapshot.ReadAsync(two.Generations, (side, _) => Task.FromResult(side == RecordSide.Src ? two.SrcCapabilities : two.DstCapabilities), TestContext.Current.CancellationToken);
            var parts = new InstanceNodeParts(
                two.Placement,
                two.Views,
                two.Conns,
                two.Generations,
                two.SrcCapabilities,
                two.DstCapabilities,
                new InstanceRollWatch(),
                InstanceNodeTests.Topology(two, RecordSide.Src),
                InstanceNodeTests.Topology(two, RecordSide.Dst));
            var readers = new InstanceGateReaders(
                two.Conns.Claim(RecordSide.Src, two.Placement, two.SrcCapabilities),
                two.Conns.Claim(RecordSide.Dst, two.Placement, two.DstCapabilities),
                () => kit.Kit.Store,
                kit.Kit.Store,
                kit.Fleet,
                [],
                (_, _, _) => Task.FromResult<InstanceWaitProof?>(null));
            var gates = new InstanceGateInputs(InstanceNodeTests.Gates(two, source, probed, null), parts, readers, kit.Options, kit.Kit.Options, kit.Kit.Time);
            kit.Facts.Instance = true;
            return new Run(two, kit, new ExitProbeSequence(kit.Kit.Sequence), gates, source);
        }

        // Every scan takes longer than an advert lives, and the first ones end with no pair.
        public void ScanLasts(Action<int>? during = null, int failed = 0) => probe.PrefenceLasts = async number =>
        {
            await LastAsync(during);
            probe.Prefence = number > failed ? Pair : null;
        };

        // The generation reads that let the scan stand take as long.
        public void KeptLasts(Action<int> during) => probe.KeptLasts = () => LastAsync(during);

        public void Disturb(bool joined, bool now)
        {
            if (joined)
            {
                kit.Fleet.Nodes.RemoveAll(node => node.Name == "n3");
                if (now)
                {
                    kit.Fleet.Nodes.Add(new FleetNode("n3") { Fl = 2 });
                }
            }
            else
            {
                kit.Fleet.Fail = now ? new TimeoutException("The node list does not answer.") : null;
            }
        }

        public Task<int> StepUntilScannedAsync() => StepUntilAsync(() => probe.Prefenced.Count > 0);

        public Task<int> StepUntilKeptAsync() => StepUntilAsync(() => probe.Kept > 0);

        public Task<int> StepUntilRunAsync() => StepUntilAsync(() => probe.Calls.Count > 0);

        public async Task<TimeSpan> StableAsync() => gates.ObserveDestination(kit.Group, await kit.Fleet.ReadAsync(TestContext.Current.CancellationToken));

        public async ValueTask DisposeAsync()
        {
            await kit.DisposeAsync();
            await two.DisposeAsync();
        }

        private async Task LastAsync(Action<int>? during)
        {
            for (var tick = 1; tick <= Ticks; tick++)
            {
                during?.Invoke(tick);

                // The step waits for the reads, looks at the node lists once the clock moved, and waits again.
                await TimeSteps.ArmedAsync(kit.Kit.Time);
                var created = kit.Kit.Time.TimersCreated;
                kit.Kit.Time.Advance(Tick);
                await kit.Kit.Time.WaitForTimersAsync(created + 1);
            }
        }

        private async Task<int> StepUntilAsync(Func<bool> reached)
        {
            for (var step = 1; step <= 60; step++)
            {
                await _driver.StepAsync(kit.Group, TestContext.Current.CancellationToken);
                if (reached())
                {
                    return step;
                }

                kit.Kit.Time.Advance(Tick);
            }

            throw new Xunit.Sdk.XunitException($"60 steps were not enough: {string.Join(" ", kit.Alerts.TakeLast(6))}");
        }
    }
}
