using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The scan of the witnessed keys before the close of a large group takes longer than the evidence of the close gate lives. A whole move runs here, and the scan lasts as many ticks of the clock as the test says.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveLongExitScanTests(TwoServerFixture fixture)
{
    private const int Copied = 4;
    private const int Done = 5;
    private const int Attempts = 40;

    // A third of the time an advert lives, as often as the step looks at the nodes while it waits for a scan.
    private static readonly TimeSpan Tick = TimeSpan.FromSeconds(2);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_group_whose_scan_never_ends_well_still_closes_unless_a_flag_changes_during_the_scan(bool flagChanges)
    {
        await using var run = await Run.CopiedAsync(fixture, ticks: 5);
        run.Reads = _ => throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.DemandMaster, "The key does not answer.");
        run.During = async tick =>
        {
            if (flagChanges && tick is 2 or 3)
            {
                await run.Fleet.SetFlagAsync(tick == 2 ? Copied : Done);
            }
        };

        var state = await run.CloseAsync();

        run.Scans.Should().BeGreaterThan(1, "the close needs more time than one scan takes");
        state.State.Should().Be(flagChanges ? KeyMoveStates.Copied : KeyMoveStates.Done, run.Fleet.Diagnostics());
    }

    [Fact]
    public async Task A_group_that_lost_a_write_closes_although_the_scan_outlasts_the_inventory_of_the_gate()
    {
        await using var run = await Run.CopiedAsync(fixture, ticks: (int)(InventoryMoverStatus.ReuseFor / Tick) + 2);
        await run.Fleet.LoseSourceWritesAsync();

        var state = await run.CloseAsync();

        state.State.Should().Be(KeyMoveStates.Done, run.Fleet.Diagnostics());
        run.Scans.Should().Be(2, "another scan finds the same as long as no server fails over");
    }

    private sealed class Run : IAsyncDisposable
    {
        // Set in the flow of a step, which tells its waits from those of the nodes' own loops.
        private static readonly AsyncLocal<bool> Stepping = new();

        private readonly int _ticks;
        private readonly TestSignal _waiting = new();
        private InstanceMoveFleet? _fleet;
        private long _waitsSince;
        private bool _armed;

        private Run(int ticks) => _ticks = ticks;

        public InstanceMoveFleet Fleet => _fleet!;

        /// <summary>The scans before the exit so far.</summary>
        public int Scans { get; private set; }

        /// <summary>Runs in each tick of a scan, given its number from 1.</summary>
        public Func<int, Task> During { get; set; } = _ => Task.CompletedTask;

        /// <summary>Runs for each key the scan reads once its time is over.</summary>
        public Action<string> Reads { get; set; } = _ => { };

        public static async Task<Run> CopiedAsync(TwoServerFixture fixture, int ticks)
        {
            var run = new Run(ticks);
            var settings = new Dictionary<string, string>
            {
                ["Redis:FormatNegotiation:LivenessWindow"] = (3 * Tick).ToString(),
                ["Redis:FormatNegotiation:AdvertiseInterval"] = Tick.ToString(),
                ["KeyMove:CloseConfirm"] = (8 * Tick).ToString(),
            };
            run._fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { RouterSettings = settings, StepPause = Tick, OnSource = run.On });
            run.Fleet.Clock.TimerCreated += run.OnTimer;
            try
            {
                await run.Fleet.SetFlagAsync(3);
                await run.Fleet.AdvanceAsync(KeyMoveStates.Copying);
                (await run.Fleet.Cache(0).SetAsync("items:a", new Item("v1"), token: TestContext.Current.CancellationToken)).Should().BeTrue();
                await run.Fleet.SetFlagAsync(Copied);
                await run.Fleet.AdvanceAsync(KeyMoveStates.Copied);
                return run;
            }
            catch
            {
                await run.DisposeAsync();
                throw;
            }
        }

        /// <summary>Raises the flag and steps the leader until the group is done, a bounded number of times.</summary>
        public async Task<StateRecord> CloseAsync()
        {
            await Fleet.SetFlagAsync(Done);
            var state = await Fleet.StateAsync();
            for (var attempt = 0; attempt < Attempts && state is not { State: KeyMoveStates.Done, Durable: true }; attempt++)
            {
                Fleet.Clock.Advance(Tick);
                _armed = true;
                Stepping.Value = true;
                await Fleet.StepAsync();
                Stepping.Value = false;
                state = await Fleet.StateAsync();
            }

            return state;
        }

        public ValueTask DisposeAsync() => Fleet.DisposeAsync();

        // The step waits a tick for the scan, looks at the nodes, and waits again. So a wait that began after the last move of the clock shows that its look has ended, and a flag changes only between two looks.
        private Task LookedAsync()
        {
            var now = Fleet.Clock.GetTimestamp();
            return _waiting.UntilAsync(() => Volatile.Read(ref _waitsSince) == now, "the step waits for the scan again", TestContext.Current.CancellationToken);
        }

        private void OnTimer(TimeSpan due)
        {
            if (Stepping.Value && due == Tick)
            {
                Volatile.Write(ref _waitsSince, Fleet.Clock.GetTimestamp());
                _waiting.Pulse();
            }
        }

        // The start probes the connector's own database, so it is wrapped only for a step that may scan.
        private IDatabase On(IDatabase database) => !_armed ? database : InterceptingProxy.Wrap(database, (method, args) =>
            _armed && method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args is [string script, RedisKey[] names, RedisValue[] values, ..] && script == MoveScripts.SampleWitnessScript
                ? SampleAsync(database, script, names, values)
                : InterceptingProxy.Proceed);

        // The first key of a scan takes the time of all. Once the exit is pending the settle reads the keys, which this leaves alone.
        private async Task<RedisResult> SampleAsync(IDatabase database, string script, RedisKey[] names, RedisValue[] values)
        {
            _armed = false;
            Stepping.Value = false;
            if (await Fleet.StateAsync() is { State: KeyMoveStates.Copied, Durable: true })
            {
                Scans++;
                for (var tick = 1; tick <= _ticks; tick++)
                {
                    await During(tick);
                    await Fleet.PassAsync(Tick);
                    await LookedAsync();
                }

                Reads(names[0].ToString());
            }

            return await database.ScriptEvaluateAsync(script, names, values, CommandFlags.DemandMaster);
        }
    }
}
