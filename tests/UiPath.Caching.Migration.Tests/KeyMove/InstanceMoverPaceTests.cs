using System.Diagnostics.Metrics;
using System.Net;
using Microsoft.Extensions.Options;
using StackExchange.Redis;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Tests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The instance mover keeps the key mover's pace: each wait it sets on the clock is the time the rate charged for the key before it.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoverPaceTests(TwoServerFixture fixture)
{
    private const int MaxSteps = 1_000;
    private const int LastSlice = 4;

    private static readonly TimeSpan OneKeyAtStart = TimeSpan.FromMilliseconds(1);
    private static readonly TimeSpan LongSlice = TimeSpan.FromMinutes(10);
    private static readonly TimeSpan Slice = TimeSpan.FromMilliseconds(300);
    private static readonly TimeSpan HeadroomInterval = TimeSpan.FromMilliseconds(100);
    private static readonly PrimaryMemory Ample = new(new DnsEndPoint("dst", 1), 1_000, 1L << 40);
    private static readonly PrimaryMemory Full = new(new DnsEndPoint("dst", 1), 1L << 40, 1L << 40);

    // Marks this test's own flow, so a counter raised by a test running beside it is not counted.
    private static readonly AsyncLocal<bool> Mine = new();

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task At_the_default_pace_the_mover_moves_each_key_at_the_start_rate()
    {
        await using var kit = await OpenAsync();
        await SeedAsync(kit, 3, "v");
        var mover = Mover(kit, Rate(kit, new SwappableOptions(new KeyMoveMoverOptions())), LongSlice);

        var (step, waits) = await PassAsync(mover, kit.Time);

        step.Kind.Should().Be(InstanceMoverStepKind.PassEnded);
        step.Ended!.Moved.Should().Be(3);
        waits.Should().Equal(OneKeyAtStart, OneKeyAtStart, OneKeyAtStart);
    }

    [Fact]
    public async Task A_red_health_reading_neither_holds_the_mover_nor_counts_a_pause_and_the_rate_stays_at_the_start()
    {
        await using var kit = await OpenAsync();
        await SeedAsync(kit, 3, "v");
        var mover = Mover(kit, Rate(kit, new SwappableOptions(new KeyMoveMoverOptions()), KeyMoveHealthState.Red), LongSlice);
        var paused = 0;
        using var listener = PauseListener(() => Interlocked.Increment(ref paused));
        Mine.Value = true;

        var (step, waits) = await PassAsync(mover, kit.Time);

        step.Ended!.Moved.Should().Be(3);
        waits.Should().Equal(OneKeyAtStart, OneKeyAtStart, OneKeyAtStart);
        Volatile.Read(ref paused).Should().Be(0, "the instance mover is not paused, so it counts no pause");
    }

    [Fact]
    public async Task A_wait_longer_than_a_slice_is_taken_in_slices_and_the_last_one_is_the_rest()
    {
        await using var kit = await OpenAsync();
        await SeedAsync(kit, 1, "v");
        var mover = Mover(kit, Rate(kit, new SwappableOptions(new KeyMoveMoverOptions { StartKeysPerSecond = 1 })), Slice);

        var (step, waits) = await PassAsync(mover, kit.Time);

        step.Ended!.Moved.Should().Be(1);
        waits.Should().Equal(Slice, Slice, Slice, TimeSpan.FromMilliseconds(100));
    }

    [Fact]
    public async Task A_wait_with_a_part_under_one_millisecond_waits_the_whole_milliseconds_and_carries_the_part()
    {
        await using var kit = await OpenAsync();
        await SeedAsync(kit, 4, "v");
        var mover = Mover(kit, Rate(kit, new SwappableOptions(new KeyMoveMoverOptions { StartKeysPerSecond = 400 })), LongSlice);

        var (_, waits) = await PassAsync(mover, kit.Time);

        var two = TimeSpan.FromMilliseconds(2);
        var three = TimeSpan.FromMilliseconds(3);
        waits.Should().Equal([two, three, two, three], "a key costs 2.5 ms: 2 ms are waited and the 0.5 ms left joins the next key");
    }

    [Fact]
    public async Task A_hold_set_during_a_wait_of_many_slices_stops_the_page_before_the_key_moves()
    {
        await using var kit = await OpenAsync();
        await SeedAsync(kit, 1, "v");
        var mover = Mover(kit, Rate(kit, new SwappableOptions(new KeyMoveMoverOptions { StartKeysPerSecond = 1 })), Slice);

        var (step, waits) = await UntilPacedAsync(mover, kit.Time, count =>
        {
            if (count == 1)
            {
                kit.RawDst.HashSet(kit.StateKey, StateFields.HoldOp, "op");
            }
        });

        (step.Kind, step.Reason).Should().Be((InstanceMoverStepKind.Waiting, InstanceMover.HeldWait));
        waits.Should().Equal(Slice);
        (await kit.RawDst.KeyExistsAsync(Data(kit, RecordSide.Dst, kit.LibraryPrefix + "k0"))).Should().BeFalse();
    }

    [Fact]
    public async Task A_lease_lost_during_a_wait_of_many_slices_stops_the_page_and_the_next_lease_waits_out_only_what_is_left()
    {
        await using var kit = await OpenAsync();
        await SeedAsync(kit, 1, "v");
        var leads = true;
        var mover = Mover(kit, Rate(kit, new SwappableOptions(new KeyMoveMoverOptions { StartKeysPerSecond = 1 })), Slice, leads: () => leads);

        var (stopped, first) = await UntilPacedAsync(mover, kit.Time, count => leads = count != 1);
        (await kit.RawDst.KeyExistsAsync(Data(kit, RecordSide.Dst, kit.LibraryPrefix + "k0"))).Should().BeFalse();
        mover.Reset();
        leads = true;
        var (step, rest) = await PassAsync(mover, kit.Time);

        stopped.Kind.Should().Be(InstanceMoverStepKind.Moving);
        first.Should().Equal(Slice);
        step.Ended!.Moved.Should().Be(1);
        rest.Should().Equal([Slice, Slice, TimeSpan.FromMilliseconds(100)], "the key keeps its reservation, so it is not charged again");
    }

    [Fact]
    public async Task Low_headroom_during_a_wait_of_many_slices_stops_the_page_before_the_key_moves()
    {
        await using var kit = await OpenAsync();
        await SeedAsync(kit, 1, "v");
        var memory = Ample;
        var mover = Mover(kit, Rate(kit, new SwappableOptions(new KeyMoveMoverOptions { StartKeysPerSecond = 1 })), Slice, memory: () => memory);

        var (step, waits) = await UntilPacedAsync(mover, kit.Time, count => memory = count == 1 ? Full : memory);

        (step.Kind, step.Reason).Should().Be((InstanceMoverStepKind.Waiting, InstanceHeadroomGuard.LowHeadroom));
        waits.Should().Equal(Slice);
        (await kit.RawDst.KeyExistsAsync(Data(kit, RecordSide.Dst, kit.LibraryPrefix + "k0"))).Should().BeFalse();
    }

    [Fact]
    public async Task A_lease_lost_in_the_last_part_of_a_wait_of_many_slices_stops_the_page_and_the_key_keeps_its_reservation()
    {
        await using var kit = await OpenAsync();
        await SeedAsync(kit, 1, "v");
        var leads = true;
        var mover = Mover(kit, Rate(kit, new SwappableOptions(new KeyMoveMoverOptions { StartKeysPerSecond = 1 })), Slice, leads: () => leads);

        var (stopped, first) = await UntilPacedAsync(mover, kit.Time, count => leads = count != LastSlice);
        (await kit.RawDst.KeyExistsAsync(Data(kit, RecordSide.Dst, kit.LibraryPrefix + "k0"))).Should().BeFalse();
        mover.Reset();
        leads = true;
        var (step, rest) = await PassAsync(mover, kit.Time);

        stopped.Kind.Should().Be(InstanceMoverStepKind.Moving);
        first.Should().Equal(Slice, Slice, Slice, TimeSpan.FromMilliseconds(100));
        step.Ended!.Moved.Should().Be(1);
        rest.Should().BeEmpty("the key's reservation is already waited out");
    }

    [Fact]
    public async Task Low_headroom_in_the_last_part_of_a_wait_of_many_slices_stops_the_page_before_the_key_moves()
    {
        await using var kit = await OpenAsync();
        await SeedAsync(kit, 1, "v");
        var memory = Ample;
        var mover = Mover(kit, Rate(kit, new SwappableOptions(new KeyMoveMoverOptions { StartKeysPerSecond = 1 })), Slice, memory: () => memory);

        var (step, waits) = await UntilPacedAsync(mover, kit.Time, count => memory = count == LastSlice ? Full : memory);

        (step.Kind, step.Reason).Should().Be((InstanceMoverStepKind.Waiting, InstanceHeadroomGuard.LowHeadroom));
        waits.Should().Equal(Slice, Slice, Slice, TimeSpan.FromMilliseconds(100));
        (await kit.RawDst.KeyExistsAsync(Data(kit, RecordSide.Dst, kit.LibraryPrefix + "k0"))).Should().BeFalse();
    }

    [Fact]
    public async Task A_lease_lost_in_a_wait_shorter_than_a_slice_is_left_to_the_next_step_so_the_key_moves()
    {
        await using var kit = await OpenAsync();
        await SeedAsync(kit, 1, "v");
        var leads = true;
        var mover = Mover(kit, Rate(kit, new SwappableOptions(new KeyMoveMoverOptions { StartKeysPerSecond = 1 })), LongSlice, leads: () => leads);

        var (_, waits) = await UntilPacedAsync(mover, kit.Time, _ => leads = false);

        waits.Should().Equal(TimeSpan.FromSeconds(1));
        (await kit.RawDst.KeyExistsAsync(Data(kit, RecordSide.Dst, kit.LibraryPrefix + "k0"))).Should().BeTrue("a wait within one slice reads no state");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_bytes_of_the_last_value_are_waited_out_before_the_pass_ends_and_the_group_drains_with_no_debt(bool global)
    {
        await using var kit = await OpenAsync();
        await SeedAsync(kit, 1, new string('x', 2048));
        var options = global ? new KeyMoveMoverOptions { GlobalBytesPerSecond = 1024 } : new KeyMoveMoverOptions { StartBytesPerSecond = 1024 };
        var rate = Rate(kit, new SwappableOptions(options));
        var mover = Mover(kit, rate, LongSlice);

        var (moving, waits) = await PassAsync(mover, kit.Time);
        var drained = await UntilStoppedAsync(mover, kit.Time);

        moving.Ended!.Moved.Should().Be(1);
        waits.Should().Equal([OneKeyAtStart, TimeSpan.FromSeconds(2)], "the value of 2 KiB costs 2 s at 1 KiB/s");
        drained.Kind.Should().Be(InstanceMoverStepKind.Drained);
        mover.Certificate.Should().NotBeNull();
        rate.TakeDebt("instance:" + kit.Group).Should().Be(0);
    }

    [Fact]
    public async Task Cancelling_during_a_wait_ends_the_step_before_the_clock_moves_and_moves_no_key()
    {
        await using var kit = await OpenAsync();
        await SeedAsync(kit, 1, "v");
        var mover = Mover(kit, Rate(kit, new SwappableOptions(new KeyMoveMoverOptions { StartKeysPerSecond = 1 })), LongSlice);
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        await DrainTimersAsync(kit.Time);

        var step = await StepToWaitAsync(mover, kit.Time, cancel.Token);
        var waiting = kit.Time.HasTimerDueIn(TimeSpan.FromSeconds(1));
        cancel.Cancel();

        waiting.Should().BeTrue();
        kit.Time.HasTimerDueIn(TimeSpan.FromSeconds(1)).Should().BeFalse("the wait takes the token, so cancelling removes its timer without the clock");
        await step.Awaiting(s => s).Should().ThrowAsync<OperationCanceledException>();
        (await kit.RawDst.KeyExistsAsync(Data(kit, RecordSide.Dst, kit.LibraryPrefix + "k0"))).Should().BeFalse();
    }

    [Fact]
    public async Task A_key_mover_unit_ahead_in_the_node_cap_holds_the_instance_key_behind_its_reservation()
    {
        await using var kit = await OpenAsync();
        await SeedAsync(kit, 2, "v");
        var rate = Rate(kit, new SwappableOptions(new KeyMoveMoverOptions { GlobalKeysPerSecond = 1 }));
        rate.Reserve("127.0.0.1:6379", 1, 0).Should().Be(TimeSpan.FromSeconds(1));
        var mover = Mover(kit, rate, LongSlice);

        var (step, waits) = await PassAsync(mover, kit.Time);

        step.Ended!.Moved.Should().Be(2);
        waits.Should().Equal([TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(1)], "the first instance key queues behind the key mover's second in the node cap");
    }

    [Fact]
    public async Task The_bytes_of_a_hash_are_its_field_names_and_values_charged_to_the_key_after_it()
    {
        await using var kit = await OpenAsync();
        for (var i = 0; i < 3; i++)
        {
            await kit.RawSrc.HashSetAsync(Data(kit, RecordSide.Src, kit.LibraryPrefix + "h" + i), [new HashEntry("a", new string('x', 1023)), new HashEntry("b", new string('y', 1023))]);
        }

        var mover = Mover(kit, Rate(kit, new SwappableOptions(new KeyMoveMoverOptions { StartBytesPerSecond = 1024 })), LongSlice, kind: KeyMoveKind.Hash);

        var (step, waits) = await PassAsync(mover, kit.Time);

        step.Ended!.Moved.Should().Be(3);
        waits.Should().Equal([OneKeyAtStart, TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(2)], "two fields of 1 + 1,023 bytes make 2 KiB, which cost 2 s at 1 KiB/s");
    }

    [Fact]
    public async Task On_green_a_mover_that_moves_keys_rises_by_the_increase_step_once_the_increase_interval_has_passed()
    {
        await using var kit = await OpenAsync();
        await SeedAsync(kit, 5, "v");
        var options = new KeyMoveMoverOptions
        {
            StartKeysPerSecond = 10,
            IncreaseStep = 1,
            EvaluationInterval = TimeSpan.FromMilliseconds(100),
            IncreaseInterval = TimeSpan.FromMilliseconds(300),
        };
        var mover = Mover(kit, Rate(kit, new SwappableOptions(options)), LongSlice);

        var (_, waits) = await PassAsync(mover, kit.Time);

        var start = TimeSpan.FromMilliseconds(100);
        var doubled = TimeSpan.FromMilliseconds(50);
        waits.Should().Equal([start, start, start, doubled, doubled], "the rate holds until the increase interval has passed, then doubles");
    }

    [Fact]
    public async Task A_wait_under_one_millisecond_is_carried_into_the_next_key_and_the_rate_holds()
    {
        await using var kit = await OpenAsync();
        await SeedAsync(kit, 4, "v");
        var mover = Mover(kit, Rate(kit, new SwappableOptions(new KeyMoveMoverOptions { StartKeysPerSecond = 2000 })), LongSlice);

        var (step, waits) = await PassAsync(mover, kit.Time);

        step.Ended!.Moved.Should().Be(4);
        waits.Should().Equal([OneKeyAtStart, OneKeyAtStart], "two keys of 0.5 ms each make one wait of 1 ms");
    }

    [Fact]
    public async Task A_reload_during_a_wait_moves_its_end_and_holds_for_the_keys_after_it()
    {
        await using var kit = await OpenAsync();
        await SeedAsync(kit, 3, "v");
        var options = new SwappableOptions(new KeyMoveMoverOptions { GlobalKeysPerSecond = 1 });
        var slice = TimeSpan.FromMilliseconds(100);
        var mover = Mover(kit, Rate(kit, options), slice);

        var (step, waits) = await PassAsync(mover, kit.Time, onWait: count =>
        {
            if (count == 1)
            {
                options.Value = new KeyMoveMoverOptions();
            }
        });

        step.Ended!.Moved.Should().Be(3);
        waits.Should().Equal(slice, OneKeyAtStart, OneKeyAtStart);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_bytes_of_each_value_are_charged_to_the_key_after_it_at_the_unit_rate_and_under_the_node_cap(bool global)
    {
        await using var kit = await OpenAsync();
        await SeedAsync(kit, 3, new string('x', 2048));
        var options = global ? new KeyMoveMoverOptions { GlobalBytesPerSecond = 1024 } : new KeyMoveMoverOptions { StartBytesPerSecond = 1024 };
        var mover = Mover(kit, Rate(kit, new SwappableOptions(options)), LongSlice);

        var (step, waits) = await PassAsync(mover, kit.Time);

        step.Ended!.Moved.Should().Be(3);
        waits.Should().HaveCount(4, "the last value's bytes are waited out before the pass ends");
        waits[0].Should().Be(OneKeyAtStart, "the first key owes no bytes");
        waits.Skip(1).Should().AllBeEquivalentTo(TimeSpan.FromSeconds(2), "a value of 2 KiB costs 2 s at 1 KiB/s");
    }

    private static AimdMoveRate Rate(TwoServerKit kit, IOptionsMonitor<KeyMoveMoverOptions> options, KeyMoveHealthState health = KeyMoveHealthState.Green) =>
        new(new MoveRateTests.FakeHealth { State = health }, options, kit.Time);

    private static RedisKey Data(TwoServerKit kit, RecordSide side, string logical) => kit.Placement.Names(side).WitnessRecords(side, kit.Group, logical).Effect.Data;

    private static async Task SeedAsync(TwoServerKit kit, int count, string value)
    {
        for (var i = 0; i < count; i++)
        {
            await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, kit.LibraryPrefix + "k" + i), value);
        }
    }

    // Steps to the end of one pass; the servers hold other tests' keys, so a pass may take more than one scan page.
    private static async Task<(InstanceMoverStep Step, List<TimeSpan> Waits)> PassAsync(InstanceMover mover, ManualTimeProvider time, Action<int>? onWait = null)
    {
        var waits = new List<TimeSpan>();
        for (var i = 0; i < MaxSteps; i++)
        {
            var (step, stepWaits) = await StepAsync(mover, time, count => onWait?.Invoke(waits.Count + count));
            waits.AddRange(stepWaits);
            if (step.Kind == InstanceMoverStepKind.PassEnded)
            {
                return (step, waits);
            }

            step.Kind.Should().Be(InstanceMoverStepKind.Moving, step.Reason);
        }

        throw new InvalidOperationException($"No pass ended after {MaxSteps} steps.");
    }

    // Steps until a step waits on the pace or stops; a scan page without this test's keys sets no wait.
    private static async Task<(InstanceMoverStep Step, List<TimeSpan> Waits)> UntilPacedAsync(InstanceMover mover, ManualTimeProvider time, Action<int> onWait)
    {
        for (var i = 0; i < MaxSteps; i++)
        {
            var (step, waits) = await StepAsync(mover, time, onWait);
            if (waits.Count > 0 || step.Kind != InstanceMoverStepKind.Moving)
            {
                return (step, waits);
            }
        }

        throw new InvalidOperationException($"No step waited after {MaxSteps} steps.");
    }

    // Steps until a step is not a plain move: the next pass end, wait or drain.
    private static async Task<InstanceMoverStep> UntilStoppedAsync(InstanceMover mover, ManualTimeProvider time)
    {
        for (var i = 0; i < MaxSteps; i++)
        {
            var (step, _) = await StepAsync(mover, time);
            if (step.Kind != InstanceMoverStepKind.Moving)
            {
                return step;
            }
        }

        throw new InvalidOperationException($"No step stopped after {MaxSteps} steps.");
    }

    // Starts steps until one sets a timer, and returns that step still waiting on it.
    private static async Task<Task<InstanceMoverStep>> StepToWaitAsync(InstanceMover mover, ManualTimeProvider time, CancellationToken cancellationToken)
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var timer = time.NextTimerAsync(stop.Token).AsTask();
        for (var i = 0; i < MaxSteps; i++)
        {
            var step = mover.RunOnceAsync(cancellationToken);
            if (await Task.WhenAny(timer, step) == timer)
            {
                return step;
            }

            (await step).Kind.Should().Be(InstanceMoverStepKind.Moving);
        }

        await stop.CancelAsync();
        throw new InvalidOperationException($"No step waited after {MaxSteps} steps.");
    }

    // Counts the mover pauses raised in this test's own flow.
    private static MeterListener PauseListener(Action counted)
    {
        var listener = new MeterListener
        {
            InstrumentPublished = (instrument, l) =>
            {
                if (instrument.Meter.Name == RouterTelemetry.MeterName && instrument.Name == RouterTelemetry.KeyMoveMoverPaused)
                {
                    l.EnableMeasurementEvents(instrument);
                }
            },
        };
        listener.SetMeasurementEventCallback<long>((_, _, _, _) =>
        {
            if (Mine.Value)
            {
                counted();
            }
        });
        listener.Start();
        return listener;
    }

    // Runs one step and moves the clock to each timer it sets; returns the step and the waits in the order they were set. A step that sets no timer ends the loop.
    private static async Task<(InstanceMoverStep Step, List<TimeSpan> Waits)> StepAsync(InstanceMover mover, ManualTimeProvider time, Action<int>? onWait = null)
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        await DrainTimersAsync(time);
        var step = mover.RunOnceAsync(Ct);
        var waits = new List<TimeSpan>();
        while (true)
        {
            var timer = time.NextTimerAsync(stop.Token).AsTask();
            if (await Task.WhenAny(timer, step) != timer)
            {
                await stop.CancelAsync();
                return (await step, waits);
            }

            var wait = await timer;
            waits.Add(wait);
            onWait?.Invoke(waits.Count);
            time.Advance(wait);
        }
    }

    // Takes the timers the kit's setup set, so the step's waits are the only ones read after it.
    private static async Task DrainTimersAsync(ManualTimeProvider time)
    {
        using var drain = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        while (true)
        {
            var timer = time.NextTimerAsync(drain.Token).AsTask();
            if (!timer.IsCompleted)
            {
                await drain.CancelAsync();
                await timer.ContinueWith(static _ => { }, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
                return;
            }

            _ = await timer;
        }
    }

    private static InstanceMover Mover(TwoServerKit kit, AimdMoveRate rate, TimeSpan slice, Func<bool>? leads = null, KeyMoveKind kind = KeyMoveKind.String, Func<PrimaryMemory>? memory = null)
    {
        var rolls = new InstanceRollWatch();
        var witness = new InstanceWitness(kit.Placement, Scripts, kit.Generations, kit.Time, rolls.Report);
        var src = new InstanceSide(kit.Views, RecordSide.Src, kit.Placement.Names(RecordSide.Src), kit.SrcCapabilities, [kit.LibraryPrefix]);
        var dst = new InstanceSide(kit.Views, RecordSide.Dst, kit.Placement.Names(RecordSide.Dst), kit.DstCapabilities, [kit.LibraryPrefix]);
        var sides = new InstanceMoverSides(src, dst, Primaries, kit.Generations, kit.Views.Changes, rolls);
        var options = new InstanceMoverOptions(new InstancePromotionOptions(TimeSpan.FromHours(1), TimeSpan.FromSeconds(5), kit.Views.Changes))
        {
            ScanCount = 100,
            HeadroomInterval = HeadroomInterval,
            Pace = new InstanceMoverPace(new SpinGuard(new MoveRatePace(rate)), kit.Time, slice, leads),
        };
        var guard = new InstanceHeadroomGuard((_, _) => Task.FromResult<IReadOnlyList<PrimaryMemory>>([memory?.Invoke() ?? Ample]), options, kit.Time);
        return new InstanceMover(kit.Group, witness, sides, [new MoveScan(kit.LibraryPrefix + "*", kind)], async _ => await kit.ReadStateAsync(), guard, options);

        MoveScripts Scripts(RecordSide side) => side == RecordSide.Src ? kit.SrcCapabilities.MoveScriptsOn(kit.RawSrc, "src") : kit.DstCapabilities.MoveScriptsOn(kit.RawDst, "dst");

        Task<IReadOnlyList<IServer>> Primaries(RecordSide side, CancellationToken cancellationToken)
        {
            var mux = side == RecordSide.Src ? kit.SrcMux : kit.DstMux;
            return Task.FromResult<IReadOnlyList<IServer>>([mux.GetServer(mux.GetEndPoints()[0])]);
        }
    }

    // A copying state that every node acknowledged, with the move id the planner would have given it.
    private async Task<TwoServerKit> OpenAsync()
    {
        var kit = await TwoServerKit.CreateAsync(fixture);
        try
        {
            var state = await kit.SeedAsync();
            (await kit.RunAsync(state, TwoServerKit.Target(state, KeyMoveStates.Copying) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
            var copying = (await kit.ReadStateAsync())!;
            await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.MoveId, copying.Ep);
            await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.AllAck, copying.Id);
            return kit;
        }
        catch
        {
            await kit.DisposeAsync();
            throw;
        }
    }

    private sealed class SwappableOptions(KeyMoveMoverOptions initial) : IOptionsMonitor<KeyMoveMoverOptions>
    {
        public KeyMoveMoverOptions Value { get; set; } = initial;

        public KeyMoveMoverOptions CurrentValue => Value;

        public KeyMoveMoverOptions Get(string? name) => Value;

        public IDisposable? OnChange(Action<KeyMoveMoverOptions, string?> listener) => null;
    }

    // Fails the step when the mover asks what is left of a wait many times while the clock stands still, so a pace that spins fails instead of hanging.
    private sealed class SpinGuard(IMovePace inner) : IMovePace
    {
        private const int MostAsks = 1_000;
        private int _asks;

        public ValueTask EvaluateAsync(string unit, CancellationToken cancellationToken) => inner.EvaluateAsync(unit, cancellationToken);

        public void Owe(string unit, long bytes) => inner.Owe(unit, bytes);

        public long TakeDebt(string unit) => inner.TakeDebt(unit);

        public void Begin(string unit) => inner.Begin(unit);

        public TimeSpan Reserve(string unit, int keys, long bytes)
        {
            _asks = 0;
            return inner.Reserve(unit, keys, bytes);
        }

        public TimeSpan? Remaining(string unit) =>
            ++_asks > MostAsks ? throw new InvalidOperationException("The mover spun on the rest of a wait.") : inner.Remaining(unit);

        public void Observed(string unit, bool moved, TimeSpan elapsed) => inner.Observed(unit, moved, elapsed);
    }
}
