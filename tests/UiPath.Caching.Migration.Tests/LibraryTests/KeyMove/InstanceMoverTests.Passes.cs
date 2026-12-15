using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceMoverTests
{
    private static readonly IReadOnlyList<PrimaryMemory> Full = [new PrimaryMemory(new DnsEndPoint("full", 1), 1L << 30, 1L << 30)];
    private static readonly IReadOnlyList<PrimaryMemory> Roomy = [new PrimaryMemory(new DnsEndPoint("roomy", 1), 1L << 20, 1L << 40)];

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_copy_pauses_on_the_headroom_of_the_instance_it_writes_to_and_never_on_the_other(bool reverse)
    {
        await using var kit = await OpenAsync(scripts: true, reverse);
        await AcknowledgeAsync(kit);
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        var a = kit.LibraryPrefix + "a";
        await Raw(kit, source).StringSetAsync(Data(kit, source, a), "v-a");
        var full = target;
        var run = Run(kit, headroom: side => side == full ? Full : Roomy);

        (await run.Mover.RunOnceAsync(Ct)).Should().Be(InstanceMoverStep.Waiting(InstanceHeadroomGuard.LowHeadroom));

        // The instance the copy reads from is full now, as a destination is before a reverse frees it: the copy goes on.
        full = source;
        kit.Time.Advance(TimeSpan.FromSeconds(10));
        await run.UntilAsync(InstanceMoverStepKind.Drained);

        run.HeadroomSides.Should().NotBeEmpty().And.OnlyContain(side => side == target);
        (await Raw(kit, target).StringGetAsync(Data(kit, target, a))).Should().Be((RedisValue)"v-a");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_instance_with_no_memory_limit_never_pauses_the_copy_that_writes_to_it(bool reverse)
    {
        await using var kit = await OpenAsync(scripts: true, reverse);
        await AcknowledgeAsync(kit);
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        var a = kit.LibraryPrefix + "a";
        await Raw(kit, source).StringSetAsync(Data(kit, source, a), "v-a");

        // maxmemory 0 reads as a limit of zero.
        var run = Run(kit, headroom: _ => [new PrimaryMemory(new DnsEndPoint("unlimited", 1), 10L << 30, 0)]);
        await run.UntilAsync(InstanceMoverStepKind.Drained);

        run.Reports.Should().NotContain(report => report.Kind == InstanceHeadroomGuard.PausedAlert);
        (await Raw(kit, target).StringGetAsync(Data(kit, target, a))).Should().Be((RedisValue)"v-a");
    }

    [Fact]
    public async Task Near_the_limit_the_guard_is_asked_before_each_key_of_a_page()
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        string[] keys = [kit.LibraryPrefix + "a", kit.LibraryPrefix + "b"];
        foreach (var key in keys)
        {
            await kit.RawSrc.StringSetAsync(key, "v-" + key);
        }

        // The step and the first key read a destination near its reserve; the second key reads it full.
        var near = new PrimaryMemory(new DnsEndPoint("dst", 1), (1L << 30) - (100L << 20), 1L << 30);
        var reads = 0;
        var run = Run(kit, headroom: _ => ++reads <= 2 ? [near] : Full, scanCount: 100);

        (await run.Mover.RunOnceAsync(Ct)).Should().Be(InstanceMoverStep.Waiting(InstanceHeadroomGuard.LowHeadroom));

        reads.Should().Be(3);
        var moved = 0;
        foreach (var key in keys)
        {
            moved += await kit.RawDst.KeyExistsAsync(key) ? 1 : 0;
        }

        moved.Should().Be(1, "the pause came between the two keys of the page");
    }

    [Fact]
    public async Task Far_from_the_limit_a_page_promotes_keys_concurrently_and_pipelines_target_checks()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = await AcknowledgeAsync(kit);
        var scriptsCounter = new ConcurrencyCounter();
        var postPublishCounter = new ConcurrencyCounter();
        var observedDst = InterceptingProxy.Wrap(kit.RawDst, (method, args) =>
        {
            if (method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args is [string script, RedisKey[] k, RedisValue[] v, CommandFlags f])
            {
                return scriptsCounter.TrackAsync(() => kit.RawDst.ScriptEvaluateAsync(script, k, v, f));
            }

            if (method.Name == nameof(IDatabase.KeyExistsAsync) && args is [RedisKey ek, CommandFlags ef])
            {
                return postPublishCounter.TrackAsync(() => kit.RawDst.KeyExistsAsync(ek, ef));
            }

            if (method.Name == nameof(IDatabase.HashGetAsync) && args is [RedisKey hk, RedisValue[] hf, CommandFlags hflags] && hk == kit.StateKey)
            {
                return postPublishCounter.TrackAsync(() => kit.RawDst.HashGetAsync(hk, hf, hflags));
            }

            return InterceptingProxy.Proceed;
        });

        var run = Run(kit, dst: observedDst, headroom: _ => Roomy, scanCount: 100, keyConcurrency: 4);
        var single = kit.LibraryPrefix + "single";
        await kit.RawSrc.StringSetAsync(single, "v-single");
        var outcome = await run.Witnesses.PromoteAsync(kit.Group, single, state, new InstancePromotionOptions(TimeSpan.FromHours(1), TimeSpan.FromSeconds(5), kit.Views.Changes), Ct);
        outcome.Should().Be(InstancePromotionOutcome.Moved);
        postPublishCounter.Peak.Should().Be(2, "target existence and state-hold reads after publish are dispatched concurrently");

        var keys = Enumerable.Range(0, 4).Select(i => kit.LibraryPrefix + "parallel-" + i).ToArray();
        foreach (var key in keys)
        {
            await kit.RawSrc.StringSetAsync(key, "v-" + key);
        }

        await run.UntilAsync(InstanceMoverStepKind.Drained);

        scriptsCounter.Peak.Should().BeGreaterThan(1, "a roomy page dispatches multiple key promotions in flight");
        foreach (var key in keys)
        {
            (await kit.RawDst.StringGetAsync(key)).Should().Be((RedisValue)("v-" + key));
            (await kit.RawSrc.KeyExistsAsync(key)).Should().BeFalse();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_later_pass_withdraws_the_certificate_at_the_key_it_moves_or_fails_not_at_its_end(bool fails)
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        await kit.RawSrc.StringSetAsync(kit.LibraryPrefix + "a", "v-a");
        var run = Run(kit, scans: [new MoveScan(kit.LibraryPrefix + "*", KeyMoveKind.String), new MoveScan(kit.LibraryPrefix + "h*", KeyMoveKind.Hash)], units: () => 2);
        await run.UntilAsync(InstanceMoverStepKind.Drained);
        run.Mover.Certificate.Should().NotBeNull();

        // A key the drain did not see: a string the next pass moves, or a hash it cannot move.
        if (fails)
        {
            await kit.RawSrc.HashSetAsync(kit.LibraryPrefix + "h1", "f", "v");
        }
        else
        {
            await kit.RawSrc.StringSetAsync(kit.LibraryPrefix + "late", "v-late");
        }

        var steps = new List<InstanceMoverStep>();
        while (run.Mover.Certificate is not null)
        {
            steps.Add(await run.Mover.RunOnceAsync(Ct));
            steps.Count.Should().BeLessThan(MaxSteps);
        }

        steps.Should().OnlyContain(step => step.Kind == InstanceMoverStepKind.Moving, "the pass that withdrew it has not ended");
    }

    [Fact]
    public async Task A_pass_walks_every_scan_on_every_primary()
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        await kit.RawSrc.StringSetAsync(kit.LibraryPrefix + "a1", "v-a");
        await kit.RawSrc.StringSetAsync(kit.LibraryPrefix + "b1", "v-b");
        var run = Run(kit, scans: [new MoveScan(kit.LibraryPrefix + "a*", KeyMoveKind.String), new MoveScan(kit.LibraryPrefix + "b*", KeyMoveKind.String)], units: () => 3);

        var steps = await run.UntilAsync(InstanceMoverStepKind.Drained);

        steps.First(step => step.Kind == InstanceMoverStepKind.PassEnded).Ended!.Moved.Should().Be(2);
        var walks = run.ScanArguments.Where(arguments => (string)arguments[0] == "0").Select(arguments => (string)arguments[2]).ToList();
        walks.Should().HaveCount(2 * 3 * 2, "two passes, each walking two scans on three primaries");
        walks.Distinct().Should().HaveCount(2);
        (await kit.RawDst.StringGetAsync(kit.LibraryPrefix + "b1")).Should().Be((RedisValue)"v-b");
    }

    [Fact]
    public async Task A_restart_whose_reading_fails_waits_with_its_alert_once_and_restarts_when_the_reading_is_back()
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        await kit.RawSrc.StringSetAsync(kit.LibraryPrefix + "a", "v-a");
        var run = Run(kit, units: () => 2);
        (await run.Mover.RunOnceAsync(Ct)).Kind.Should().Be(InstanceMoverStepKind.Moving);

        kit.Views.Changes.Observe(RecordSide.Src);
        kit.Generations.Unknown(RecordSide.Src, true);
        (await run.Mover.RunOnceAsync(Ct)).Should().Be(InstanceMoverStep.Waiting(InstanceMover.GenerationWait));
        (await run.Mover.RunOnceAsync(Ct)).Should().Be(InstanceMoverStep.Waiting(InstanceMover.GenerationWait));
        kit.Generations.Unknown(RecordSide.Src, false);
        var steps = await run.UntilAsync(InstanceMoverStepKind.Drained);

        run.Reports.Should().ContainSingle(report => report.Kind == InstanceMover.RestartedAlert);
        steps.First(step => step.Kind == InstanceMoverStepKind.PassEnded).Ended!.Restarts.Should().Be(1);
    }

    [Fact]
    public async Task A_pass_end_waits_for_its_generation_reading_and_for_the_primaries_of_the_next_pass()
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        await kit.RawSrc.StringSetAsync(kit.LibraryPrefix + "a", "v-a");
        var units = 2;
        var run = Run(kit, units: () => units);
        while (!await kit.RawDst.KeyExistsAsync(kit.LibraryPrefix + "a"))
        {
            (await run.Mover.RunOnceAsync(Ct)).Kind.Should().Be(InstanceMoverStepKind.Moving);
        }

        kit.Generations.Unknown(RecordSide.Dst, true);
        (await StepPastMovingAsync(run)).Should().Be(InstanceMoverStep.Waiting(InstanceMover.GenerationWait));
        kit.Generations.Unknown(RecordSide.Dst, false);
        units = 0;
        (await run.Mover.RunOnceAsync(Ct)).Should().Be(InstanceMoverStep.Waiting(InstanceMover.PrimariesWait));
        units = 2;
        var ended = await run.Mover.RunOnceAsync(Ct);

        ended.Kind.Should().Be(InstanceMoverStepKind.PassEnded);
        ended.Ended.Should().Be(new InstanceMoverPass(Confirming: false, Counted: true, Restarts: 0, Moved: 1, Failed: 0));
        run.Reports.Should().BeEmpty();
        await run.UntilAsync(InstanceMoverStepKind.Drained);
    }

    [Fact]
    public async Task An_unreachable_instance_keeps_the_pass_and_is_reported_once_it_lasts()
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        await kit.RawSrc.StringSetAsync(kit.LibraryPrefix + "a", "v-a");
        var down = false;
        var run = Run(
            kit,
            readState: async () => down ? throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "down") : (await kit.ReadStateAsync())!,
            units: () => 2);
        (await run.Mover.RunOnceAsync(Ct)).Kind.Should().Be(InstanceMoverStepKind.Moving);

        down = true;
        for (var i = 0; i < 4; i++)
        {
            (await run.Mover.RunOnceAsync(Ct)).Should().Be(InstanceMoverStep.Waiting(InstanceMover.UnavailableWait));
        }

        run.Reports.Should().ContainSingle(report => report.Kind == InstanceMover.UnavailableAlert).Which.Detail.Should().Be($"{kit.Group}:{nameof(RedisConnectionException)}");
        down = false;
        var ended = await run.UntilAsync(InstanceMoverStepKind.PassEnded);
        ended[^1].Ended.Should().Be(new InstanceMoverPass(Confirming: false, Counted: true, Restarts: 0, Moved: 1, Failed: 0), "the pass went on where it stood");

        down = true;
        for (var i = 0; i < 3; i++)
        {
            await run.Mover.RunOnceAsync(Ct);
        }

        run.Reports.Count(report => report.Kind == InstanceMover.UnavailableAlert).Should().Be(2, "a step that worked starts the count again");
    }

    [Fact]
    public async Task Two_leaders_that_overlap_publish_each_key_once_and_a_new_lease_starts_a_full_pass()
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        string[] keys = [kit.LibraryPrefix + "a", kit.LibraryPrefix + "b", kit.LibraryPrefix + "c"];
        foreach (var key in keys)
        {
            await kit.RawSrc.StringSetAsync(key, "v-" + key);
        }

        var old = Run(kit);
        var next = Run(kit);

        // The old leader has not seen its lease lapse yet and steps on while the new one starts: the target fence decides each key.
        for (var i = 0; i < MaxSteps && (old.Mover.Certificate is null || next.Mover.Certificate is null); i++)
        {
            await old.Mover.RunOnceAsync(Ct);
            await next.Mover.RunOnceAsync(Ct);
        }

        old.Mover.Certificate.Should().NotBeNull();
        next.Mover.Certificate.Should().NotBeNull();
        foreach (var key in keys)
        {
            (await kit.RawDst.StringGetAsync(key)).Should().Be((RedisValue)("v-" + key));
            (await kit.RawSrc.KeyExistsAsync(key)).Should().BeFalse();
        }

        // The old leader learns it lost the lease. Should it lead again, it starts from a full pass with no certificate.
        old.Mover.Reset();
        old.Mover.Certificate.Should().BeNull();
        var resumed = await old.UntilAsync(InstanceMoverStepKind.PassEnded);
        resumed[^1].Ended!.Confirming.Should().BeFalse();
        await old.UntilAsync(InstanceMoverStepKind.Drained);
    }

    private static async Task<InstanceMoverStep> StepPastMovingAsync(MoverRun run)
    {
        for (var i = 0; i < MaxSteps; i++)
        {
            if (await run.Mover.RunOnceAsync(Ct) is { Kind: not InstanceMoverStepKind.Moving } step)
            {
                return step;
            }
        }

        throw new InvalidOperationException($"Every step moved after {MaxSteps} steps.");
    }

    // Holds each call until two are in flight, so calls dispatched together always overlap; a lone call goes on once its yields run out, and the peak stays 1.
    private sealed class ConcurrencyCounter
    {
        private const int MeetAt = 2;
        private const int ArrivalYields = 3_000_000;
        private volatile bool _met;
        private int _inFlight;
        private int _peak;

        public int Peak => Volatile.Read(ref _peak);

        public async Task<T> TrackAsync<T>(Func<Task<T>> call)
        {
            var active = Interlocked.Increment(ref _inFlight);
            int current;
            do
            {
                current = Volatile.Read(ref _peak);
            }
            while (active > current && Interlocked.CompareExchange(ref _peak, active, current) != current);
            _met |= active >= MeetAt;
            try
            {
                for (var yields = 0; !_met && yields < ArrivalYields; yields++)
                {
                    await Task.Yield();
                }

                _met = true;
                return await call();
            }
            finally
            {
                Interlocked.Decrement(ref _inFlight);
            }
        }
    }
}
