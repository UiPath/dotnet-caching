using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed class InstanceMoverRulesTests
{
    private const long GiB = 1L << 30;
    private const long Reserve = 64L << 20;

    private static readonly EndPoint First = new DnsEndPoint("dst-1", 6379);
    private static readonly EndPoint Second = new DnsEndPoint("dst-2", 6379);

    // Used and max of the first primary, then of the second (null for no second), and the reason the guard gives.
    public static TheoryData<long?, long?, long?, long?, string?> Readings => new()
    {
        { 1L << 20, GiB, null, null, null },
        { GiB - Reserve, GiB, null, null, null },
        { GiB - Reserve + 1, GiB, null, null, InstanceHeadroomGuard.LowHeadroom },
        { 10L * GiB, 20L * GiB, null, null, null },
        { 19L * GiB, 20L * GiB, null, null, InstanceHeadroomGuard.LowHeadroom },
        { null, GiB, null, null, InstanceHeadroomGuard.UnknownHeadroom },
        { -1, GiB, null, null, InstanceHeadroomGuard.UnknownHeadroom },
        { 1L << 20, null, null, null, InstanceHeadroomGuard.UnknownHeadroom },
        { 1L << 20, 0, null, null, null },
        { 10L * GiB, 0, null, null, null },
        { 1L << 20, -1, null, null, InstanceHeadroomGuard.UnknownHeadroom },
        { 1L << 20, 0, GiB - 1, GiB, InstanceHeadroomGuard.LowHeadroom },
        { 1L << 20, GiB, GiB - 1, GiB, InstanceHeadroomGuard.LowHeadroom },
        { 1L << 20, GiB, 1L << 20, null, InstanceHeadroomGuard.UnknownHeadroom },
    };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [MemberData(nameof(Readings))]
    public void Every_destination_primary_keeps_the_reserve_free_and_stays_under_the_ceiling(long? used, long? max, long? secondUsed, long? secondMax, string? reason)
    {
        List<PrimaryMemory> readings = [new(First, used, max)];
        if (secondUsed is not null || secondMax is not null)
        {
            readings.Add(new PrimaryMemory(Second, secondUsed, secondMax));
        }

        InstanceHeadroomGuard.Evaluate(readings, Options()).Reason.Should().Be(reason);
    }

    [Theory]
    [InlineData(false, null, 4L * GiB, null)]
    [InlineData(true, null, 4L * GiB, null)]
    [InlineData(false, 20L * GiB, 2L * GiB, InstanceHeadroomGuard.LowHeadroom)]
    [InlineData(false, GiB, 4L * GiB, null)]
    public async Task The_configured_capacity_of_the_side_written_to_takes_precedence_over_the_reported_limit(bool reverse, long? reported, long capacity, string? reason)
    {
        var side = reverse ? RecordSide.Src : RecordSide.Dst;
        var guard = new InstanceHeadroomGuard(
            (_, _) => Task.FromResult<IReadOnlyList<PrimaryMemory>>([new PrimaryMemory(First, 2L * GiB - Reserve, reported)]),
            Options(),
            new ManualTimeProvider())
        {
            CapacityBytes = asked => asked == side ? capacity : 1,
        };

        (await guard.PauseReasonAsync(side, Ct)).Should().Be(reason);
    }

    [Fact]
    public async Task A_side_with_no_configured_capacity_keeps_the_reported_limit()
    {
        var guard = new InstanceHeadroomGuard(
            (_, _) => Task.FromResult<IReadOnlyList<PrimaryMemory>>([new PrimaryMemory(First, GiB, null)]),
            Options(),
            new ManualTimeProvider())
        {
            CapacityBytes = _ => null,
        };

        (await guard.PauseReasonAsync(RecordSide.Src, Ct)).Should().Be(InstanceHeadroomGuard.UnknownHeadroom);
    }

    [Fact]
    public void No_reading_pauses_the_mover()
    {
        InstanceHeadroomGuard.Evaluate([], Options()).Should().Be(new HeadroomVerdict(InstanceHeadroomGuard.UnknownHeadroom, "dst:no_reading", false));
        InstanceHeadroomGuard.Evaluate([], Options(), RecordSide.Src).Detail.Should().Be("src:no_reading");
    }

    [Fact]
    public async Task Near_the_reserve_the_guard_reads_before_each_ask_and_far_from_it_once_per_interval()
    {
        var time = new ManualTimeProvider();
        var reads = 0;
        long used = GiB - (3 * Reserve);
        var guard = new InstanceHeadroomGuard(
            (_, _) =>
            {
                reads++;
                return Task.FromResult<IReadOnlyList<PrimaryMemory>>([new PrimaryMemory(First, used, GiB)]);
            },
            Options(),
            time);

        (await guard.PauseReasonAsync(RecordSide.Dst, Ct)).Should().BeNull();
        (await guard.PauseReasonAsync(RecordSide.Dst, Ct)).Should().BeNull();
        reads.Should().Be(1, "a reading far from the reserve stands for its interval");

        time.Advance(Options().HeadroomInterval);
        used = GiB - Reserve - 1;
        (await guard.PauseReasonAsync(RecordSide.Dst, Ct)).Should().BeNull();
        used = GiB - Reserve + 1;
        (await guard.PauseReasonAsync(RecordSide.Dst, Ct)).Should().Be(InstanceHeadroomGuard.LowHeadroom, "within one reserve of the pause the next ask reads again");
        (await guard.PauseReasonAsync(RecordSide.Dst, Ct)).Should().Be(InstanceHeadroomGuard.LowHeadroom);
        reads.Should().Be(3, "a paused reading stands for its interval");
    }

    [Fact]
    public void A_paused_verdict_stays_paused_for_its_interval_whatever_the_order_of_the_primaries()
    {
        PrimaryMemory full = new(First, GiB - 1, GiB);
        PrimaryMemory near = new(Second, GiB - Reserve - 1, GiB);

        InstanceHeadroomGuard.Evaluate([full, near], Options()).Should().Match<HeadroomVerdict>(verdict => verdict.Reason == InstanceHeadroomGuard.LowHeadroom && !verdict.Near);
        InstanceHeadroomGuard.Evaluate([near, full], Options()).Should().Match<HeadroomVerdict>(verdict => verdict.Reason == InstanceHeadroomGuard.LowHeadroom && !verdict.Near);
        InstanceHeadroomGuard.Evaluate([near], Options()).Should().Be(new HeadroomVerdict(null, "dst:headroom_ok", true));
    }

    [Fact]
    public async Task Each_side_has_its_own_reading()
    {
        var sides = new List<RecordSide>();
        var guard = new InstanceHeadroomGuard(
            (side, _) =>
            {
                sides.Add(side);
                return Task.FromResult<IReadOnlyList<PrimaryMemory>>(side == RecordSide.Dst ? [new PrimaryMemory(First, GiB, GiB)] : [new PrimaryMemory(Second, 1, GiB)]);
            },
            Options(),
            new ManualTimeProvider());

        (await guard.PauseReasonAsync(RecordSide.Dst, Ct)).Should().Be(InstanceHeadroomGuard.LowHeadroom);
        (await guard.PauseReasonAsync(RecordSide.Src, Ct)).Should().BeNull("a full destination never pauses the copy that writes to the source");
        sides.Should().Equal(RecordSide.Dst, RecordSide.Src);
    }

    [Theory]
    [InlineData("connection")]
    [InlineData("timeout")]
    public async Task A_reading_that_fails_pauses_the_mover_and_one_that_works_again_resumes_it(string failure)
    {
        var time = new ManualTimeProvider();
        var reports = new List<(string Kind, string Detail)>();
        var options = Options() with { Report = (kind, detail) => reports.Add((kind, detail)) };
        var fail = true;
        var guard = new InstanceHeadroomGuard(
            (_, _) => fail ? Task.FromException<IReadOnlyList<PrimaryMemory>>(Failure()) : Task.FromResult<IReadOnlyList<PrimaryMemory>>([new PrimaryMemory(First, 1, GiB)]),
            options,
            time);

        (await guard.PauseReasonAsync(RecordSide.Dst, Ct)).Should().Be(InstanceHeadroomGuard.UnknownHeadroom);
        fail = false;
        (await guard.PauseReasonAsync(RecordSide.Dst, Ct)).Should().Be(InstanceHeadroomGuard.UnknownHeadroom, "the failed reading stands for its interval");
        time.Advance(options.HeadroomInterval);
        (await guard.PauseReasonAsync(RecordSide.Dst, Ct)).Should().BeNull();

        reports.Select(report => report.Kind).Should().Equal(InstanceHeadroomGuard.PausedAlert, InstanceHeadroomGuard.ResumedAlert);

        Exception Failure() => failure == "timeout" ? new TimeoutException() : new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "gone");
    }

    [Fact]
    public async Task A_reading_that_fails_for_another_reason_is_not_swallowed()
    {
        var guard = new InstanceHeadroomGuard((_, _) => Task.FromException<IReadOnlyList<PrimaryMemory>>(new InvalidOperationException("bug")), Options(), new ManualTimeProvider());

        await FluentActions.Awaiting(() => guard.PauseReasonAsync(RecordSide.Dst, Ct)).Should().ThrowAsync<InvalidOperationException>();
    }

    [Theory]
    [InlineData(0, 10, 0, 0.95)]
    [InlineData(1, 0, 0, 0.95)]
    [InlineData(1, 10, -1, 0.95)]
    [InlineData(1, 10, 0, 0)]
    [InlineData(1, 10, 0, 1.01)]
    [InlineData(1, 10, 0, 0.95, 0)]
    public void Settings_out_of_range_are_refused(int scanCount, int intervalSeconds, long reserve, double ceiling, int unavailableSteps = 1)
    {
        var options = Options() with
        {
            ScanCount = scanCount,
            HeadroomInterval = TimeSpan.FromSeconds(intervalSeconds),
            HeadroomReserveBytes = reserve,
            HeadroomCeilingFraction = ceiling,
            UnavailableAlertSteps = unavailableSteps,
        };

        FluentActions.Invoking(options.Validate).Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public void The_roll_watch_counts_each_rolled_key_once_per_group_and_side()
    {
        var watch = new InstanceRollWatch();

        watch.Report("g", "a", RecordSide.Src);
        watch.Report("g", "a", RecordSide.Src);
        watch.Report("g", "b", RecordSide.Src);
        watch.Report("g", "a", RecordSide.Dst);
        watch.Report("h", "a", RecordSide.Dst);

        watch.Count("g", RecordSide.Src).Should().Be(2);
        watch.Count("g", RecordSide.Dst).Should().Be(1);
        watch.Count("h", RecordSide.Dst).Should().Be(1, "a rolled key of another group restarts none of this group's passes");
        watch.Count("h", RecordSide.Src).Should().Be(0);
    }

    [Fact]
    public void A_full_roll_watch_starts_empty_so_a_key_reported_again_counts_as_new()
    {
        var watch = new InstanceRollWatch();
        for (var i = 0; i < InstanceRollWatch.MaxKeys; i++)
        {
            watch.Report("g", "k" + i, RecordSide.Src);
        }

        watch.Report("g", "k0", RecordSide.Src);

        watch.Count("g", RecordSide.Src).Should().Be(InstanceRollWatch.MaxKeys + 1);
    }

    [Theory]
    [InlineData("state")]
    [InlineData("durable")]
    [InlineData("id")]
    [InlineData("move")]
    [InlineData("direction")]
    [InlineData("ack")]
    [InlineData("plan")]
    [InlineData("src")]
    [InlineData("dst")]
    [InlineData("allowed")]
    [InlineData("allowed_missing")]
    public void A_certificate_holds_only_for_its_own_identity_plan_and_generations(string change)
    {
        var generations = new GenerationPair(new ServerGeneration("run-src", "repl-src"), new ServerGeneration("run-dst", "repl-dst"));
        var state = new StateRecord(KeyMoveStates.Copying, MoverPasses.Forward, 3, "id-1", true, 1, string.Empty, 7, string.Empty, string.Empty, "id-1", string.Empty, string.Empty, string.Empty);
        var certificate = new InstanceDrainCertificate("g", "id-1", 7, MoverPasses.Forward, "plan", "AA|BB", generations, 0);
        certificate.IsCurrent(state, generations, "plan", "AA|BB").Should().BeTrue();

        var changed = change switch
        {
            "state" => (state with { State = KeyMoveStates.Copied }, generations, "plan", "AA|BB"),
            "durable" => (state with { Durable = false }, generations, "plan", "AA|BB"),
            "id" => (state with { Id = "id-2", AllAck = "id-2" }, generations, "plan", "AA|BB"),
            "move" => (state with { MoveId = 8 }, generations, "plan", "AA|BB"),
            "direction" => (state with { Direction = MoverPasses.Reverse }, generations, "plan", "AA|BB"),
            "ack" => (state with { AllAck = string.Empty }, generations, "plan", "AA|BB"),
            "plan" => (state, generations, "other", "AA|BB"),
            "allowed" => (state, generations, "plan", "AA,CC|BB"),
            "allowed_missing" => (state, generations, "plan", (string?)null),
            "src" => (state, generations with { Src = new ServerGeneration("run-src-2", "repl-src") }, "plan", "AA|BB"),
            _ => (state, generations with { Dst = new ServerGeneration("run-dst", "repl-dst-2") }, "plan", "AA|BB"),
        };

        certificate.IsCurrent(changed.Item1, changed.Item2, changed.Item3, changed.Item4).Should().BeFalse();        certificate.Evidence.Should().Be("g|id-1|7|fwd|plan|run-src:repl-src|run-dst:repl-dst");
    }

    private static InstanceMoverOptions Options() => new(new InstancePromotionOptions(TimeSpan.FromHours(1), TimeSpan.FromSeconds(5)));
}
