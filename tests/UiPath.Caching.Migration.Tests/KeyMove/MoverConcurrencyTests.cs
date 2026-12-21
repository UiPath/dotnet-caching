using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The keys of one batch move together up to the width, and a key that ends the batch lets the running ones finish and starts no other; a dry run probes the keys of a page together.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class MoverConcurrencyTests(RedisFixture fixture)
{
    // Yields given to a key that waits for the others to arrive, so a mover that never overlaps its keys fails the assertion instead of waiting; the first key to run out lets all the others pass.
    private const int ArrivalYields = 3_000_000;

    // A SCAN count far above the keys of the shared test database, so the 12 keys of the test arrive in one page and can overlap.
    private const int WholeDatabaseScanCount = 10_000_000;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(1, 1)]
    [InlineData(4, 4)]
    public async Task The_keys_of_a_batch_run_together_up_to_the_width(int width, int expectedPeak)
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        var keys = Enumerable.Range(0, 12).Select(i => "k" + i).ToArray();
        await kit.SeedAsync(keys);
        var meeting = new Meeting(4);
        var target = new CountingTarget(kit.Target) { Before = async (_, _) => { await meeting.ArriveAsync(); return null; } };

        await RunAsync(kit, target, width);

        meeting.Peak.Should().Be(expectedPeak);
        target.TotalMoved.Should().Be(keys.Length);
        foreach (var key in keys)
        {
            (await kit.Db.StringGetAsync(kit.Kit.N(key))).ToString().Should().Be("v-" + key);
        }
    }

    [Fact]
    public async Task A_key_that_ends_the_batch_lets_the_running_keys_finish_and_starts_no_other()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        var keys = Enumerable.Range(0, 12).Select(i => "k" + i).ToArray();
        await kit.SeedAsync(keys);
        var meeting = new Meeting(4);

        // SCAN does not return the keys in the order they were written, so the key that ends the batch is the first one the mover starts.
        string? stopper = null;
        var ending = new TaskCompletionSource<MoveResult?>();
        var closed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var target = new CountingTarget(kit.Target)
        {
            Before = (key, _) => Interlocked.CompareExchange(ref stopper, key, null) is null ? EndingAsync() : RunningAsync(),
        };

        await RunAsync(kit, target, 4);

        meeting.Peak.Should().Be(4);
        target.Total.Should().Be(4, "the keys beyond the window were never started");
        target.TotalMoved.Should().Be(3, "the three keys that were running finished");
        (await kit.Db.StringGetAsync(kit.Kit.L(stopper!))).HasValue.Should().BeTrue("the key that ended the batch stays where it was");

        // The mover awaits the answer before the other keys start, and does no I/O after it,
        // so it takes the answer and closes the batch inside the call that sets it: no running key goes on before that.
        Task<MoveResult?> EndingAsync()
        {
            _ = AnswerAsync();
            return ending.Task;

            async Task AnswerAsync()
            {
                await meeting.ArriveAsync();
                ending.SetResult(MoveResult.Skip(MoveResult.OwnershipLost));
                closed.SetResult();
            }
        }

        async Task<MoveResult?> RunningAsync()
        {
            await meeting.ArriveAsync();
            await closed.Task;
            return null;
        }
    }

    [Theory]
    [InlineData(1, 1)]
    [InlineData(4, 4)]
    public async Task A_dry_run_probes_the_keys_of_a_page_together_up_to_the_width_and_reports_what_it_did_one_by_one(int width, int expectedPeak)
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        await kit.SeedAsync([.. Enumerable.Range(0, 12).Select(i => "k" + i)]);
        var meeting = new Meeting(4);
        var probing = new ProbingTarget(kit.Target, meeting);
        var targets = new Dictionary<string, IMoveTarget> { [kit.Kit.Cid] = probing };
        var options = MoverKit.Quick with { ProbeConcurrency = width, ScanCount = WholeDatabaseScanCount };

        var report = await new DryRunner(kit.Kit.Group, kit.Kit.Plane, kit.Space, targets, kit.Units, string.Empty, NoLimit.Instance, kit.Kit.Clock, options, new DryRunOptions { DecodeCap = 2, SampleEvery = 3 }).RunAsync(Ct);

        meeting.Peak.Should().Be(expectedPeak);
        var cache = report.Caches[kit.Kit.Cid];
        cache.Movable.Should().Be(12);
        cache.Probed.Should().Be(12);
        cache.Decoded.Should().Be(5, "the first two keys, then every third as when the keys were probed one by one");
        probing.Decoding.Count(decoded => decoded).Should().Be(5);
    }

    private static async Task RunAsync(MoverKit kit, CountingTarget target, int width)
    {
        var unit = (await kit.Units.ListAsync(Ct)).Single();
        var options = MoverKit.Quick with { KeyConcurrency = width, ScanCount = WholeDatabaseScanCount };
        var runner = new MoverUnitRunner(kit.Kit.Group, unit, MoverKit.MoveId, kit.Kit.Id, _ => Task.FromResult(true), kit.Kit.Plane, kit.Space, new Dictionary<string, IMoveTarget> { [kit.Kit.Cid] = target }, string.Empty, options, NoLimit.Instance, kit.Kit.Clock, new ThrottledAlerts(null, kit.Kit.Clock, TimeSpan.Zero));
        await runner.RunOnceAsync(kit.Kit.Plane.Data!, Ct);
    }

    // Holds each probe until a full window has arrived, and records which probes were asked to decode.
    private sealed class ProbingTarget(IMoveTarget inner, Meeting meeting) : IMoveTarget
    {
        private readonly System.Collections.Concurrent.ConcurrentQueue<bool> _decoding = new();

        public IReadOnlyCollection<bool> Decoding => _decoding;

        public string CacheId => inner.CacheId;

        public bool NoOrigin => inner.NoOrigin;

        public ValueTask<MoveResult> MoveAsync(string key, TimeSpan minTtl, string identity, IMoveOwnership ownership, Action<long, long>? observeSourceTtl, CancellationToken cancellationToken) =>
            inner.MoveAsync(key, minTtl, identity, ownership, observeSourceTtl, cancellationToken);

        public async ValueTask<DryRunProbe> ProbeAsync(string key, TimeSpan minTtl, bool decode, CancellationToken cancellationToken)
        {
            _decoding.Enqueue(decode);
            await meeting.ArriveAsync();
            return await inner.ProbeAsync(key, minTtl, decode, cancellationToken);
        }
    }

    // Holds each key until a full window has arrived, once, and records how many were held together.
    private sealed class Meeting(int width)
    {
        private int _waiting;
        private int _peak;
        private volatile bool _met;

        public int Peak => Volatile.Read(ref _peak);

        public async Task ArriveAsync()
        {
            var now = Interlocked.Increment(ref _waiting);
            int seen;
            while (now > (seen = Volatile.Read(ref _peak)) && Interlocked.CompareExchange(ref _peak, now, seen) != seen)
            {
            }

            _met |= now >= width;
            for (var yields = 0; !_met && yields < ArrivalYields; yields++)
            {
                await Task.Yield();
            }

            _met = true;

            Interlocked.Decrement(ref _waiting);
        }
    }
}
