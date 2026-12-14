namespace UiPath.Caching.Migration.Tests.KeyMove;

// A dry run probes the keys of a page together, up to the width.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class MoverConcurrencyTests(RedisFixture fixture)
{
    // Yields given to a probe that waits for the others to arrive, so a dry run that never overlaps its probes fails the assertion instead of waiting; the first probe to run out lets all the others pass.
    private const int ArrivalYields = 3_000_000;

    // A SCAN count far above the keys of the shared test database, so the 12 keys of the test arrive in one page and can overlap.
    private const int WholeDatabaseScanCount = 10_000_000;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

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
