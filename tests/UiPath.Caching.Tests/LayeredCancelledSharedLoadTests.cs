using System.Reflection;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests;

public sealed class LayeredCancelledSharedLoadTests : CancelledSharedLoadContract, IDisposable
{
    private static readonly TimeSpan Life = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan SoftTimeout = TimeSpan.FromSeconds(2);
    private static readonly CachePolicy FailSafe = new() { FailSafeEnabled = true, FailSafeMaxStaleAge = TimeSpan.FromHours(1), FailSafeCooldown = TimeSpan.FromSeconds(30) };

    private readonly ManualTimeProvider _clock = new(DateTimeOffset.UnixEpoch);
    private readonly RecordingTelemetryProvider _telemetry = new();
    private readonly MultilayerCache _cache;

    public LayeredCancelledSharedLoadTests() => _cache = InMemoryMultilayer.Cache(clock: _clock, telemetry: _telemetry);

    public void Dispose() => _cache.Dispose();

    [Fact]
    public async Task A_result_call_that_came_to_run_its_own_generator_reports_it()
    {
        var shared = new GatedLoad(Cancelled());
        var first = LoadAsync(shared.RunAsync, CancellationToken.None);
        var waiter = _cache.GetOrAddResultAsync<string>("k", new GatedLoad(value: "own", open: true).RunAsync, Life, policy: null, Ct).AsTask();
        shared.Open();

        (await waiter).Should().Be(new CacheResult<string>("own", _clock.GetUtcNow() + Life, WasGenerated: true));
        await Throws<OperationCanceledException>(first);
    }

    [Fact]
    public async Task A_fail_safe_waiter_loads_again_before_it_counts_or_serves_the_failure()
    {
        await WarmAsync();
        var shared = new GatedLoad(Cancelled());
        var first = LoadAsync(shared.RunAsync, CancellationToken.None);
        var waiter = _cache.GetOrAddAsync<string>("k", new GatedLoad(value: "own", open: true).RunAsync, Life, FailSafe, Ct).AsTask();
        shared.Open();

        (await waiter).Should().Be("own");
        await Throws<OperationCanceledException>(first);
        _telemetry.Events.Should().NotContain(e => e.Name == "uipath.caching.fail_safe.served");
    }

    [Fact]
    public async Task A_waiter_without_fail_safe_loads_again_when_the_run_served_the_kept_value_for_its_cancelled_generator()
    {
        await WarmAsync();
        var shared = new GatedLoad(Cancelled());
        var first = _cache.GetOrAddAsync<string>("k", shared.RunAsync, Life, FailSafe, CancellationToken.None).AsTask();
        var waiter = LoadAsync(new GatedLoad(value: "own", open: true).RunAsync, Ct);
        shared.Open();

        (await first).Should().Be("old");
        (await waiter).Should().Be("own");
    }

    [Fact]
    public async Task A_waiter_without_fail_safe_loads_again_when_the_late_generator_it_waits_for_ends_cancelled()
    {
        await WarmAsync();
        var shared = new GatedLoad(Cancelled());
        var soft = new CachePolicy { FailSafeEnabled = true, FailSafeMaxStaleAge = FailSafe.FailSafeMaxStaleAge, FailSafeCooldown = FailSafe.FailSafeCooldown, FailSafeTimeout = SoftTimeout };
        var first = _cache.GetOrAddAsync<string>("k", shared.RunAsync, Life, soft, CancellationToken.None).AsTask();
        await _clock.WhenTimerScheduledAsync();
        var waiter = LoadAsync(new GatedLoad(value: "own", open: true).RunAsync, Ct);
        _clock.Advance(SoftTimeout);
        (await first).Should().Be("old");
        shared.Open();

        (await waiter).Should().Be("own");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_waiter_gets_the_cancellation_of_a_late_generator_that_the_disposed_cache_ended(bool batch)
    {
        await WarmAsync();
        var soft = new CachePolicy { FailSafeEnabled = true, FailSafeMaxStaleAge = FailSafe.FailSafeMaxStaleAge, FailSafeCooldown = FailSafe.FailSafeCooldown, FailSafeTimeout = SoftTimeout };
        var never = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = _cache.GetOrAddAsync<string>("k", never.Task.WaitAsync, Life, soft, CancellationToken.None).AsTask();
        await _clock.WhenTimerScheduledAsync();
        var own = new GatedLoad(value: "own", open: true);
        var requested = new List<string>();
        Task waiter = batch ? BatchAsync(["k"], requested, Ct) : LoadAsync(own.RunAsync, Ct);
        _clock.Advance(SoftTimeout);
        (await first).Should().Be("old");
        _cache.Dispose();

        await Throws<OperationCanceledException>(waiter);
        own.Runs.Should().Be(0);
        requested.Should().BeEmpty();
    }

    [Fact]
    public async Task A_batch_generates_the_keys_whose_joined_single_load_was_cancelled()
    {
        var shared = new GatedLoad(Cancelled());
        var first = LoadAsync(shared.RunAsync, CancellationToken.None);
        var requested = new List<string>();
        var batch = BatchAsync(["k", "other"], requested, Ct);
        shared.Open();

        (await batch).Select(p => p.Value).Should().Equal("v:k", "v:other");
        await Throws<OperationCanceledException>(first);
        requested.Should().Equal("other", "k");
    }

    [Fact]
    public async Task A_batch_generates_every_key_of_the_cancelled_batch_it_joined_as_one_try()
    {
        var gate = new GatedLoad(Cancelled());
        string[] keys = ["k", "k2", "k3", "k4"];
        var first = FailingBatchAsync(keys, gate);
        var requested = new List<string>();
        var batch = BatchAsync(keys, requested, Ct);
        gate.Open();

        (await batch).Select(p => p.Value).Should().Equal("v:k", "v:k2", "v:k3", "v:k4");
        await Throws<OperationCanceledException>(first);
        requested.Should().Equal(keys);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_failure_or_a_timeout_of_a_joined_load_reaches_the_batch(bool timeout)
    {
        var shared = new GatedLoad(timeout ? new TaskCanceledException("timed out", new TimeoutException()) : new InvalidOperationException("down"));
        var first = LoadAsync(shared.RunAsync, CancellationToken.None);
        var requested = new List<string>();
        var batch = BatchAsync(["k", "other"], requested, Ct);
        shared.Open();

        var failure = await Record.ExceptionAsync(() => batch);
        failure.Should().NotBeNull().And.BeSameAs(await Record.ExceptionAsync(() => first));
        requested.Should().Equal("other");
    }

    [Fact]
    public async Task A_batch_gets_the_cancellation_of_the_third_load_it_waited_for()
    {
        var hook = HookLoads();
        var shared = new GatedLoad(Cancelled());
        var fourth = new GatedLoad(value: "fourth", open: true);
        var starters = new List<Task> { LoadAsync(shared.RunAsync, CancellationToken.None) };
        var requested = new List<string>();
        var batch = BatchAsync(["k"], requested, Ct);

        for (var load = 2; load <= 3; load++)
        {
            var next = new GatedLoad(Cancelled());

            // A batch finds the key taken, then looks the load up to join it.
            var joined = hook.TakeOver(() => starters.Add(LoadAsync(next.RunAsync, CancellationToken.None)), matches: 2);
            shared.Open();
            await Task.WhenAny(joined, batch).WaitAsync(Ct);
            shared = next;
        }

        _ = hook.TakeOver(() => starters.Add(LoadAsync(fourth.RunAsync, CancellationToken.None)));
        shared.Open();

        await Throws<OperationCanceledException>(batch);
        starters.Should().HaveCount(3);
        foreach (var starter in starters)
        {
            await Throws<OperationCanceledException>(starter);
        }

        requested.Should().BeEmpty();
    }

    [Fact]
    public async Task Single_key_callers_that_waited_for_a_cancelled_batch_share_one_more_run()
    {
        var gate = new GatedLoad(Cancelled());
        var first = FailingBatchAsync(["k", "other"], gate);
        var own = new GatedLoad(value: "own", open: true);
        var waiters = Enumerable.Range(0, 20).Select(_ => LoadAsync(own.RunAsync, Ct)).ToArray();
        gate.Open();

        (await Task.WhenAll(waiters)).Should().AllBe("own");
        await Throws<OperationCanceledException>(first);
        own.Runs.Should().Be(1);
    }

    protected override Task<string?> LoadAsync(Func<CancellationToken, Task<string?>> generator, CancellationToken token) =>
        _cache.GetOrAddAsync("k", generator, Life, policy: null, token).AsTask();

    private protected override RunTableHook HookLoads()
    {
        var hook = new RunTableHook();
        typeof(MultilayerCache).GetField("_generations", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(_cache, new InFlight<InFlightKey, object?>(hook.Comparer<InFlightKey>()));
        return hook;
    }

    private static KeyValuePair<CacheKey, string>[] Entries(string[] keys) =>
        Array.ConvertAll(keys, k => new KeyValuePair<CacheKey, string>(k, k));

    private async Task WarmAsync()
    {
        await _cache.SetAsync("k", "old", Life, FailSafe, Ct);
        _clock.Advance(Life + TimeSpan.FromSeconds(1));
    }

    private Task<KeyValuePair<string, string?>[]> FailingBatchAsync(string[] keys, GatedLoad gate) =>
        _cache.GetOrAddAsync<string, string>(
            Entries(keys),
            async (_, token) =>
            {
                await gate.RunAsync(token);
                return [];
            },
            policy: null,
            CancellationToken.None).AsTask();

    private Task<KeyValuePair<string, string?>[]> BatchAsync(string[] keys, List<string> requested, CancellationToken token) =>
        _cache.GetOrAddAsync<string, string>(
            Entries(keys),
            (states, _) =>
            {
                requested.AddRange(states);
                return Task.FromResult(Array.ConvertAll(states, s => new KeyValuePair<string, string?>(s, "v:" + s)));
            },
            policy: null,
            token).AsTask();
}
