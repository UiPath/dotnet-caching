using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Primitives;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary>The local tier's side of the monotonic bounds of an observed value: the lookup that ends at the bound, the kept value that outlives it only as far as the bounds allow, and the plain entry that pays for none of it.</summary>
[Collection(AllocationCollection.Name)]
public class ObservedEntryLocalTests
{
    /// <summary>The allocated size of a plain entry on the base build: the header, its marks, the value, the expiration and the metadata.</summary>
    private const long PlainEntryBytes = 72;
    private const long WindowedEntryBytes = 96;

    private static readonly TimeSpan Fresh = TimeSpan.FromSeconds(60);
    private static readonly TimeSpan Window = TimeSpan.FromSeconds(120);
    private static readonly CachePolicy Local = new() { LocalExpiration = TimeSpan.FromHours(1) };
    private static readonly CachePolicy FailSafe = new() { LocalExpiration = TimeSpan.FromHours(1), FailSafeEnabled = true, FailSafeMaxStaleAge = TimeSpan.FromHours(2), FailSafeCooldown = TimeSpan.Zero };
    private static readonly CachePolicy TenSeconds = new() { LocalExpiration = TimeSpan.FromHours(1), FailSafeEnabled = true, FailSafeMaxStaleAge = TimeSpan.FromSeconds(10), FailSafeCooldown = TimeSpan.Zero };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task MemoryCache_asks_a_token_without_callbacks_on_an_ordinary_lookup()
    {
        using var memory = new MemoryCache(new MemoryCacheOptions());
        var token = new AskedToken();
        var left = new TaskCompletionSource<EvictionReason>(TaskCreationOptions.RunContinuationsAsynchronously);
        using (var entry = memory.CreateEntry("k"))
        {
            entry.Value = "A";
            entry.ExpirationTokens.Add(token);
            entry.RegisterPostEvictionCallback((_, _, reason, _) => left.TrySetResult(reason));
        }

        var asked = token.Asked;
        memory.TryGetValue("k", out _).Should().BeTrue();
        token.Asked.Should().Be(asked + 1);
        memory.TryGetValue("k", out _).Should().BeTrue();
        token.Asked.Should().Be(asked + 2);

        token.Changed = true;
        memory.TryGetValue("k", out _).Should().BeFalse();
        (await left.Task.WaitAsync(Ct)).Should().Be(EvictionReason.TokenExpired);
    }

    [Fact]
    public async Task MemoryCache_returns_a_replaced_entry_whose_token_has_changed()
    {
        using var memory = new MemoryCache(new MemoryCacheOptions());
        var token = new AskedToken();
        using (var entry = memory.CreateEntry("k"))
        {
            entry.Value = "A";
            entry.ExpirationTokens.Add(token);
        }

        token.Block();
        var reader = Task.Run(() => memory.TryGetValue("k", out var value) ? value : null, Ct);
        await token.Entered.WaitAsync(TimeSpan.FromSeconds(30), Ct);
        memory.Set("k", "B");
        token.Changed = true;
        token.Release();

        (await reader).Should().Be("A");
    }

    [Fact]
    public async Task A_plain_entry_gets_no_token_and_keeps_its_size()
    {
        var plain = new PlainMemoryCacheFactory();
        using var harness = new ObservedHarness(_ => plain);

        await harness.Cache.SetAsync(ObservedHarness.Key, "v", Local, Ct);

        plain.Store.TryGetValue(ObservedHarness.Key, out var stored).Should().BeTrue();
        ((ILocalEntry)stored!).Observed.Should().Be(default(ObservedBounds));
        plain.Store.TokensOf(ObservedHarness.Key).Should().Be(0);

        var factory = new CacheEntryFactory();
        var expiration = DateTimeOffset.UnixEpoch.AddDays(1);
        GC.KeepAlive(factory.Create("v", expiration));
        var before = GC.GetAllocatedBytesForCurrentThread();
        var entry = factory.Create("v", expiration);
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        GC.KeepAlive(entry);
        allocated.Should().Be(PlainEntryBytes);
    }

    [Fact]
    public void A_windowed_entry_allocates_its_pinned_size()
    {
#if DEBUG
        Assert.Skip("Allocation pins are measured in Release.");
#endif
        var expiration = DateTimeOffset.UnixEpoch.AddDays(1);
        var bounds = new ObservedBounds(1, 2);
        GC.KeepAlive(CacheEntryFactory.CreateObserved("v", expiration, bounds));
        var before = GC.GetAllocatedBytesForCurrentThread();
        var entry = CacheEntryFactory.CreateObserved("v", expiration, bounds);
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        GC.KeepAlive(entry);
        allocated.Should().Be(WindowedEntryBytes);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-10)]
    [InlineData(-3600)]
    public async Task An_observed_entry_misses_once_its_monotonic_freshness_ends(int utcStepSeconds)
    {
        using var harness = new ObservedHarness();
        await harness.AdoptAsync(harness.Observed("A", Fresh, Window), Local);
        harness.Time.StepUtc(TimeSpan.FromSeconds(utcStepSeconds));

        harness.Time.Advance(Fresh - TimeSpan.FromSeconds(1));
        var before = harness.Tier.Total;
        (await harness.Cache.GetAsync<string>(ObservedHarness.Key, Local, Ct)).Should().Be("A");
        harness.Tier.Total.Should().Be(before, "1 second before FreshUntil the lookup hits");

        harness.Time.Advance(TimeSpan.FromSeconds(1));
        (await harness.Cache.GetAsync<string>(ObservedHarness.Key, Local, Ct)).Should().BeNull();
        harness.Tier.Total.Should().Be(before + 1, "at FreshUntil the lookup misses and asks the inner tier");
    }

    [Fact]
    public async Task A_UTC_clock_set_forward_still_ends_an_observed_entry_early()
    {
        using var harness = new ObservedHarness();
        await harness.AdoptAsync(harness.Observed("A", Fresh, Window), Local);

        harness.Time.Advance(TimeSpan.FromSeconds(10));
        harness.Time.StepUtc(TimeSpan.FromHours(1));

        var before = harness.Tier.Total;
        (await harness.Cache.GetAsync<string>(ObservedHarness.Key, Local, Ct)).Should().BeNull();
        harness.Tier.Total.Should().Be(before + 1);
    }

    [Fact]
    public void NewEntry_of_an_observed_entry_keeps_its_bounds()
    {
        var observed = new ObservedBounds(100, 300);
        var entry = CacheEntryFactory.CreateObserved("A", DateTimeOffset.UnixEpoch.AddDays(1), observed);

        var rebuilt = entry.NewEntry(DateTimeOffset.UnixEpoch.AddDays(2));

        rebuilt.Should().BeAssignableTo<ILocalEntry>().Which.Observed.Should().Be(observed);
        rebuilt.Expiration.Should().Be(DateTimeOffset.UnixEpoch.AddDays(2));
    }

    [Theory]
    [InlineData(-1)]
    [InlineData(-3600 * 10_000_000L)]
    public async Task An_observed_entry_that_leaves_on_its_bound_keeps_its_stale_value(long utcStepTicks)
    {
        using var harness = new ObservedHarness(clock => new LoggedMemoryCacheFactory(clock));
        var memory = (LoggedMemoryCacheFactory)harness.Memory!;
        await harness.AdoptAsync(harness.Observed("A", Fresh, Window), FailSafe);

        harness.Time.Advance(Fresh);
        harness.Time.StepUtc(TimeSpan.FromTicks(utcStepTicks));

        var before = harness.Tier.Total;
        (await harness.Cache.GetAsync<string>(ObservedHarness.Key, FailSafe, Ct)).Should().BeNull();
        harness.Tier.Total.Should().Be(before + 1);
        await memory.Changes.WaitUntil(() => memory.Evictions.Count >= 1).WaitAsync(TimeSpan.FromSeconds(30), Ct);
        memory.Evictions[0].Reason.Should().Be(EvictionReason.TokenExpired);

        (await harness.Cache.GetOrAddAsync(ObservedHarness.Key, Throwing, Fresh, FailSafe, Ct)).Should().Be("A", "the bound is the entry's own end, and the kept value is charged as it is for an expiry");
    }

    [Fact]
    public async Task A_peer_change_at_the_bound_still_drops_the_kept_value()
    {
        var token = new TestChangeToken { ActiveChangeCallbacks = true };
        using var harness = new ObservedHarness(tokens: new TestChangeTokenFactory((_, _) => token));
        await harness.AdoptAsync(harness.Observed("A", Fresh, Window), FailSafe);

        harness.Time.Advance(Fresh);
        harness.Time.StepUtc(TimeSpan.FromHours(-1));
        token.HasChanged = true;
        token.InvokeCallbacks();

        (await harness.Cache.GetAsync<string>(ObservedHarness.Key, FailSafe, Ct)).Should().BeNull();

        var act = async () => await harness.Cache.GetOrAddAsync(ObservedHarness.Key, Throwing, Fresh, FailSafe, Ct);
        await act.Should().ThrowAsync<InvalidOperationException>("a peer's change is no expiry, whatever the bound did");
    }

    [Fact]
    public async Task A_kept_value_of_an_observed_entry_is_served_until_KeptUntil_and_not_after()
    {
        using var harness = new ObservedHarness();
        await harness.AdoptAsync(harness.Observed("A", Fresh, Window), FailSafe);
        harness.Time.StepUtc(TimeSpan.FromHours(-1));

        harness.Time.Advance(Fresh + TimeSpan.FromSeconds(1));
        (await harness.Cache.GetAsync<string>(ObservedHarness.Key, FailSafe, Ct)).Should().BeNull("a read is never served a stale value");

        harness.Time.Advance(Window - TimeSpan.FromSeconds(2));
        (await harness.Cache.GetOrAddAsync(ObservedHarness.Key, Throwing, Fresh, FailSafe, Ct)).Should().Be("A", "1 second before KeptUntil");
        (await harness.Cache.GetAsync<string>(ObservedHarness.Key, FailSafe, Ct)).Should().BeNull();

        harness.Time.Advance(TimeSpan.FromSeconds(1));
        var act = async () => await harness.Cache.GetOrAddAsync(ObservedHarness.Key, Throwing, Fresh, FailSafe, Ct);
        await act.Should().ThrowAsync<InvalidOperationException>("at KeptUntil");
    }

    [Theory]
    [InlineData(60)]
    [InlineData(-4)]
    public async Task A_callers_stale_age_counts_monotonic_time_since_FreshUntil(int freshSeconds)
    {
        using var harness = new ObservedHarness();
        var fresh = TimeSpan.FromSeconds(freshSeconds);
        await harness.AdoptAsync(harness.Observed("A", fresh, Window), TenSeconds);
        harness.Time.StepUtc(TimeSpan.FromHours(-1));

        harness.Time.Advance(fresh + TimeSpan.FromSeconds(9));
        (await harness.Cache.GetAsync<string>(ObservedHarness.Key, TenSeconds, Ct)).Should().BeNull();
        (await harness.Cache.GetOrAddAsync(ObservedHarness.Key, Throwing, Fresh, TenSeconds, Ct)).Should().Be("A", "9 seconds after FreshUntil");

        harness.Time.Advance(TimeSpan.FromSeconds(2));
        var act = async () => await harness.Cache.GetOrAddAsync(ObservedHarness.Key, Throwing, Fresh, TenSeconds, Ct);
        await act.Should().ThrowAsync<InvalidOperationException>("11 seconds after FreshUntil");
    }

    [Fact]
    public async Task A_kept_value_of_a_plain_entry_is_bounded_as_today()
    {
        using var harness = new ObservedHarness();
        var policy = new CachePolicy { LocalExpiration = Fresh, FailSafeEnabled = true, FailSafeMaxStaleAge = TimeSpan.FromSeconds(10), FailSafeCooldown = TimeSpan.Zero };
        await harness.Cache.SetAsync(ObservedHarness.Key, "v", policy, Ct);

        harness.Time.Advance(Fresh + TimeSpan.FromSeconds(9));
        (await harness.Cache.GetOrAddAsync(ObservedHarness.Key, Throwing, Fresh, policy, Ct)).Should().Be("v");

        harness.Time.Advance(TimeSpan.FromSeconds(2));
        var act = async () => await harness.Cache.GetOrAddAsync(ObservedHarness.Key, Throwing, Fresh, policy, Ct);
        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    private static Task<string?> Throwing(CancellationToken token) => throw new InvalidOperationException("The generator failed.");

    /// <summary>A token that counts how often it is asked and that can hold the next asker until the test lets it go.</summary>
    private sealed class AskedToken : IChangeToken
    {
        private readonly ManualResetEventSlim _release = new(true);
        private readonly TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _asked;
        private int _blocking;

        public int Asked => Volatile.Read(ref _asked);

        public bool Changed { get; set; }

        public Task Entered => _entered.Task;

        public bool ActiveChangeCallbacks => false;

        public bool HasChanged
        {
            get
            {
                Interlocked.Increment(ref _asked);
                if (Interlocked.CompareExchange(ref _blocking, 0, 1) == 1)
                {
                    _entered.TrySetResult();
                    _release.Wait(TestContext.Current.CancellationToken);
                }

                return Changed;
            }
        }

        public void Block()
        {
            _release.Reset();
            Volatile.Write(ref _blocking, 1);
        }

        public void Release() => _release.Set();

        public IDisposable RegisterChangeCallback(Action<object?> callback, object? state) => throw new NotSupportedException();
    }
}
