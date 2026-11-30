using Microsoft.Extensions.Caching.Memory;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary>An observed entry that a lookup got back after it was replaced, or from a store that expires nothing, is refused once its bound has passed: the layered cache tests the entry itself and does not trust the store.</summary>
public class ObservedEntryReplacementTests
{
    private static readonly TimeSpan Fresh = TimeSpan.FromSeconds(60);
    private static readonly TimeSpan Window = TimeSpan.FromSeconds(120);
    private static readonly TimeSpan Far = TimeSpan.FromHours(2);
    private static readonly CachePolicy Local = new() { LocalExpiration = TimeSpan.FromHours(1) };
    private static readonly CachePolicy Locked = new() { LocalExpiration = TimeSpan.FromHours(1), Lock = new LockProfile { DistributedLockEnabled = true } };

    public enum Lookup
    {
        Key,
        Span,
        Entry,
        Batch,
        TimeToLive,
    }

    public enum Call
    {
        Get,
        Entry,
        Batch,
        Entries,
        GetOrAddBeforeTheKey,
        GetOrAddUnderTheKey,
        GetOrAddBatch,
        Contains,
        TimeToLive,
        ExpireTime,
        TryAdd,
    }

    public enum NoTier
    {
        Snapshot,
        Fill,
        Change,
    }

    public enum Latching
    {
        Fill,
        Change,
    }

    public enum Held
    {
        Observed,
        Plain,
        Nothing,
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(Lookup.Key, 10_000, 5_000, 1_000)]
    [InlineData(Lookup.Key, 1, 1_000, 1_000)]
    [InlineData(Lookup.Key, 0, 5_000, 60_000)]
    [InlineData(Lookup.Span, 10_000, 5_000, 1_000)]
    [InlineData(Lookup.Span, 1, 1_000, 1_000)]
    [InlineData(Lookup.Span, 0, 5_000, 60_000)]
    [InlineData(Lookup.Entry, 10_000, 5_000, 1_000)]
    [InlineData(Lookup.Entry, 1, 1_000, 1_000)]
    [InlineData(Lookup.Entry, 0, 5_000, 60_000)]
    [InlineData(Lookup.Batch, 10_000, 5_000, 1_000)]
    [InlineData(Lookup.Batch, 1, 1_000, 1_000)]
    [InlineData(Lookup.Batch, 0, 5_000, 60_000)]
    [InlineData(Lookup.TimeToLive, 10_000, 5_000, 1_000)]
    [InlineData(Lookup.TimeToLive, 1, 1_000, 1_000)]
    [InlineData(Lookup.TimeToLive, 0, 5_000, 60_000)]
    public async Task A_replaced_observed_entry_is_not_returned_after_FreshUntil(Lookup lookup, int utcBackMs, int advanceMs, int utcLeftMs)
    {
        // The span form reads the store by span only when it is a MemoryCache itself, so that row has no eviction log.
        using var harness = new ObservedHarness(clock => lookup == Lookup.Span ? new OpenMemoryCacheFactory(clock) : new LoggedMemoryCacheFactory(clock));
        await harness.AdoptAsync(harness.Observed("A", TimeSpan.FromSeconds(1), Window, TimeSpan.FromMilliseconds(utcLeftMs)), Local);
        harness.Time.StepUtc(TimeSpan.FromMilliseconds(-utcBackMs));
        harness.Time.Advance(TimeSpan.FromMilliseconds(advanceMs));

        harness.Clock.Hold();
        var read = Task.Run(() => ReadAsync(harness.Cache, lookup), Ct);
        await Task.WhenAny(harness.Clock.Entered, read);
        harness.Clock.Entered.IsCompleted.Should().BeTrue("the bound is a token whose check reads the clock inside the lookup");
        harness.Store.Set(ObservedHarness.Key, new CacheEntryFactory().Create("B", harness.Clock.GetUtcNow() + Far));
        var before = harness.Tier.Total;
        harness.Clock.Let();
        var answer = await read;

        switch (lookup)
        {
            case Lookup.Key or Lookup.Entry:
                answer.Should().Be("B");
                harness.Tier.Total.Should().Be(before, "the second look finds B and sends nothing");
                break;
            case Lookup.Span:
                answer.Should().NotBe("A");
                break;
            default:
                answer.Should().BeNull();
                harness.Tier.Total.Should().Be(before + 1, "a batch read and the TTL look once, and go on to the inner tier");
                break;
        }

        var after = harness.Tier.Total;
        (await harness.Cache.GetAsync<string>(ObservedHarness.Key, Local, Ct)).Should().Be("B");
        harness.Tier.Total.Should().Be(after);
        if (lookup != Lookup.Span)
        {
            var memory = (LoggedMemoryCacheFactory)harness.Memory!;
            await memory.Changes.WaitUntil(() => memory.Evictions.Count >= 1).WaitAsync(TimeSpan.FromSeconds(30), Ct);
            memory.Evictions.Where(e => Text(e.Value) == "A").Should().ContainSingle().Which.Reason.Should().Be(EvictionReason.Replaced);
            memory.Evictions.Where(e => Text(e.Value) == "B").Should().BeEmpty();
        }
    }

    [Theory]
    [InlineData(Call.Get, true)]
    [InlineData(Call.Get, false)]
    [InlineData(Call.Entry, true)]
    [InlineData(Call.Entry, false)]
    [InlineData(Call.Batch, true)]
    [InlineData(Call.Batch, false)]
    [InlineData(Call.Entries, true)]
    [InlineData(Call.Entries, false)]
    [InlineData(Call.GetOrAddBeforeTheKey, true)]
    [InlineData(Call.GetOrAddBeforeTheKey, false)]
    [InlineData(Call.GetOrAddUnderTheKey, true)]
    [InlineData(Call.GetOrAddUnderTheKey, false)]
    [InlineData(Call.GetOrAddBatch, true)]
    [InlineData(Call.GetOrAddBatch, false)]
    [InlineData(Call.Contains, true)]
    [InlineData(Call.Contains, false)]
    [InlineData(Call.TimeToLive, true)]
    [InlineData(Call.TimeToLive, false)]
    [InlineData(Call.ExpireTime, true)]
    [InlineData(Call.ExpireTime, false)]
    [InlineData(Call.TryAdd, true)]
    [InlineData(Call.TryAdd, false)]
    public async Task Every_local_hit_site_refuses_a_post_bound_entry_whatever_the_store_does(Call call, bool beforeTheBound)
    {
        var plain = new PlainMemoryCacheFactory();
        using var harness = new ObservedHarness(_ => plain);
        plain.Store.Put(ObservedHarness.Key, harness.Observed("A", Fresh, Window, Far));
        harness.Time.Advance(beforeTheBound ? Fresh - TimeSpan.FromSeconds(1) : Fresh + TimeSpan.FromSeconds(1));
        if (call == Call.GetOrAddUnderTheKey)
        {
            plain.Store.HideFor(1);
        }

        var before = harness.Tier.Total;
        var fromTheEntry = await AnswersFromTheEntryAsync(harness.Cache, call);

        fromTheEntry.Should().Be(beforeTheBound);
        if (beforeTheBound)
        {
            if (call != Call.GetOrAddUnderTheKey)
            {
                harness.Tier.Total.Should().Be(before, "1 second before FreshUntil the call answers from the entry");
            }
        }
        else
        {
            harness.Tier.Total.Should().BeGreaterThan(before, "after FreshUntil the call goes on to the inner tier");
            plain.Store.Removed.Should().BeEmpty();
        }
    }

    [Theory]
    [InlineData(NoTier.Snapshot, true)]
    [InlineData(NoTier.Snapshot, false)]
    [InlineData(NoTier.Fill, true)]
    [InlineData(NoTier.Fill, false)]
    [InlineData(NoTier.Change, true)]
    [InlineData(NoTier.Change, false)]
    public async Task A_cache_with_no_shared_tier_refuses_a_post_bound_entry_too(NoTier call, bool beforeTheBound)
    {
        var plain = new PlainMemoryCacheFactory();
        using var harness = new ObservedHarness(_ => plain, shared: false);
        plain.Store.Put(ObservedHarness.Key, harness.Observed("A", Fresh, Window, Far));
        harness.Time.Advance(beforeTheBound ? Fresh - TimeSpan.FromSeconds(1) : Fresh + TimeSpan.FromSeconds(1));
        var lifetime = TimeSpan.FromMinutes(5);

        switch (call)
        {
            case NoTier.Snapshot:
                var snapshot = await harness.Cache.ReadSnapshotAsync<string>(ObservedHarness.Key, Local, Ct);
                snapshot.Outcome.Should().Be(beforeTheBound ? SnapshotOutcome.Found : SnapshotOutcome.Absent);
                return;
            case NoTier.Fill:
                var fill = await harness.Cache.TryFillAsync<string>(ObservedHarness.Key, "F", lifetime, Local, Ct);
                fill.Outcome.Should().Be(beforeTheBound ? FillOutcome.Existed : FillOutcome.Added);
                break;
            default:
                var change = await harness.Cache.SetIfChangedAsync<string>(ObservedHarness.Key, "A", EqualityComparer<string>.Default, lifetime, Local, Ct);
                (change.Outcome == ChangeOutcome.Unchanged).Should().Be(beforeTheBound);
                break;
        }

        plain.Store.TryGetValue(ObservedHarness.Key, out var held).Should().BeTrue();
        if (!beforeTheBound)
        {
            held.Should().NotBeAssignableTo<ObservedEntry>("the store holds the value of the fill or of the change");
            ((ICacheEntry)held!).Value.Should().Be(call == NoTier.Fill ? "F" : "A");
        }
    }

    [Theory]
    [InlineData(Latching.Fill, Held.Observed, true)]
    [InlineData(Latching.Change, Held.Observed, true)]
    [InlineData(Latching.Fill, Held.Plain, false)]
    [InlineData(Latching.Change, Held.Plain, false)]
    [InlineData(Latching.Fill, Held.Nothing, false)]
    public async Task A_cache_with_no_shared_tier_latches_when_it_answers_from_an_observed_entry(Latching call, Held held, bool latches)
    {
        var plain = new PlainMemoryCacheFactory();
        using var harness = new ObservedHarness(_ => plain, shared: false);
        var expiration = harness.Clock.GetUtcNow() + Far;
        if (held == Held.Observed)
        {
            plain.Store.Put(ObservedHarness.Key, harness.Observed("A", Fresh, Window, Far));
        }
        else if (held == Held.Plain)
        {
            plain.Store.Put(ObservedHarness.Key, new CacheEntryFactory().Create("A", expiration));
        }

        harness.Time.Advance(Fresh - TimeSpan.FromSeconds(1));
        FrameTiers.MayHaveMet(harness.Cache).Should().BeFalse();

        var lifetime = TimeSpan.FromMinutes(5);
        if (call == Latching.Fill)
        {
            await harness.Cache.TryFillAsync<string>(ObservedHarness.Key, "F", lifetime, Local, Ct);
        }
        else
        {
            await harness.Cache.SetIfChangedAsync<string>(ObservedHarness.Key, "A", EqualityComparer<string>.Default, lifetime, Local, Ct);
        }

        FrameTiers.MayHaveMet(harness.Cache).Should().Be(latches);
        InnerTier.For(harness.Cache).MayHaveMetWindowedFrame.Should().Be(latches);

        plain.Store.Remove(ObservedHarness.Key);
        FrameTiers.MayHaveMet(harness.Cache).Should().Be(latches, "the latch never goes back");
    }

    [Fact]
    public async Task A_presence_test_leaves_a_newer_entry_alone()
    {
        using var harness = new ObservedHarness(clock => new OpenMemoryCacheFactory(clock));
        await harness.AdoptAsync(harness.Observed("A", TimeSpan.FromSeconds(1), Window, Far), Local);
        harness.Time.Advance(TimeSpan.FromSeconds(5));
        var armed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        harness.Tier.OnCall = member =>
        {
            if (member == nameof(ICache.TryFillAsync))
            {
                harness.Clock.Hold();
                armed.TrySetResult();
            }
        };

        // The inner fill fails, so the generated value is kept unless the key has an entry.
        var fill = Task.Run(async () => await harness.Cache.TryFillAsync<string>(ObservedHarness.Key, "G", TimeSpan.FromMinutes(5), Local, Ct), Ct);
        try
        {
            // The hold is armed on the fill's thread, which replaces the task Entered answers: read it only after.
            await Task.WhenAny(armed.Task, fill);
            await Task.WhenAny(harness.Clock.Entered, fill);
            harness.Clock.Entered.IsCompleted.Should().BeTrue("the bound is a token whose check reads the clock inside the presence lookup");
            harness.Store.Set(ObservedHarness.Key, new CacheEntryFactory().Create("B", harness.Clock.GetUtcNow() + Far));
        }
        finally
        {
            // A failed assert must not leave a later reader held.
            harness.Clock.Let();
        }

        await fill;

        var before = harness.Tier.Total;
        (await harness.Cache.GetAsync<string>(ObservedHarness.Key, Local, Ct)).Should().Be("B");
        harness.Tier.Total.Should().Be(before);
    }

    [Fact]
    public async Task A_plain_hit_reads_no_timestamp_and_an_observed_hit_reads_two()
    {
        using var harness = new ObservedHarness();
        await harness.Cache.SetAsync(ObservedHarness.Key, "plain", Local, Ct);
        harness.Clock.ResetCalls();

        (await harness.Cache.GetAsync<string>(ObservedHarness.Key, Local, Ct)).Should().Be("plain");
        SpanReads.Read<string>(harness.Cache, ObservedHarness.Key, Ct).Should().Be("plain");
        harness.Clock.Calls.Should().Be(0, "a plain hit reads no timestamp, by key and by span");

        using var held = new ObservedHarness();
        await held.AdoptAsync(held.Observed("A", Fresh, Window, Far), Local);
        held.Clock.ResetCalls();
        (await held.Cache.GetAsync<string>(ObservedHarness.Key, Local, Ct)).Should().Be("A");
        held.Clock.Calls.Should().BeInRange(1, 2, "an observed hit reads the clock for its bound, and at most once more for the token");

        using var hashes = new ObservedHarness();
        using var hash = InMemoryMultilayer.HashCache(clock: hashes.Clock);
        await hash.SetAsync<string>(ObservedHarness.Key, new Dictionary<string, string?> { ["f"] = "v" }, Local, Ct);
        hashes.Clock.ResetCalls();
        (await hash.GetItemAsync<string>(ObservedHarness.Key, "f", Local, Ct)).Should().Be("v");
        hashes.Clock.Calls.Should().Be(0, "a local hit of the hash cache reads no timestamp either");
    }

    private static string? Text(object? entry) => (entry as ICacheEntry)?.Value as string;

    private static async Task<object?> ReadAsync(MultilayerCache cache, Lookup lookup) => lookup switch
    {
        Lookup.Key => await cache.GetAsync<string>(ObservedHarness.Key, Local, Ct),
        Lookup.Span => SpanReads.Read<string>(cache, ObservedHarness.Key, Ct),
        Lookup.Entry => (await cache.GetCacheEntryAsync<string>(ObservedHarness.Key, Local, Ct)).Value,
        Lookup.Batch => (await cache.GetAsync<string>([new CacheKey(ObservedHarness.Key)], Local, Ct))[0].Value,
        _ => await cache.TimeToLiveAsync<string>(ObservedHarness.Key, Ct),
    };

    /// <summary>Whether the call's answer came out of the entry that the store holds: the entry's value, its presence or its expiration.</summary>
    private static async Task<bool> AnswersFromTheEntryAsync(MultilayerCache cache, Call call)
    {
        CacheKey key = ObservedHarness.Key;
        switch (call)
        {
            case Call.Get:
                return await cache.GetAsync<string>(key, Local, Ct) == "A";
            case Call.Entry:
                return await cache.GetCacheEntryAsync<string>(key, Local, Ct) is { Found: true, Value: "A" };
            case Call.Batch:
                return (await cache.GetAsync<string>([key], Local, Ct))[0].Value == "A";
            case Call.Entries:
                return (await cache.GetCacheEntriesAsync<string>([key], Local, Ct))[0].Value is { Found: true, Value: "A" };
            case Call.GetOrAddBeforeTheKey:
                return await cache.GetOrAddAsync<string>(key, Generated, Local, Ct) == "A";
            case Call.GetOrAddUnderTheKey:
                return await cache.GetOrAddAsync<string>(key, Generated, Locked, Ct) == "A";
            case Call.GetOrAddBatch:
                var added = await cache.GetOrAddAsync<string, int>([new KeyValuePair<CacheKey, int>(key, 1)], GeneratedBatch, Local, Ct);
                return added[0].Value == "A";
            case Call.Contains:
                return await cache.ContainsAsync<string>(key, Ct);
            case Call.TimeToLive:
                return await cache.TimeToLiveAsync<string>(key, Ct) is not null;
            case Call.ExpireTime:
                return await cache.ExpireTimeAsync<string>(key, Ct) is not null;
            default:
                return !await cache.TryAddAsync<string>(key, "N", Local, Ct);
        }
    }

    private static Task<string?> Generated(CancellationToken token) => Task.FromResult<string?>("G");

    private static Task<KeyValuePair<int, string?>[]> GeneratedBatch(int[] states, CancellationToken token) =>
        Task.FromResult(states.Select(state => new KeyValuePair<int, string?>(state, "G")).ToArray());
}
