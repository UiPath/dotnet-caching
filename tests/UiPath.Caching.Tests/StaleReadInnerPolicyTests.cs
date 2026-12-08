using System.Reflection;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

#pragma warning disable CA1859 // the cache is typed as the interface on purpose, so each read binds as a caller's does

/// <summary>The layered cache reads its inner tier's single-key plain entries without the stale read option, and passes the caller's policy to every other inner call, the stale copy read included.</summary>
[Collection(AllocationCollection.Name)]
public class StaleReadInnerPolicyTests
{
    /// <summary>The fewest bytes a layered <c>GetAsync</c> that misses both tiers allocates over the fake inner tier. The same test measured the same bytes on net8.0 and net10.0 on the base without the option.</summary>
    /// <remarks>352 B on that base. 32 B less since the key of the shared read got smaller.</remarks>
    private const long PlainReadMissBytes = 320;

    /// <summary>The fewest bytes a layered <c>GetCacheEntryAsync</c> that misses both tiers allocates over the fake inner tier. The same test measured the same bytes on net8.0 and net10.0 on the base without the option.</summary>
    /// <remarks>352 B on that base, and 32 B less for the same reason.</remarks>
    private const long PlainEntryReadMissBytes = 320;

    private const int Rounds = 200;

    private const string PlainEntryRead = nameof(ICache.GetCacheEntryAsync);

    private static readonly string[] EntryReads = [nameof(ICache.GetCacheEntryAsync), nameof(IStaleCopyTier.GetCacheEntryOrStaleAsync)];

    private static readonly CachePolicy StaleReads = new()
    {
        FailSafeEnabled = true,
        FailSafeDistributedEnabled = true,
        FailSafeAllowStaleReads = true,
        FailSafeMaxStaleAge = TimeSpan.FromHours(1),
        LocalExpiration = TimeSpan.FromMinutes(10),
    };

    private static readonly PropertyInfo[] PolicyProperties = typeof(CachePolicy).GetProperties(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic);

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));

    public enum EntryCall
    {
        Get,
        GetEntry,
        GetOrAdd,
        GetOrAddState,
        GetOrAddWithExpiration,
        GetOrAddResult,
        ConditionalRefresh,
        PeerRefresh,
    }

    public enum OtherCall
    {
        BatchGet,
        BatchEntries,
        BatchPeerRefresh,
        GetOrAdd,
        SetOne,
        SetMany,
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(EntryCall.Get)]
    [InlineData(EntryCall.GetEntry)]
    [InlineData(EntryCall.GetOrAdd)]
    [InlineData(EntryCall.GetOrAddState)]
    [InlineData(EntryCall.GetOrAddWithExpiration)]
    [InlineData(EntryCall.GetOrAddResult)]
    [InlineData(EntryCall.ConditionalRefresh)]
    [InlineData(EntryCall.PeerRefresh)]
    public async Task The_inner_entry_reads_never_answer_an_expired_value_as_found(EntryCall call)
    {
        using var peers = new CachePeers(_clock) { StaleCopies = true };
        var a = peers.Add("a");
        var b = peers.Add("b");
        b.Inner.RecordsPolicies = true;
        CacheKey key = "k";
        if (call == EntryCall.PeerRefresh)
        {
            await a.Cache.SetAsync(key, "old", StaleReads, Ct);
            (await b.Cache.GetAsync<string>(key, StaleReads, Ct)).Should().Be("old");
            (await b.Cache.GetAsync<string>(key, StaleReads, Ct)).Should().Be("old", "a read marks the entry for a peer refresh");
            b.Inner.Policies.Clear();
            await a.Cache.SetAsync(key, "new", StaleReads, Ct);
            await b.Settled();
        }
        else
        {
            await RunAsync(b.Cache, call, key);
        }

        var reads = b.Inner.Policies.Where(p => EntryReads.Contains(p.Call)).ToList();
        reads.Should().NotBeEmpty();
        reads.Where(p => p.Call == PlainEntryRead).Select(p => p.Policy).Should().AllSatisfy(policy =>
        {
            policy!.FailSafeAllowStaleReads.Should().NotBe(true);
            DifferingFields(policy, StaleReads).Should().Equal(nameof(CachePolicy.FailSafeAllowStaleReads));
        });
        reads.Where(p => p.Call != PlainEntryRead).Select(p => p.Policy).Should().AllSatisfy(policy =>
            policy.Should().BeSameAs(StaleReads, "the stale copy read never answers an expired value as found, so it keeps the caller's policy"));
    }

    [Theory]
    [InlineData(OtherCall.BatchGet)]
    [InlineData(OtherCall.BatchEntries)]
    [InlineData(OtherCall.BatchPeerRefresh)]
    [InlineData(OtherCall.GetOrAdd)]
    [InlineData(OtherCall.SetOne)]
    [InlineData(OtherCall.SetMany)]
    public async Task An_inner_call_outside_the_two_entry_reads_gets_the_callers_policy(OtherCall call)
    {
        using var peers = new CachePeers(_clock) { StaleCopies = true, Fenced = false };
        var a = peers.Add("a");
        var b = peers.Add("b");
        b.Inner.RecordsPolicies = true;
        CacheKey[] keys = ["k1", "k2"];
        switch (call)
        {
            case OtherCall.BatchGet:
                await b.Cache.GetAsync<string>(keys, StaleReads, Ct);
                break;
            case OtherCall.BatchEntries:
                await b.Cache.GetCacheEntriesAsync<string>(keys, StaleReads, Ct);
                break;
            case OtherCall.BatchPeerRefresh:
                foreach (var key in keys)
                {
                    await a.Cache.SetAsync(key, "old", StaleReads, Ct);
                    (await b.Cache.GetAsync<string>(key, StaleReads, Ct)).Should().Be("old");
                    (await b.Cache.GetAsync<string>(key, StaleReads, Ct)).Should().Be("old", "a read marks the entry for a peer refresh");
                }

                b.Inner.Policies.Clear();
                var gate = new TaskCompletionSource();
                b.Cache.PeerRefreshHold = gate.Task;
                await a.Cache.SetAsync([KeyValuePair.Create<CacheKey, string?>(keys[0], "new"), KeyValuePair.Create<CacheKey, string?>(keys[1], "new")], StaleReads, Ct);
                gate.SetResult();
                await b.Settled();
                b.Inner.BatchReads.Should().Be(1, "the two keys are refreshed with one batched read");
                break;
            case OtherCall.GetOrAdd:
                (await b.Cache.GetOrAddAsync<string>(keys[0], _ => Task.FromResult<string?>("v"), StaleReads, Ct)).Should().Be("v");
                break;
            case OtherCall.SetOne:
                (await b.Cache.SetAsync(keys[0], "v", StaleReads, Ct)).Should().BeTrue();
                break;
            default:
                (await b.Cache.SetAsync([KeyValuePair.Create<CacheKey, string?>(keys[0], "v")], StaleReads, Ct)).Should().BeTrue();
                break;
        }

        var others = b.Inner.Policies.Where(p => !EntryReads.Contains(p.Call)).ToList();
        others.Should().NotBeEmpty();
        others.Should().AllSatisfy(p => p.Policy.Should().BeSameAs(StaleReads, "{0} keeps the caller's policy", p.Call));
    }

    [Fact]
    public void ForInnerRead_returns_the_same_instance_for_a_policy_without_the_option()
    {
        var plain = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true };
        var off = new CachePolicy { FailSafeEnabled = true, FailSafeAllowStaleReads = false };

        MultilayerCache.ForInnerRead(plain).Should().BeSameAs(plain);
        MultilayerCache.ForInnerRead(off).Should().BeSameAs(off);
    }

    [Fact]
    public void ForInnerRead_changes_no_other_field()
    {
        var full = FullPolicy();

        var inner = MultilayerCache.ForInnerRead(full);

        inner.FailSafeAllowStaleReads.Should().NotBe(true);
        DifferingFields(inner, full).Should().Equal(nameof(CachePolicy.FailSafeAllowStaleReads));
    }

    [Fact]
    public void ForInnerRead_answers_one_instance_per_policy()
    {
        var first = MultilayerCache.ForInnerRead(StaleReads);
        var other = new CachePolicy { FailSafeEnabled = true, FailSafeAllowStaleReads = true };

        MultilayerCache.ForInnerRead(StaleReads).Should().BeSameAs(first);
        MultilayerCache.ForInnerRead(other).Should().NotBeSameAs(first);
        MultilayerCache.ForInnerRead(other).Should().BeSameAs(MultilayerCache.ForInnerRead(other));
    }

    [Fact]
    public void The_ordinary_plain_read_allocates_what_it_did()
    {
        using var peers = new CachePeers(_clock) { StaleCopies = true };
        var node = peers.Add("a");
        ICache cache = node.Cache;
        var policy = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, LocalExpiration = TimeSpan.FromMinutes(10) };

        var measured = (FewestBytes(key => Complete(cache.GetAsync<string>(key, policy, Ct))), FewestBytes(key => Complete(cache.GetCacheEntryAsync<string>(key, policy, Ct))));
        measured.Should().Be((PlainReadMissBytes, PlainEntryReadMissBytes));
    }

    [Fact]
    public void A_read_under_a_new_policy_with_the_option_allocates_what_a_reused_policy_does()
    {
        using var peers = new CachePeers(_clock) { StaleCopies = true };
        var node = peers.Add("a");
        ICache cache = node.Cache;
        var fresh = Enumerable.Range(0, Rounds).Select(_ => NewStaleReads()).ToArray();
        var reused = NewStaleReads();

        var perCall = (FewestBytes((key, round) => Complete(cache.GetAsync<string>(key, fresh[round], Ct))), FewestBytes((key, _) => Complete(cache.GetAsync<string>(key, reused, Ct))));

        perCall.Item1.Should().Be(perCall.Item2, "a policy built for the call costs the read nothing more");
    }

    private static async Task RunAsync(ICache cache, EntryCall call, CacheKey key)
    {
        static Task<string?> Generate(CancellationToken token) => Task.FromResult<string?>("v");
        switch (call)
        {
            case EntryCall.Get:
                await cache.GetAsync<string>(key, StaleReads, Ct);
                break;
            case EntryCall.GetEntry:
                await cache.GetCacheEntryAsync<string>(key, StaleReads, Ct);
                break;
            case EntryCall.GetOrAdd:
                await cache.GetOrAddAsync<string>(key, Generate, StaleReads, Ct);
                break;
            case EntryCall.GetOrAddState:
                await cache.GetOrAddAsync<string, int>(key, 1, static (_, _) => Task.FromResult<string?>("v"), StaleReads, Ct);
                break;
            case EntryCall.GetOrAddWithExpiration:
                await cache.GetOrAddWithExpirationAsync<string>(key, static _ => Task.FromResult(new GeneratedValue<string>("v", DateTimeOffset.MaxValue)), StaleReads, Ct);
                break;
            case EntryCall.GetOrAddResult:
                await cache.GetOrAddResultAsync<string>(key, Generate, StaleReads, Ct);
                break;
            default:
                await ((IConditionalRefreshCache)cache).GetOrAddAsync<string, string>(key, "v", static (value, context, _) => Task.FromResult(context.Modified(value)), StaleReads, Ct);
                break;
        }
    }

    /// <summary>The names of the policy properties, the internal write serializer included, whose values differ; a nested profile is compared by its fields.</summary>
    private static List<string> DifferingFields(CachePolicy actual, CachePolicy expected) =>
        [.. PolicyProperties.Where(p => !Same(p.GetValue(actual), p.GetValue(expected))).Select(p => p.Name)];

    private static bool Same(object? actual, object? expected) => actual switch
    {
        null => expected is null,
        ICacheValueSerializer => ReferenceEquals(actual, expected),
        LockProfile or RehydrateOptions or SerializerPolicy => expected is not null && System.Text.Json.JsonSerializer.Serialize(actual, actual.GetType()) == System.Text.Json.JsonSerializer.Serialize(expected, expected.GetType()),
        _ => Equals(actual, expected),
    };

    /// <summary>A policy with every property set, the internal write serializer included.</summary>
    private static CachePolicy FullPolicy()
    {
        var policy = new CachePolicy { FailSafeAllowStaleReads = true };
        foreach (var property in PolicyProperties.Where(p => p.CanWrite && p.Name != nameof(CachePolicy.FailSafeAllowStaleReads)))
        {
            property.SetValue(policy, SampleOf(property.PropertyType));
        }

        return policy;
    }

    private static object? SampleOf(Type type)
    {
        var underlying = Nullable.GetUnderlyingType(type) ?? type;
        return underlying switch
        {
            _ when underlying == typeof(bool) => true,
            _ when underlying == typeof(TimeSpan) => TimeSpan.FromSeconds(7),
            _ when underlying == typeof(ICacheValueSerializer) => Substitute.For<ICacheValueSerializer>(),
            _ when underlying == typeof(LockProfile) => new LockProfile { DistributedLockEnabled = true, LocalSingleFlightTimeout = TimeSpan.FromSeconds(7) },
            _ when underlying == typeof(RehydrateOptions) => new RehydrateOptions { Threshold = 0.7 },
            _ => Activator.CreateInstance(underlying),
        };
    }

    private static T Complete<T>(ValueTask<T> pending) => pending.IsCompletedSuccessfully ? pending.Result : pending.AsTask().GetAwaiter().GetResult();

    private static CachePolicy NewStaleReads() => new()
    {
        FailSafeEnabled = true,
        FailSafeDistributedEnabled = true,
        FailSafeAllowStaleReads = true,
        FailSafeMaxStaleAge = TimeSpan.FromHours(1),
        LocalExpiration = TimeSpan.FromMinutes(10),
    };

    /// <summary>The fewest bytes one read of a key neither tier holds allocates, over two hundred keys.</summary>
    private static long FewestBytes(Action<CacheKey> read) => FewestBytes((key, _) => read(key));

    /// <summary>As <see cref="FewestBytes(Action{CacheKey})"/>, with the round passed to the read.</summary>
    private static long FewestBytes(Action<CacheKey, int> read)
    {
        var fewest = long.MaxValue;
        for (var round = 0; round < Rounds; round++)
        {
            CacheKey key = $"m:{round:D3}";
            var before = GC.GetAllocatedBytesForCurrentThread();
            read(key, round);
            fewest = Math.Min(fewest, GC.GetAllocatedBytesForCurrentThread() - before);
        }

        return fewest;
    }
}
