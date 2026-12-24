using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary>A local hit by key over a shared inner tier: answered by the first local read, with no options, deadline, kept-value lookup or bound state.</summary>
[Collection(AllocationCollection.Name)]
public sealed class KeyHitAllocationTests
{
    private static readonly CachePolicy FailSafe = new() { FailSafeEnabled = true };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_generated_hit_by_key_under_fail_safe_allocates_nothing_and_reads_no_tier_but_the_local(bool verbatim)
    {
        using var peers = new CachePeers();
        var node = peers.Add("a");
        var key = verbatim ? CacheKey.Verbatim("Tenant:7F3A") : new CacheKey("tenant:7f3a");
        var token = Ct;
        (await node.Cache.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromResult(new GeneratedValue<string>("v")), FailSafe, token)).Should().Be("v");
        (await node.Cache.GetOrAddWithExpirationAsync<string, string>(key, "state", Stateful, FailSafe, token)).Should().Be("v");
        var reads = node.Inner.SingleReads;

        AllocatedBy(() => Complete(node.Cache.GetOrAddWithExpirationAsync<string>(key, Generated, FailSafe, token))).Should().Be(0);
        AllocatedBy(() => Complete(node.Cache.GetOrAddWithExpirationAsync<string, string>(key, "state", Stateful, FailSafe, token))).Should().Be(0);

        node.Inner.SingleReads.Should().Be(reads);
    }

    [Fact]
    public async Task A_hit_by_a_verbatim_key_allocates_nothing_and_binds_no_state()
    {
        using var peers = new CachePeers();
        var node = peers.Add("a");
        var key = CacheKey.Verbatim("Tenant:7F3A");
        var token = Ct;
        (await node.Cache.GetOrAddAsync<string, string>(key, "state", Plain, FailSafe, token)).Should().Be("state");
        var reads = node.Inner.SingleReads;

        AllocatedBy(() => Complete(node.Cache.GetOrAddAsync<string, string>(key, "state", Plain, FailSafe, token))).Should().Be(0);
        AllocatedBy(() => Complete(node.Cache.GetAsync<string>(key, FailSafe, token))).Should().Be(0);

        node.Inner.SingleReads.Should().Be(reads);
    }

    private static Task<GeneratedValue<string>> Generated(CancellationToken token) => throw new InvalidOperationException("the generator ran on a hit");

    private static Task<GeneratedValue<string>> Stateful(string state, CancellationToken token) => throw new InvalidOperationException("the generator ran on a hit");

    private static Task<string?> Plain(string state, CancellationToken token) => Task.FromResult<string?>(state);

    private static T Complete<T>(ValueTask<T> pending) => pending.IsCompletedSuccessfully ? pending.Result : pending.AsTask().GetAwaiter().GetResult();

    /// <summary>The fewest bytes the current thread allocates across a thousand warm calls in any of ten rounds: a per-call allocation shows in every round, a one-off from tiered JIT in one.</summary>
    private static long AllocatedBy(Action read)
    {
        var fewest = long.MaxValue;
        for (var round = 0; round < 10 && fewest > 0; round++)
        {
            for (var i = 0; i < 1_000; i++)
            {
                read();
            }

            var before = GC.GetAllocatedBytesForCurrentThread();
            for (var i = 0; i < 1_000; i++)
            {
                read();
            }

            fewest = Math.Min(fewest, GC.GetAllocatedBytesForCurrentThread() - before);
        }

        return fewest;
    }
}
