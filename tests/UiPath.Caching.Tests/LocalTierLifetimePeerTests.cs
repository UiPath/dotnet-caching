using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary><see cref="CachePolicy.LocalExpirationOnRead"/> on the copies a node keeps from a peer refresh, a stale-aware read and the hash cache.</summary>
public sealed class LocalTierLifetimePeerTests
{
    private const string Key = "k";

    private static readonly TimeSpan WriteCap = TimeSpan.FromMinutes(10);
    private static readonly TimeSpan ReadCap = TimeSpan.FromHours(6);
    private static readonly TimeSpan PastWriteCap = WriteCap + TimeSpan.FromMinutes(1);
    private static readonly TimeSpan EntryLife = TimeSpan.FromDays(1);
    private static readonly CachePolicy Read = new() { LocalExpiration = WriteCap, LocalExpirationOnRead = ReadCap };

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_copy_a_peer_refresh_reread_keeps_the_read_cap()
    {
        using var peers = new CachePeers(_clock);
        var (a, b) = (peers.Add("a", clock: _clock), peers.Add("b", clock: _clock));
        await a.Cache.SetAsync(Key, "old", EntryLife, Read, Ct);
        (await b.Cache.GetAsync<string>(Key, Read, Ct)).Should().Be("old");
        (await b.Cache.GetAsync<string>(Key, Read, Ct)).Should().Be("old", "a read marks the entry for a peer refresh");

        await a.Cache.SetAsync(Key, "new", EntryLife, Read, Ct);
        await b.Settled();
        var reads = b.Inner.SingleReads;
        _clock.Advance(PastWriteCap);

        (await b.Cache.GetAsync<string>(Key, Read, Ct)).Should().Be("new");
        b.Inner.SingleReads.Should().Be(reads, "the refreshed copy is a read copy, kept past the write cap");
    }

    [Fact]
    public async Task Stale_aware_reads_under_different_read_caps_do_not_share_one_inner_read()
    {
        using var peers = new CachePeers(_clock) { StaleCopies = true };
        var (a, b) = (peers.Add("a", clock: _clock), peers.Add("b", clock: _clock));
        var plain = StaleAware(readCap: null);
        await a.Cache.SetAsync(Key, "v", EntryLife, plain, Ct);
        var gate = new TaskCompletionSource();
        b.Inner.Hold = gate.Task;
        var before = b.Inner.SingleReads;

        var shortRead = b.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>("g"), plain, Ct).AsTask();
        var longRead = b.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>("g"), StaleAware(ReadCap), Ct).AsTask();
        gate.SetResult();

        (await Task.WhenAll(shortRead, longRead)).Should().Equal("v", "v");
        b.Inner.SingleReads.Should().Be(before + 2);
    }

    [Fact]
    public async Task A_hash_read_copy_keeps_the_read_cap()
    {
        using var cluster = new PeerCluster(_clock);
        var (a, b) = (cluster.Add("a", clock: _clock), cluster.Add("b", clock: _clock));
        await SeedAsync(a);
        (await b.Cache.GetAsync<string>(Key, Read, Ct)).Should().HaveCount(2);
        var reads = b.InnerReads;

        _clock.Advance(PastWriteCap);
        (await b.Cache.GetAsync<string>(Key, Read, Ct)).Should().HaveCount(2);
        b.InnerReads.Should().Be(reads, "the copy outlives the write cap");

        _clock.Advance(ReadCap - WriteCap);
        await b.Cache.GetAsync<string>(Key, Read, Ct);
        b.InnerReads.Should().Be(reads + 1, "past the read cap the inner tier is read again");
    }

    [Fact]
    public async Task A_hash_copy_a_peer_refresh_reread_keeps_the_read_cap()
    {
        using var cluster = new PeerCluster(_clock);
        var (a, b) = (cluster.Add("a", clock: _clock), cluster.Add("b", clock: _clock));
        await SeedAsync(a);
        (await b.Cache.GetAsync<string>(Key, Read, Ct)).Should().HaveCount(2);

        cluster.Redis.WriteQuietly(("z", "0"));
        (await a.Cache.SetAsync<string>(Key, Fields(("c", "3")), new HashCacheEntryOptions(SetOption: HashCacheSetOption.HashReplace), Read, Ct)).Should().BeTrue();
        await b.Settled();
        var reads = b.InnerReads;
        _clock.Advance(PastWriteCap);

        (await b.Cache.GetAsync<string>(Key, Read, Ct)).Should().HaveCount(4);
        b.InnerReads.Should().Be(reads, "the refreshed copy is a read copy, kept past the write cap");
    }

    [Fact]
    public async Task A_hash_get_or_add_that_lost_its_fill_keeps_the_stored_value_for_the_read_cap()
    {
        using var cluster = new PeerCluster(_clock);
        var b = cluster.Add("b", clock: _clock);

        await b.Cache.GetOrAddAsync<string>(Key, LosingGenerator(cluster), EntryLife, Read, Ct);

        await b.Settled();
        var reads = b.InnerReads;
        _clock.Advance(PastWriteCap);
        (await b.Cache.GetAsync<string>(Key, Read, Ct)).Should().ContainKey("a", "the node kept the value another node stored while it generated");
        b.InnerReads.Should().Be(reads, "the adopted value is a read copy, kept past the write cap");
    }

    private static CachePolicy StaleAware(TimeSpan? readCap) => new()
    {
        FailSafeEnabled = true,
        FailSafeDistributedEnabled = true,
        FailSafeMaxStaleAge = TimeSpan.FromHours(1),
        LocalExpiration = WriteCap,
        LocalExpirationOnRead = readCap,
    };

    private static Dictionary<string, string?> Fields(params (string Field, string Value)[] fields) =>
        fields.ToDictionary(f => f.Field, f => (string?)f.Value);

    /// <summary>A generator during which another writer stores the key with no event this node hears, so only the fill learns of it.</summary>
    private Func<CancellationToken, Task<IDictionary<string, string?>>> LosingGenerator(PeerCluster cluster) => _ =>
    {
        cluster.Redis.WriteUncounted(Key, Fields(("a", "1"), ("b", "2")), new HashCacheEntryOptions(ExpireTime: _clock.GetUtcNow() + EntryLife));
        return Task.FromResult<IDictionary<string, string?>>(Fields(("mine", "1")));
    };

    private async Task SeedAsync(PeerCluster.Node node) =>
        (await node.Cache.SetAsync<string>(Key, Fields(("a", "1"), ("b", "2")), new HashCacheEntryOptions(ExpireTime: _clock.GetUtcNow() + EntryLife), Read, Ct)).Should().BeTrue();
}
