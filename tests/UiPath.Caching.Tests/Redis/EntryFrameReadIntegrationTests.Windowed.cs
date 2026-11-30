using StackExchange.Redis;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Tests.Redis;

// Under a format with a window a value read sends no GET first, so a hit costs one round trip.
public sealed partial class EntryFrameReadIntegrationTests
{
    private static readonly CachePolicy WindowedPolicy = new() { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeDistributedMaxStaleAge = Window };

    public static TheoryData<Read, Scripts> WindowedValueReads => Cross([Read.Get, Read.BatchGet, Read.Probe], [Scripts.Off, Scripts.On]);

    [Theory]
    [MemberData(nameof(WindowedValueReads))]
    public async Task A_value_read_under_a_format_with_a_window_sends_the_anchored_read_alone(Read read, Scripts scripts)
    {
        var node = await NodeAsync(scripts, WithFrames);
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(1));
        node.ClearLog();

        var value = await WindowedValueReadAsync(node, read, key);

        value.Should().Be("A");
        var log = node.Log();
        if (scripts == Scripts.On)
        {
            log.Should().ContainSingle().Which.Should().Match(c => IsScript(c));
            return;
        }

        log.Should().Equal("MULTI", read == Read.BatchGet ? "MGET" : "GET", "PTTL", "EXEC");
    }

    [Theory]
    [MemberData(nameof(WindowedValueReads))]
    public async Task Under_a_format_with_a_window_a_value_read_whose_reply_waits_past_the_logical_end_is_a_miss(Read read, Scripts scripts)
    {
        var node = await NodeAsync(scripts, WithFrames);
        var (key, raw) = await KeyAsync(node);
        await StoreOneSecondLeftAsync(node, raw, "A", Bound.CutTtl);
        node.ClearLog();
        OnceAfterReply(node, () => _time.Advance(Hold));

        var value = await WindowedValueReadAsync(node, read, key);

        value.Should().Be(read == Read.Probe ? "generated" : null);
        node.Log()[0].Should().Match(c => c == "MULTI" || IsScript(c), "no plain read precedes the anchored one");
    }

    [Theory]
    [InlineData(Read.Get)]
    [InlineData(Read.Entry)]
    public async Task A_read_under_a_windowed_format_goes_to_the_master_when_reads_prefer_replicas(Read read)
    {
        var node = await NodeAsync(Scripts.Off, o =>
        {
            WithFrames(o);
            o.ReadFrom = RedisReadFrom.Replica;
        });
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(1));
        node.ClearLog();

        var value = read == Read.Get
            ? await node.Cache.GetAsync<string>(key, WindowedPolicy, Ct)
            : (await node.Cache.GetCacheEntryAsync<string>(key, WindowedPolicy, Ct)).Value;

        value.Should().Be("A");
        var log = node.RawLog();
        log.Select(c => c.Command).Should().Equal("MULTI", "GET", "PTTL", "EXEC");
        log.Skip(1).Should().OnlyContain(c => (c.Flags & CommandFlags.DemandMaster) == CommandFlags.DemandMaster, "MULTI takes no flags; its commands and EXEC demand the master");
    }

    [Theory]
    [InlineData(Read.Snapshot)]
    [InlineData(Read.Result)]
    public async Task A_snapshot_or_stamped_read_under_a_windowed_format_sends_the_anchored_read_alone_to_the_master(Read read)
    {
        var node = await NodeAsync(Scripts.Off, WithFrames);
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(1));
        node.ClearLog();

        var snapshot = read == Read.Snapshot
            ? await ((IMigrationCache)node.Redis).ReadSnapshotAsync<string>(key, WindowedPolicy, Ct)
            : (await ((IStampedTier)node.Redis).ReadStampedAsync<string>(key, WindowedPolicy, Ct)).Snapshot;

        snapshot.Outcome.Should().Be(SnapshotOutcome.Found);
        snapshot.Entry!.Value.Should().Be("A");
        var log = node.RawLog();
        log.Select(c => c.Command).Should().Equal("MULTI", "GET", "PTTL", "EXEC");
        log.Skip(1).Should().OnlyContain(c => (c.Flags & CommandFlags.DemandMaster) == CommandFlags.DemandMaster);
    }

    [Theory]
    [InlineData(Read.BatchGet)]
    [InlineData(Read.BatchEntry)]
    public async Task A_batch_read_under_a_windowed_format_sends_one_transaction_per_slot_group(Read read)
    {
        var node = await NodeAsync(Scripts.Off, WithFrames);
        var tag = Guid.NewGuid().ToString("N");
        var (a, aRaw) = await KeyAsync(node, tag);
        var (b, bRaw) = await KeyAsync(node, tag);
        var (c, cRaw) = await KeyAsync(node, tag);
        await StoreFrameAsync(node, aRaw, "A", TimeSpan.FromMinutes(1));
        await StoreFrameAsync(node, bRaw, "A", TimeSpan.FromMinutes(1));
        await StorePlainAsync(node, cRaw, "A", TimeSpan.FromMinutes(1));
        node.ClearLog();

        var found = read == Read.BatchGet
            ? (await node.Cache.GetAsync<string>([a, b, c], WindowedPolicy, Ct)).Count(p => p.Value == "A")
            : (await node.Cache.GetCacheEntriesAsync<string>([a, b, c], WindowedPolicy, Ct)).Count(p => p.Value.Value == "A");

        found.Should().Be(3, "two frames and a plain value");
        // The negotiation service's own raw commands run beside the read.
        node.Log().Where(static command => command != "ExecuteAsync").Should().Equal(["MULTI", "MGET", "PTTL", "PTTL", "PTTL", "EXEC"], "one slot group is one transaction of n + 3 commands, and no key is read alone");
    }

    private static void WithFrames(RedisCacheOptions options)
    {
        options.EntryMetadataEnabled = true;
        options.FormatNegotiation.Mode = FormatNegotiationMode.Force;
    }

    private static async Task<string?> WindowedValueReadAsync(Node node, Read read, CacheKey key) =>
        read switch
        {
            Read.Get => await node.Cache.GetAsync<string>(key, WindowedPolicy, Ct),
            Read.BatchGet => (await node.Cache.GetAsync<string>([key], WindowedPolicy, Ct))[0].Value,
            _ => await node.Cache.GetOrAddAsync<string>(key, _ => Task.FromResult<string?>("generated"), WindowedPolicy, Ct),
        };
}
