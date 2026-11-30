using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary>Allocation limits for ordinary layered stores and generated misses.</summary>
[Collection(AllocationCollection.Name)]
public class GeneratedValueStoreAllocationTests
{
    // Measured by this test on the commit fail-safe branched from (4301cc87), on net8.0 and net10.0 alike, in this same harness. A field or an
    // awaiter added to a frame the ordinary run shares shows as 8 bytes or more; a frame added shows as a state machine. A change to the harness
    // moves both numbers: measure them again on a build without the change under test. Both include the 8 bytes of the local deadline an entry carries.
    // The inner tier answers a fill with a FillResult where a write answered a bool: the fake's boxed answer and its held task carry 56 bytes more, as a probe of the fake alone measured.
    private const long PlainBytes = 4072 + 56;
    private const long GeneratedBytes = 4200 + 56;

    // Includes the fake tier and the layered store up to the pending inner reply.
    private const long StoreWriteBytes = 1432;

    // Includes keeping the replacement and preparing its pending announcement after the inner reply.
    private const long ChangeAnnouncementBytes = 2736;

    private static readonly Task<string?> Plain = Task.FromResult<string?>("v");
    private static readonly Task<GeneratedValue<string>> Generated = Task.FromResult(new GeneratedValue<string>("v"));

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task An_unframed_store_adds_no_async_wrapper_to_the_inner_write()
    {
        using var peers = new CachePeers { AutoDeliver = false };
        var node = peers.Add("a");
        var written = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        node.Inner.MigrationGate = written.Task;
        var expiration = DateTimeOffset.UnixEpoch.AddMinutes(5);
        var pending = new List<Task<StoreOutcome>>();
        var bytes = long.MaxValue;
        var token = Ct;

        for (var round = 0; round < 100; round++)
        {
            CacheKey key = $"write:{round:D3}";
            var before = GC.GetAllocatedBytesForCurrentThread();
            var write = node.Cache.WriteAsync(key, "v", expiration, null, token);
            // Convert to a task outside the measurement, since the caller only needs to await the ValueTask.
            bytes = Math.Min(bytes, GC.GetAllocatedBytesForCurrentThread() - before);
            write.IsCompleted.Should().BeFalse();
            pending.Add(write.AsTask());
        }

        written.SetResult();
        (await Task.WhenAll(pending)).Should().OnlyContain(outcome => outcome == StoreOutcome.Committed);
        bytes.Should().BeLessThanOrEqualTo(StoreWriteBytes);
    }

    [Fact]
    public async Task An_unframed_compare_and_set_adds_no_async_wrapper_to_the_announcement()
    {
        using var peers = new CachePeers { AutoDeliver = false };
        var node = peers.Add("a");
        var expiration = DateTimeOffset.UnixEpoch.AddMinutes(5);
        var token = Ct;
        var bytes = await Task.Run(MeasureAsync, token);

        bytes.Should().BeLessThanOrEqualTo(ChangeAnnouncementBytes);

        async Task<long> MeasureAsync()
        {
            var minimum = long.MaxValue;
            for (var round = 0; round < 100; round++)
            {
                var changed = new TaskCompletionSource<ChangeResult<string>>();
                var published = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                node.Inner.ChangeGate = changed.Task;
                node.PublishGate = published.Task;
                CacheKey key = $"change:{round:D3}";
                var write = node.Cache.SetIfChangedAsync(key, "v", StringComparer.Ordinal, expiration, null, token);
                write.IsCompleted.Should().BeFalse();

                // Resume the inner reply inline, stopping at the pending announcement.
                var before = GC.GetAllocatedBytesForCurrentThread();
                changed.SetResult(new(ChangeOutcome.Replaced, "v"));
                minimum = Math.Min(minimum, GC.GetAllocatedBytesForCurrentThread() - before);
                node.Published.Should().HaveCount(round + 1);
                published.SetResult(true);
                (await write).Outcome.Should().Be(ChangeOutcome.Replaced);
            }

            return minimum;
        }
    }

    [Fact]
    public async Task A_miss_that_waits_for_its_inner_write_allocates_no_more_than_before_fail_safe()
    {
        using var peers = new CachePeers();
        var node = peers.Add("a");
        var policy = new CachePolicy();
        var written = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        node.Inner.AfterWrite = written.Task;
        var pending = new List<Task>();
        var plain = long.MaxValue;
        var generated = long.MaxValue;

        // Each call misses, generates and stops at its inner write: what it allocated by then includes one state machine per frame that waits.
        for (var round = 0; round < 200; round++)
        {
            CacheKey plainKey = $"p:{round:D3}";
            CacheKey generatedKey = $"g:{round:D3}";
            var before = GC.GetAllocatedBytesForCurrentThread();
            var first = node.Cache.GetOrAddAsync(plainKey, static _ => Plain, policy, Ct);
            var between = GC.GetAllocatedBytesForCurrentThread();
            var second = node.Cache.GetOrAddWithExpirationAsync(generatedKey, static _ => Generated, policy, Ct);
            var after = GC.GetAllocatedBytesForCurrentThread();
            first.IsCompleted.Should().BeFalse();
            second.IsCompleted.Should().BeFalse();
            pending.Add(first.AsTask());
            pending.Add(second.AsTask());
            plain = Math.Min(plain, between - before);
            generated = Math.Min(generated, after - between);
        }

        written.SetResult();
        await Task.WhenAll(pending);

        plain.Should().BeLessThanOrEqualTo(PlainBytes, "a plain generator's run");
        generated.Should().BeLessThanOrEqualTo(GeneratedBytes, "the run of a generator that names its expiration");
    }
}
