using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary>What a pending write costs a cache that keeps no notes: a ticket held across an await is a field of the state machine, so a dispatcher that picks the noted body shows as 24 bytes or more on each of them.</summary>
[Collection(AllocationCollection.Name)]
public class ForegroundWriteAllocationTests
{
    private const string PlainBody = "Plain";
    private const string NotedBody = "Noted";

    // Each is the least over 100 calls of what the caller's thread allocates until the call returns pending, measured with the limit at zero on the commit before notes were kept (fd81b695), on net10.0 and net11.0 alike. They include the fake tier and the layered store.
    private const long SetBytes = 1832;
    private const long AnchoredSetBytes = 1544;
    // A background set then took 40 more for the promotion that moves its first store in place: the holder of that store's entry, and the field the holder takes in the queued work and in the detached write's state.
    private const long BackgroundSetBytes = 3112;

    private static readonly CachePolicy BackgroundPolicy = new() { LocalExpiration = TimeSpan.FromMinutes(10), LocalExpirationDisconnected = TimeSpan.FromSeconds(30), BackgroundDistributedWrite = true };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_pending_set_holds_no_ticket()
    {
        using var peers = new CachePeers { AutoDeliver = false };
        var node = peers.Add("a");
        var open = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        node.Inner.AfterWrite = open.Task;
        var token = Ct;

        var bytes = await PendingBytesAsync(key => node.Cache.SetAsync<string>(key, "v", (CachePolicy?)null, token), open, pending: true);

        bytes.Should().BeLessThanOrEqualTo(SetBytes);
    }

    [Fact]
    public async Task A_pending_anchored_set_holds_no_ticket()
    {
        using var peers = new CachePeers { AutoDeliver = false };
        var node = peers.Add("a");
        var open = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        node.Inner.TakesAnchor = true;
        node.Inner.AfterWrite = open.Task;
        var expiration = DateTimeOffset.UnixEpoch.AddMinutes(5);
        var token = Ct;

        var bytes = await PendingBytesAsync(key => node.Cache.SetAsync<string>(key, "v", expiration, null, token), open, pending: true);

        bytes.Should().BeLessThanOrEqualTo(AnchoredSetBytes);
    }

    [Fact]
    public async Task A_pending_removal_runs_the_body_that_holds_no_ticket_unless_the_cache_keeps_notes()
    {
        // The byte count of a removal changes with the process history, so the pin is the state machine each node runs.
        using var plain = new CachePeers { AutoDeliver = false };
        using var noted = new CachePeers(new ManualTimeProvider(DateTimeOffset.UnixEpoch)) { AutoDeliver = false, Replays = true };
        var plainNode = plain.Add("a");
        var notedNode = noted.Add("a", new InMemoryRedisCacheOptions { DisconnectedWriteReplayLimit = 3 });
        var open = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        plainNode.Inner.RemoveHold = open.Task;
        notedNode.Inner.RemoveHold = open.Task;
        var token = Ct;

        var (plainBody, notedBody) = await BodiesAsync(key => plainNode.Cache.RemoveAsync<string>(key, token), key => notedNode.Cache.RemoveAsync<string>(key, token), open);

        plainBody.Should().Contain(PlainBody);
        notedBody.Should().Contain(NotedBody);
    }

    [Fact]
    public async Task A_pending_seam_delete_runs_the_body_that_holds_no_ticket_unless_the_cache_keeps_notes()
    {
        // The byte count of a delete changes with the process history, so the pin is the state machine each node runs.
        using var plain = new CachePeers { AutoDeliver = false };
        using var noted = new CachePeers(new ManualTimeProvider(DateTimeOffset.UnixEpoch)) { AutoDeliver = false, Replays = true };
        var plainNode = plain.Add("a");
        var notedNode = noted.Add("a", new InMemoryRedisCacheOptions { DisconnectedWriteReplayLimit = 3 });
        var open = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        plainNode.Inner.MigrationGate = open.Task;
        notedNode.Inner.MigrationGate = open.Task;
        var token = Ct;

        var (plainBody, notedBody) = await BodiesAsync(key => plainNode.Cache.DeleteAsync<string>(key, token), key => notedNode.Cache.DeleteAsync<string>(key, token), open);

        plainBody.Should().Contain(PlainBody);
        notedBody.Should().Contain(NotedBody);
    }

    [Fact]
    public async Task A_background_set_holds_no_ticket()
    {
        using var peers = new CachePeers { AutoDeliver = false };
        var node = peers.Add("a");
        var open = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        node.Inner.AfterWrite = open.Task;
        var token = Ct;

        var bytes = await PendingBytesAsync(key => node.Cache.SetAsync<string>(key, "v", BackgroundPolicy, token), open, pending: false);

        bytes.Should().BeLessThanOrEqualTo(BackgroundSetBytes);
    }

    private static async Task<long> PendingBytesAsync<T>(Func<CacheKey, ValueTask<T>> start, TaskCompletionSource open, bool pending)
    {
        var keys = Enumerable.Range(0, 100).Select(round => (CacheKey)$"write:{round:D3}").ToArray();
        var calls = new List<Task<T>>();
        var bytes = long.MaxValue;
        foreach (var key in keys)
        {
            bytes = Math.Min(bytes, Measure(start, key, pending, calls));
        }

        open.SetResult();
        await Task.WhenAll(calls);
        return bytes;
    }

    private static async Task<(string Plain, string Noted)> BodiesAsync<T>(Func<CacheKey, ValueTask<T>> plain, Func<CacheKey, ValueTask<T>> noted, TaskCompletionSource open)
    {
        var plainCall = plain("body:plain").AsTask();
        var notedCall = noted("body:noted").AsTask();
        var bodies = (BodyOf(plainCall), BodyOf(notedCall));
        open.SetResult();
        await Task.WhenAll(plainCall, notedCall);
        return bodies;
    }

    // A pending async call is its own state machine box, so the type names the body that runs.
    private static string BodyOf(Task call) => call.GetType().GetGenericArguments() is [_, var machine] ? machine.Name : call.GetType().Name;

    private static long Measure<T>(Func<CacheKey, ValueTask<T>> start, CacheKey key, bool pending, List<Task<T>> calls)
    {
        var before = GC.GetAllocatedBytesForCurrentThread();
        var call = start(key);
        var bytes = GC.GetAllocatedBytesForCurrentThread() - before;
        call.IsCompleted.Should().Be(!pending);

        // Converted outside the measurement: the caller only needs to await the ValueTask.
        calls.Add(call.AsTask());
        return bytes;
    }
}
