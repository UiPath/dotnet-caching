using System.Net;
using StackExchange.Redis;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Tests.KeyMove;

public sealed class InstanceInventoryCacheTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Reuses_across_polls_but_refreshes_for_topology_generation_age_or_authorization()
    {
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var cache = new InstanceInventoryCache(time);
        var generation = new ServerGeneration("run", "replication");
        var layout = Layout(6379);
        var scans = 0;

        Task<InstanceInventory> Scan()
        {
            scans++;
            return Task.FromResult(new InstanceInventory(scans, 0, [], new Dictionary<int, long>(), []));
        }

        (await cache.ReadAsync(generation, layout, 1024, false, Scan, Ct)).Inventory.Movable.Should().Be(1);
        time.Advance(TimeSpan.FromMinutes(1));
        (await cache.ReadAsync(generation, layout, 1024, false, Scan, Ct)).Reused.Should().BeTrue();
        (await cache.ReadAsync(generation, layout, 1024, true, Scan, Ct)).Inventory.Movable.Should().Be(2);

        var next = generation with { ReplicationId = "new" };
        (await cache.ReadAsync(next, layout, 1024, false, Scan, Ct)).Inventory.Movable.Should().Be(3);
        layout = Layout(6380);
        (await cache.ReadAsync(next, layout, 1024, false, Scan, Ct)).Inventory.Movable.Should().Be(4);
        time.Advance(TimeSpan.FromMinutes(5));
        (await cache.ReadAsync(next, layout, 1024, false, Scan, Ct)).Inventory.Movable.Should().Be(5);
    }

    [Fact]
    public async Task A_stable_listing_budget_failure_does_not_repeat_every_poll()
    {
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var cache = new InstanceInventoryCache(time);
        var layout = Layout(6379);
        var generation = new ServerGeneration("run", "replication");
        var scans = 0;

        Task<InstanceInventory> Unreadable()
        {
            scans++;
            return Task.FromException<InstanceInventory>(new InstanceForeignSourceKeyListingLimitException(1024));
        }

        var poll = () => cache.ReadAsync(generation, layout, 1024, false, Unreadable, Ct);
        await poll.Should().ThrowAsync<InstanceForeignSourceKeyListingLimitException>();
        time.Advance(TimeSpan.FromMinutes(1));
        await poll.Should().ThrowAsync<InstanceForeignSourceKeyListingLimitException>();
        scans.Should().Be(1);

        time.Advance(TimeSpan.FromMinutes(4));
        await poll.Should().ThrowAsync<InstanceForeignSourceKeyListingLimitException>();
        scans.Should().Be(2);
    }

    [Fact]
    public async Task A_transient_failure_is_retried_on_the_next_poll_without_advancing_time()
    {
        var cache = new InstanceInventoryCache(new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        var layout = Layout(6379);
        var generation = new ServerGeneration("run", "replication");
        var failed = () => cache.ReadAsync(generation, layout, null, false, () => Task.FromException<InstanceInventory>(new TimeoutException()), Ct);
        await failed.Should().ThrowAsync<TimeoutException>();

        var recovered = await cache.ReadAsync(generation, layout, null, false, () => Task.FromResult(Inventory(1)), Ct);
        recovered.Reused.Should().BeFalse();
        recovered.Inventory.Movable.Should().Be(1);
    }

    [Fact]
    public async Task A_slow_inventory_is_reused_for_a_full_window_after_it_finishes()
    {
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var cache = new InstanceInventoryCache(time);
        var layout = Layout(6379);
        var generation = new ServerGeneration("run", "replication");
        var result = new TaskCompletionSource<InstanceInventory>(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = cache.ReadAsync(generation, layout, 1024, false, () => result.Task, Ct);
        time.Advance(TimeSpan.FromMinutes(6));
        result.SetResult(new InstanceInventory(0, 0, [], new Dictionary<int, long>(), []));
        await first;
        time.Advance(TimeSpan.FromMinutes(1));

        var next = await cache.ReadAsync(generation, layout, 1024, false, () => throw new InvalidOperationException("repeated"), Ct);

        next.Reused.Should().BeTrue();
    }

    [Fact]
    public async Task A_scan_that_finishes_after_its_waiter_cancels_still_expires_on_time()
    {
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var cache = new InstanceInventoryCache(time);
        var layout = Layout(6379);
        var generation = new ServerGeneration("run", "replication");
        var result = new TaskCompletionSource<InstanceInventory>();
        using var abandoned = new CancellationTokenSource();
        var wait = cache.ReadAsync(generation, layout, 1024, false, () => result.Task, abandoned.Token);
        await abandoned.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => wait);

        result.SetResult(Inventory(1));
        time.Advance(TimeSpan.FromMinutes(6));

        var next = await cache.ReadAsync(generation, layout, 1024, false, () => Task.FromResult(Inventory(2)), Ct);
        next.Inventory.Movable.Should().Be(2);
        next.Reused.Should().BeFalse();
    }

    [Fact]
    public async Task A_joined_waiter_with_a_live_token_retries_after_the_first_scan_is_cancelled()
    {
        var cache = new InstanceInventoryCache(new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        var layout = Layout(6379);
        var generation = new ServerGeneration("run", "replication");
        var firstScan = new TaskCompletionSource<InstanceInventory>();
        using var abandoned = new CancellationTokenSource();
        var first = cache.ReadAsync(generation, layout, 1024, false, () => firstScan.Task, abandoned.Token);
        var joined = cache.ReadAsync(generation, layout, 1024, false, () => Task.FromResult(Inventory(2)), Ct);

        joined.IsCompleted.Should().BeFalse();
        await abandoned.CancelAsync();
        firstScan.SetCanceled(abandoned.Token);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first);
        var result = await joined;
        result.Inventory.Movable.Should().Be(2);
        result.Reused.Should().BeFalse();
    }

    [Fact]
    public async Task A_different_foreign_listing_budget_is_a_different_cached_read()
    {
        var cache = new InstanceInventoryCache(new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        var layout = Layout(6379);
        var generation = new ServerGeneration("run", "replication");
        await cache.ReadAsync(generation, layout, 128, false, () => Task.FromResult(Inventory(1)), Ct);

        var result = await cache.ReadAsync(generation, layout, 64, false, () => Task.FromResult(Inventory(2)), Ct);
        result.Inventory.Movable.Should().Be(2);
        result.Reused.Should().BeFalse();
    }

    [Fact]
    public async Task A_primary_that_joined_without_slots_is_a_different_cached_read()
    {
        var cache = new InstanceInventoryCache(new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        var generation = new ServerGeneration("run", "replication");
        var owner = new MasterLayout(new DnsEndPoint("primary", 6379), [new SlotRange(0, HashSlot.Count - 1)], 0);
        await cache.ReadAsync(generation, new ClusterLayout([owner]), null, false, () => Task.FromResult(Inventory(1)), Ct);

        var joined = new ClusterLayout([owner, new MasterLayout(new DnsEndPoint("joined", 6379), [], 0)]);
        var result = await cache.ReadAsync(generation, joined, null, false, () => Task.FromResult(Inventory(2)), Ct);

        result.Inventory.Movable.Should().Be(2);
        result.Reused.Should().BeFalse();
    }

    private static InstanceInventory Inventory(long count) => new(count, 0, [], new Dictionary<int, long>(), []);

    private static ClusterLayout Layout(int port) =>
        new([new MasterLayout(new DnsEndPoint("primary", port), [new SlotRange(0, HashSlot.Count - 1)], 0)]);
}
