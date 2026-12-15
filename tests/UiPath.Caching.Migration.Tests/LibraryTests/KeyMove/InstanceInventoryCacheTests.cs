using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using ClusterLayout = UiPath.Caching.Migration.KeyMove.ClusterLayout;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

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

        (await cache.ReadAsync(generation, layout, 1024, new(false), _ => Scan(), Ct)).Inventory.Movable.Should().Be(1);
        time.Advance(TimeSpan.FromMinutes(1));
        (await cache.ReadAsync(generation, layout, 1024, new(false), _ => Scan(), Ct)).Reused.Should().BeTrue();
        (await cache.ReadAsync(generation, layout, 1024, new(true), _ => Scan(), Ct)).Inventory.Movable.Should().Be(2);

        var next = generation with { ReplicationId = "new" };
        (await cache.ReadAsync(next, layout, 1024, new(false), _ => Scan(), Ct)).Inventory.Movable.Should().Be(3);
        layout = Layout(6380);
        (await cache.ReadAsync(next, layout, 1024, new(false), _ => Scan(), Ct)).Inventory.Movable.Should().Be(4);
        time.Advance(TimeSpan.FromMinutes(5));
        (await cache.ReadAsync(next, layout, 1024, new(false), _ => Scan(), Ct)).Inventory.Movable.Should().Be(5);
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

        var poll = () => cache.ReadAsync(generation, layout, 1024, new(false), _ => Unreadable(), Ct);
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
        var failed = () => cache.ReadAsync(generation, layout, null, new(false), _ => Task.FromException<InstanceInventory>(new TimeoutException()), Ct);
        await failed.Should().ThrowAsync<TimeoutException>();

        var recovered = await cache.ReadAsync(generation, layout, null, new(false), _ => Task.FromResult(Inventory(1)), Ct);
        recovered.Reused.Should().BeFalse();
        recovered.Inventory.Movable.Should().Be(1);
    }

    [Fact]
    public async Task A_slow_inventory_runs_off_the_gate_and_is_fresh_for_the_reuse_window_from_its_end()
    {
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var cache = new InstanceInventoryCache(time);
        var layout = Layout(6379);
        var generation = new ServerGeneration("run", "replication");
        var result = new TaskCompletionSource<InstanceInventory>(TaskCreationOptions.RunContinuationsAsynchronously);

        var first = () => cache.ReadAsync(generation, layout, 1024, new(false), _ => result.Task, Ct);
        (await first.Should().ThrowAsync<InstanceEvidenceException>()).WithMessage(InstanceInventoryCache.Pending);
        time.Advance(TimeSpan.FromMinutes(6));
        result.SetResult(Inventory(0));
        await cache.Running;
        time.Advance(InventoryMoverStatus.ReuseFor - TimeSpan.FromSeconds(1));

        for (var read = 0; read < 2; read++)
        {
            (await cache.ReadAsync(generation, layout, 1024, new(true), _ => throw new InvalidOperationException("repeated"), Ct)).Reused.Should().BeFalse("every read within the window of its end is fresh");
        }

        time.Advance(TimeSpan.FromSeconds(1));
        (await cache.ReadAsync(generation, layout, 1024, new(false), _ => throw new InvalidOperationException("repeated"), Ct)).Reused.Should().BeTrue();
    }

    [Fact]
    public async Task A_scan_that_ended_unread_more_than_the_reuse_window_ago_is_reused_and_a_refresh_scans_again()
    {
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var cache = new InstanceInventoryCache(time);
        var layout = Layout(6379);
        var generation = new ServerGeneration("run", "replication");
        var scans = 0;
        var second = new TaskCompletionSource<InstanceInventory>(TaskCreationOptions.RunContinuationsAsynchronously);

        Task<InstanceInventory> Scan() => ++scans == 1 ? Task.FromResult(Inventory(1)) : second.Task;

        var started = () => cache.ReadAsync(generation, layout, 1024, new(false), _ => Scan(), Ct);
        await started.Should().NotThrowAsync();
        time.Advance(InventoryMoverStatus.ReuseFor);

        (await cache.ReadAsync(generation, layout, 1024, new(false), _ => Scan(), Ct)).Reused.Should().BeTrue("no read took it within the window of its end");
        var refresh = () => cache.ReadAsync(generation, layout, 1024, new(true), _ => Scan(), Ct);
        (await refresh.Should().ThrowAsync<InstanceEvidenceException>()).WithMessage(InstanceInventoryCache.Pending);
        scans.Should().Be(2);
    }

    [Fact]
    public async Task A_fenced_read_takes_only_a_scan_begun_after_its_key_was_first_read_or_the_last_renewal()
    {
        var cache = new InstanceInventoryCache(new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        var layout = Layout(6379);
        var generation = new ServerGeneration("run", "replication");
        var scans = 0;

        Task<InstanceInventory> Scan() => Task.FromResult(Inventory(++scans));

        (await cache.ReadAsync(generation, layout, 1024, new(false), _ => Scan(), Ct)).Inventory.Movable.Should().Be(1);
        (await cache.ReadAsync(generation, layout, 1024, new(true, "state-1"), _ => Scan(), Ct)).Inventory.Movable.Should().Be(2, "the fresh scan began before the fence was first read");
        (await cache.ReadAsync(generation, layout, 1024, new(true, "state-1"), _ => Scan(), Ct)).Inventory.Movable.Should().Be(2);
        (await cache.ReadAsync(generation, layout, 1024, new(true), _ => Scan(), Ct)).Inventory.Movable.Should().Be(2);

        cache.Renew();
        (await cache.ReadAsync(generation, layout, 1024, new(true, "state-1"), _ => Scan(), Ct)).Inventory.Movable.Should().Be(3, "the scan began before the renewal");
        (await cache.ReadAsync(generation, layout, 1024, new(true, "state-2"), _ => Scan(), Ct)).Inventory.Movable.Should().Be(4, "another state is a new fence");
        scans.Should().Be(4);
    }

    [Fact]
    public async Task A_held_read_takes_a_finished_scan_past_its_windows_as_fresh_but_keeps_the_fence()
    {
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var cache = new InstanceInventoryCache(time);
        var layout = Layout(6379);
        var generation = new ServerGeneration("run", "replication");
        var scans = 0;

        Task<InstanceInventory> Scan() => Task.FromResult(Inventory(++scans));

        (await cache.ReadAsync(generation, layout, 1024, new(true, "state-1"), _ => Scan(), Ct)).Inventory.Movable.Should().Be(1);
        time.Advance(TimeSpan.FromMinutes(10));

        var held = await cache.ReadAsync(generation, layout, 1024, new(true, Held: true), _ => Scan(), Ct);
        (held.Inventory.Movable, held.Reused).Should().Be((1, false));
        (await cache.ReadAsync(generation, layout, 1024, new(true, "state-1", Held: true), _ => Scan(), Ct)).Inventory.Movable.Should().Be(1);
        cache.Renew();
        (await cache.ReadAsync(generation, layout, 1024, new(true, "state-1", Held: true), _ => Scan(), Ct)).Inventory.Movable.Should().Be(2, "a held scan begun before the renewal is still fenced out");
        scans.Should().Be(2);
    }

    [Fact]
    public async Task A_scan_started_for_another_generation_or_layout_stamps_the_change_on_the_span()
    {
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var cache = new InstanceInventoryCache(time);
        var generation = new ServerGeneration("run", "replication");

        await cache.ReadAsync(generation, Layout(6379), 1024, new(false), _ => Task.FromResult(Inventory(1)), Ct);
        time.Advance(TimeSpan.FromMinutes(10));
        await cache.ReadAsync(generation, Layout(6379), 1024, new(false), _ => Task.FromResult(Inventory(2)), Ct);
        cache.Span!.Value.Changed.Should().BeNull("a rescan of the same servers is no change");

        time.Advance(TimeSpan.FromSeconds(1));
        await cache.ReadAsync(generation with { ReplicationId = "promoted" }, Layout(6379), 1024, new(false), _ => Task.FromResult(Inventory(3)), Ct);
        var promoted = cache.Span!.Value;
        promoted.Changed.Should().Be(promoted.Began);

        time.Advance(TimeSpan.FromSeconds(1));
        await cache.ReadAsync(generation with { ReplicationId = "promoted" }, Layout(6380), 1024, new(false), _ => Task.FromResult(Inventory(4)), Ct);
        var moved = cache.Span!.Value;
        moved.Changed.Should().Be(moved.Began).And.BeGreaterThan(promoted.Began);
    }

    [Fact]
    public async Task A_running_scan_for_a_replaced_generation_is_cancelled()
    {
        var cache = new InstanceInventoryCache(new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        var layout = Layout(6379);
        var generation = new ServerGeneration("run", "replication");
        var token = CancellationToken.None;
        var first = () => cache.ReadAsync(generation, layout, 1024, new(false), ct => Capture(ct), Ct);
        await first.Should().ThrowAsync<InstanceEvidenceException>();
        token.IsCancellationRequested.Should().BeFalse();

        var next = () => cache.ReadAsync(generation with { RunId = "restarted" }, layout, 1024, new(false), _ => new TaskCompletionSource<InstanceInventory>().Task, Ct);
        await next.Should().ThrowAsync<InstanceEvidenceException>();

        token.IsCancellationRequested.Should().BeTrue("the old generation's scan is no evidence any more");

        Task<InstanceInventory> Capture(CancellationToken ct)
        {
            token = ct;
            return new TaskCompletionSource<InstanceInventory>().Task;
        }
    }

    [Fact]
    public async Task The_gate_never_waits_for_a_running_scan_and_starts_no_second_one()
    {
        var cache = new InstanceInventoryCache(new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        var layout = Layout(6379);
        var generation = new ServerGeneration("run", "replication");
        var scan = new TaskCompletionSource<InstanceInventory>(TaskCreationOptions.RunContinuationsAsynchronously);
        var scans = 0;

        Task<InstanceInventory> Scan()
        {
            scans++;
            return scan.Task;
        }

        foreach (var refresh in new[] { false, true, false })
        {
            Action read = () => _ = cache.ReadAsync(generation, layout, 1024, new(refresh), _ => Scan(), Ct);
            read.Should().Throw<InstanceEvidenceException>("the gate fails at once instead of waiting").WithMessage(InstanceInventoryCache.Pending);
        }

        scans.Should().Be(1);
        scan.SetResult(Inventory(1));
        await cache.Running;
        (await cache.ReadAsync(generation, layout, 1024, new(false), _ => Scan(), Ct)).Inventory.Movable.Should().Be(1);
    }

    [Fact]
    public async Task A_refresh_starts_its_own_scan_and_waits_for_that_one_and_not_a_newer_one()
    {
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var cache = new InstanceInventoryCache(time);
        var layout = Layout(6379);
        var generation = new ServerGeneration("run", "replication");
        var pending = new TaskCompletionSource<InstanceInventory>(TaskCreationOptions.RunContinuationsAsynchronously);
        var scans = 0;

        Task<InstanceInventory> Scan()
        {
            scans++;
            return scans == 2 ? pending.Task : Task.FromResult(Inventory(scans));
        }

        await cache.ReadAsync(generation, layout, 1024, new(false), _ => Scan(), Ct);
        time.Advance(InventoryMoverStatus.ReuseFor);
        var refresh = () => cache.ReadAsync(generation, layout, 1024, new(true), _ => Scan(), Ct);
        (await refresh.Should().ThrowAsync<InstanceEvidenceException>()).WithMessage(InstanceInventoryCache.Pending);
        (await refresh.Should().ThrowAsync<InstanceEvidenceException>()).WithMessage(InstanceInventoryCache.Pending);
        pending.SetResult(Inventory(2));
        await cache.Running;

        var refreshed = await cache.ReadAsync(generation, layout, 1024, new(true), _ => Scan(), Ct);
        refreshed.Inventory.Movable.Should().Be(2, "the refresh is answered by the scan it started");
        refreshed.Reused.Should().BeFalse();
        scans.Should().Be(2);
    }

    [Fact]
    public async Task A_generation_change_between_the_scan_and_the_gate_fails_with_inventory_pending()
    {
        var cache = new InstanceInventoryCache(new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        var layout = Layout(6379);
        var generation = new ServerGeneration("run", "replication");
        var first = new TaskCompletionSource<InstanceInventory>(TaskCreationOptions.RunContinuationsAsynchronously);
        var next = new TaskCompletionSource<InstanceInventory>(TaskCreationOptions.RunContinuationsAsynchronously);
        var read = () => cache.ReadAsync(generation, layout, 1024, new(false), _ => first.Task, Ct);
        await read.Should().ThrowAsync<InstanceEvidenceException>();
        first.SetResult(Inventory(1));
        await cache.Running;

        var changed = () => cache.ReadAsync(generation with { RunId = "restarted" }, layout, 1024, new(false), _ => next.Task, Ct);

        (await changed.Should().ThrowAsync<InstanceEvidenceException>("the finished scan belongs to the old generation")).WithMessage(InstanceInventoryCache.Pending);
    }

    [Fact]
    public async Task A_scan_cancelled_by_its_token_is_started_again_on_the_next_read()
    {
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var cache = new InstanceInventoryCache(time);
        var layout = Layout(6379);
        var generation = new ServerGeneration("run", "replication");
        var result = new TaskCompletionSource<InstanceInventory>();
        var read = () => cache.ReadAsync(generation, layout, 1024, new(false), _ => result.Task, Ct);
        await read.Should().ThrowAsync<InstanceEvidenceException>();
        result.SetCanceled(Ct);

        var next = await cache.ReadAsync(generation, layout, 1024, new(false), _ => Task.FromResult(Inventory(2)), Ct);

        next.Inventory.Movable.Should().Be(2);
        next.Reused.Should().BeFalse();
    }

    [Fact]
    public async Task A_different_foreign_listing_budget_is_a_different_cached_read()
    {
        var cache = new InstanceInventoryCache(new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        var layout = Layout(6379);
        var generation = new ServerGeneration("run", "replication");
        await cache.ReadAsync(generation, layout, 128, new(false), _ => Task.FromResult(Inventory(1)), Ct);

        var result = await cache.ReadAsync(generation, layout, 64, new(false), _ => Task.FromResult(Inventory(2)), Ct);
        result.Inventory.Movable.Should().Be(2);
        result.Reused.Should().BeFalse();
    }

    [Fact]
    public async Task A_primary_that_joined_without_slots_is_a_different_cached_read()
    {
        var cache = new InstanceInventoryCache(new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        var generation = new ServerGeneration("run", "replication");
        var owner = new MasterLayout(new DnsEndPoint("primary", 6379), [new SlotRange(0, HashSlot.Count - 1)], 0);
        await cache.ReadAsync(generation, new ClusterLayout([owner]), null, new(false), _ => Task.FromResult(Inventory(1)), Ct);

        var joined = new ClusterLayout([owner, new MasterLayout(new DnsEndPoint("joined", 6379), [], 0)]);
        var result = await cache.ReadAsync(generation, joined, null, new(false), _ => Task.FromResult(Inventory(2)), Ct);

        result.Inventory.Movable.Should().Be(2);
        result.Reused.Should().BeFalse();
    }

    private static InstanceInventory Inventory(long count) => new(count, 0, [], new Dictionary<int, long>(), []);

    private static ClusterLayout Layout(int port) =>
        new([new MasterLayout(new DnsEndPoint("primary", port), [new SlotRange(0, HashSlot.Count - 1)], 0)]);
}
