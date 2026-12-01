using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests;

// A delete of a versioned cache removes the key of every other live version after its own, through that version's client, and tells that version's peers.
public sealed class VersionDeleteTests : RouterTestBase
{
    private readonly Dictionary<string, Dictionary<string, Item>> _stores = new(StringComparer.Ordinal)
    {
        ["v1"] = [],
        ["v2"] = [],
        ["v3"] = [],
    };

    private readonly Dictionary<string, FakeBackend> _clients = new(StringComparer.Ordinal);

    private readonly RecordingSweep _sweep = new();

    [Fact]
    public async Task A_delete_also_removes_the_key_of_the_previous_version()
    {
        var node = Versioned("v2", previous: "v1");
        _stores["v1"]["k"] = new Item("old");
        _stores["v2"]["k"] = new Item("new");

        (await node.Cache.RemoveAsync("k", Ct)).Should().Be(WriteOutcome.Committed);

        _stores["v2"].Should().NotContainKey("k");
        _stores["v1"].Should().NotContainKey("k");
    }

    [Fact]
    public async Task A_delete_reaches_each_version_of_the_durable_set_once_and_never_the_own_through_another_client()
    {
        var node = Versioned("v2", previous: "v1");
        node.Cache.Versions!.Attach(() => ["v1", "v2", "v3"]);

        await node.Cache.RemoveAsync("k", Ct);

        Client("v1").Removes.Should().Be(1);
        Client("v3").Removes.Should().Be(1);
        _clients.Should().NotContainKey("v2");
        node.LibraryBackend.Removes.Should().Be(1);
    }

    [Fact]
    public async Task A_version_whose_delete_was_not_sent_leaves_the_call_unknown_and_the_key_pending()
    {
        var node = Versioned("v2", previous: "v1");
        Client("v1").WriteOutcome = WriteOutcome.NotSent;

        (await node.Cache.RemoveAsync("k", Ct)).Should().Be(WriteOutcome.Unknown);

        node.Cache.PendingKeyCount.Should().Be(1);
    }

    [Fact]
    public async Task A_bypassed_delete_stays_on_the_own_version()
    {
        var bypass = true;
        var node = Versioned("v2", previous: "v1", bypass: () => bypass);
        _stores["v1"]["k"] = new Item("old");

        await node.Cache.RemoveAsync("k", Ct);

        _stores["v1"].Should().ContainKey("k");
        _clients.Should().BeEmpty();
    }

    [Fact]
    public async Task An_unversioned_delete_and_one_with_no_other_version_send_one_delete()
    {
        var node = Versioned("v2");

        (await node.Cache.RemoveAsync("k", Ct)).Should().Be(WriteOutcome.Committed);

        _clients.Should().BeEmpty();
        node.Cache.Versions!.Others.Should().BeEmpty();
    }

    [Fact]
    public async Task A_write_whose_deadline_passed_deletes_the_key_of_every_version()
    {
        var node = Versioned("v2", previous: "v1");
        _stores["v1"]["k"] = new Item("old");

        await node.Cache.SetAsync("k", new Item("late"), CacheExpiry.At(Clock.GetUtcNow().AddSeconds(-1)), Ct);

        _stores["v1"].Should().NotContainKey("k");
    }

    [Fact]
    public async Task A_batch_delete_reaches_every_version_key_by_key_instead_of_the_plain_batch()
    {
        var node = Versioned("v2", previous: "v1");
        node.LibraryBackend.UsesPlainBatch = true;
        _stores["v1"]["a"] = new Item("old");
        _stores["v1"]["b"] = new Item("old");

        await ((ICache<Item>)node.Cache).RemoveAsync([new CacheKey("a"), new CacheKey("b")], Ct);

        _stores["v1"].Should().BeEmpty();
        node.LibraryBackend.BatchCalls.Should().BeEmpty();
    }

    [Fact]
    public async Task A_batch_write_of_nulls_removes_the_keys_of_every_version()
    {
        var node = Versioned("v2", previous: "v1");
        node.LibraryBackend.UsesPlainBatch = true;
        _stores["v1"]["a"] = new Item("old");

        await ((ICache<Item>)node.Cache).SetAsync([new KeyValuePair<CacheKey, Item?>(new CacheKey("a"), null)], Ct);

        _stores["v1"].Should().NotContainKey("a");
        node.LibraryBackend.BatchCalls.Should().BeEmpty();
    }

    [Fact]
    public async Task A_set_many_with_a_deadline_already_passed_is_refused_for_every_key_and_writes_no_version()
    {
        var node = Versioned("v2", previous: "v1");
        node.LibraryBackend.UsesPlainBatch = true;
        _stores["v1"]["a"] = new Item("old");
        _stores["v2"]["a"] = new Item("own");
        var past = Clock.GetUtcNow().AddSeconds(-1);

        var failed = await ((ICache<Item>)node.Cache).SetManyAsync([new KeyValuePair<CacheKey, Item?>(new CacheKey("a"), new Item("late"))], past, Ct);

        failed.Should().Equal(new CacheKey("a"));
        _stores["v1"]["a"].Should().Be(new Item("old"));
        _stores["v2"]["a"].Should().Be(new Item("own"));
        node.LibraryBackend.BatchCalls.Should().BeEmpty();
        node.LibraryBackend.Removes.Should().Be(0);
    }

    [Fact]
    public async Task A_batch_set_with_a_deadline_already_passed_is_refused_and_writes_no_version()
    {
        var node = Versioned("v2", previous: "v1");
        node.LibraryBackend.UsesPlainBatch = true;
        _stores["v1"]["a"] = new Item("old");
        _stores["v2"]["a"] = new Item("own");
        var past = Clock.GetUtcNow().AddSeconds(-1);

        var act = () => ((ICache<Item>)node.Cache).SetAsync([new KeyValuePair<CacheKey, Item?>(new CacheKey("a"), new Item("late"))], past, Ct).AsTask();

        await act.Should().ThrowAsync<ArgumentOutOfRangeException>();
        _stores["v1"]["a"].Should().Be(new Item("old"));
        _stores["v2"]["a"].Should().Be(new Item("own"));
        node.LibraryBackend.BatchCalls.Should().BeEmpty();
    }

    [Fact]
    public async Task A_batch_write_whose_deadline_passed_while_it_waited_for_a_key_deletes_the_keys_of_every_version()
    {
        var node = Versioned("v2", previous: "v1");
        node.LibraryBackend.UsesPlainBatch = true;
        _stores["v1"]["a"] = new Item("old");
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        node.LibraryBackend.InFlight = _ => hold.Task;
        var cache = (ICache<Item>)node.Cache;

        var first = node.Cache.SetAsync("a", new Item("first"), CacheExpiry.After(TimeSpan.FromMinutes(1)), Ct).AsTask();
        var batch = cache.SetAsync([new KeyValuePair<CacheKey, Item?>(new CacheKey("a"), new Item("late"))], Clock.GetUtcNow().AddSeconds(1), Ct).AsTask();
        Clock.Advance(TimeSpan.FromSeconds(2));
        node.LibraryBackend.InFlight = null;
        hold.SetResult();
        await first;
        await batch;

        _stores["v1"].Should().NotContainKey("a");
        _stores["v2"].Should().NotContainKey("a");
        node.LibraryBackend.BatchCalls.Should().BeEmpty();
    }

    [Fact]
    public async Task A_batch_write_of_live_values_keeps_the_plain_batch()
    {
        var node = Versioned("v2", previous: "v1");
        node.LibraryBackend.UsesPlainBatch = true;

        await ((ICache<Item>)node.Cache).SetAsync([new KeyValuePair<CacheKey, Item?>(new CacheKey("a"), new Item("new"))], TimeSpan.FromMinutes(1), Ct);

        node.LibraryBackend.BatchCalls.Should().NotBeEmpty();
    }

    [Fact]
    public async Task A_delete_evicts_the_local_copy_of_a_peer_on_the_previous_version()
    {
        var old = Versioned("v1");
        var current = Versioned("v2", previous: "v1");
        _stores["v1"]["k"] = new Item("old");
        await old.Cache.TryGetAsync("k", Ct);
        old.IsLocal("k").Should().BeTrue();

        await current.Cache.RemoveAsync("k", Ct);

        old.IsLocal("k").Should().BeFalse();
    }

    [Fact]
    public async Task A_clear_clears_the_local_copies_of_peers_on_the_previous_version()
    {
        var old = Versioned("v1");
        var current = Versioned("v2", previous: "v1");
        _stores["v1"]["k"] = new Item("old");
        await old.Cache.TryGetAsync("k", Ct);

        await current.Cache.ClearAsync(Ct);

        old.IsLocal("k").Should().BeFalse();
    }

    [Fact]
    public async Task A_clear_sweeps_the_keys_of_the_other_live_versions_only_after_the_own_clear()
    {
        var current = Versioned("v2", previous: "v1");
        current.Cache.Versions!.Attach(() => ["v1", "v2", "v3"]);
        _stores["v2"]["k"] = new Item("own");

        await current.Cache.ClearAsync(Ct);

        _stores["v2"].Should().BeEmpty();
        var (pattern, owned) = _sweep.Calls.Should().ContainSingle().Subject;
        pattern.Should().Be("v:*:*");
        owned("v:v1:k").Should().BeTrue();
        owned("v:v3:k").Should().BeTrue();
        owned("v:v2:k").Should().BeFalse("the own version is the source's to clear");
        owned("v:v9:k").Should().BeFalse("a dead version is left to age out");
        owned("x:v1:k").Should().BeFalse("another cache's key under a shared prefix is not this cache's");
        owned("v:v1~x:k").Should().BeFalse("a key the format cannot read is not this cache's");
    }

    [Fact]
    public async Task A_clear_with_no_other_live_version_or_no_version_sweeps_nothing()
    {
        var single = Versioned("v2");
        var plain = Own(TestNode.Create(Bus, Clock, [], CacheName + "u", sweep: _sweep));

        await single.Cache.ClearAsync(Ct);
        await plain.Cache.ClearAsync(Ct);

        _sweep.Calls.Should().BeEmpty();
    }

    [Fact]
    public async Task A_clear_that_cannot_reach_the_other_versions_fails_after_the_own_clear()
    {
        var current = Own(TestNode.Create(Bus, Clock, _stores["v2"], CacheName, version: () => "v2", previousVersion: "v1", versionClient: Client));
        _stores["v2"]["k"] = new Item("own");

        var clear = async () => await current.Cache.ClearAsync(Ct);

        await clear.Should().ThrowAsync<CacheUnavailableException>().WithMessage("*other versions*");
        _stores["v2"].Should().BeEmpty();
    }

    [Fact]
    public async Task A_hash_clear_sweeps_the_keys_of_the_other_live_versions()
    {
        var cache = Hash([]);

        await cache.ClearAsync(Ct);

        var (pattern, owned) = _sweep.Calls.Should().ContainSingle().Subject;
        pattern.Should().Be("v:*:*");
        owned("v:v1:h").Should().BeTrue();
        owned("v:v2:h").Should().BeFalse();
    }

    [Fact]
    public async Task A_version_delete_that_throws_or_is_cancelled_after_the_own_delete_leaves_the_call_unknown_and_the_key_pending()
    {
        var node = Versioned("v2", previous: "v1");
        node.Cache.Versions!.Attach(() => ["v1", "v3"]);
        Client("v1").WriteFails = new TimeoutException("timed out");
        Client("v3").InFlight = _ => throw new OperationCanceledException();

        (await node.Cache.RemoveAsync("k", Ct)).Should().Be(WriteOutcome.Unknown);

        node.Cache.PendingKeyCount.Should().Be(1);
        node.LibraryBackend.Removes.Should().Be(1);
    }

    [Fact]
    public async Task A_caller_cancellation_during_another_version_delete_throws_counts_no_version_failure_and_keeps_the_key_pending()
    {
        using var meters = new MeterCollector(CacheName);
        var node = Versioned("v2", previous: "v1");
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        Client("v1").InFlight = token =>
        {
            cancel.Cancel();
            token.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        };

        var act = () => node.Cache.RemoveAsync("k", cancel.Token).AsTask();

        await act.Should().ThrowAsync<OperationCanceledException>();
        meters.Count("move_version_delete_failed").Should().Be(0);
        node.Cache.PendingKeyCount.Should().Be(1);
    }

    [Fact]
    public async Task A_delete_that_throws_after_it_was_sent_still_tells_the_peers_of_the_previous_version()
    {
        var old = Versioned("v1");
        var current = Versioned("v2", previous: "v1");
        _stores["v1"]["k"] = new Item("old");
        await old.Cache.TryGetAsync("k", Ct);
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        current.LibraryBackend.InFlight = token =>
        {
            cancel.Cancel();
            token.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        };

        var act = () => current.Cache.RemoveAsync("k", cancel.Token).AsTask();

        await act.Should().ThrowAsync<OperationCanceledException>();
        old.IsLocal("k").Should().BeFalse();
    }

    [Fact]
    public async Task A_pending_delete_that_settles_tells_the_peers_of_the_previous_version_again()
    {
        var old = Versioned("v1");
        var current = Versioned("v2", previous: "v1");
        current.LibraryBackend.WriteOutcome = WriteOutcome.Unknown;
        (await current.Cache.RemoveAsync("k", Ct)).Should().Be(WriteOutcome.Unknown);

        // A write of v1 lands after the delete and a v1 peer loads it before the delete settles.
        _stores["v1"]["k"] = new Item("late");
        await old.Cache.TryGetAsync("k", Ct);
        old.IsLocal("k").Should().BeTrue();
        await RunBackgroundAsync(current, TimeSpan.FromSeconds(1));

        old.IsLocal("k").Should().BeFalse();
    }

    [Fact]
    public async Task A_failed_publish_to_another_version_topic_is_retried_until_its_peer_hears_it()
    {
        var old = Versioned("v1");
        var current = Versioned("v2", previous: "v1");
        _stores["v1"]["k"] = new Item("old");
        await old.Cache.TryGetAsync("k", Ct);
        Bus.FailCreateFor = "@v1";
        Bus.FailCreate = new InvalidOperationException("down");

        await current.Cache.RemoveAsync("k", Ct);

        old.IsLocal("k").Should().BeTrue();
        current.Cache.VersionRetrier("v1")!.WaitingKeys.Should().Be(1);
        Bus.FailCreate = null;
        await RunBackgroundAsync(current, TimeSpan.FromSeconds(1));
        old.IsLocal("k").Should().BeFalse();
    }

    [Fact]
    public async Task A_failed_clear_publish_to_another_version_topic_is_retried_until_its_peer_hears_it()
    {
        var old = Versioned("v1");
        var current = Versioned("v2", previous: "v1");
        _stores["v1"]["k"] = new Item("old");
        await old.Cache.TryGetAsync("k", Ct);
        Bus.FailCreateFor = "@v1";
        Bus.FailCreate = new InvalidOperationException("down");

        await current.Cache.ClearAsync(Ct);

        old.IsLocal("k").Should().BeTrue();
        current.Cache.VersionRetrier("v1")!.ClearWaiting.Should().BeTrue();
        Bus.FailCreate = null;
        await RunBackgroundAsync(current, TimeSpan.FromSeconds(1));
        old.IsLocal("k").Should().BeFalse();
    }

    [Fact]
    public async Task An_unversioned_cache_makes_no_version_retrier()
    {
        var node = Versioned("v2");

        await node.Cache.RemoveAsync("k", Ct);

        node.Cache.VersionRetrier("v1").Should().BeNull();
    }

    [Fact]
    public async Task A_hash_delete_and_a_field_delete_reach_the_previous_version()
    {
        var old = new Dictionary<string, StoredHash>
        {
            ["h"] = new() { Fields = { ["a"] = new Item("x"), ["b"] = new Item("y") } },
            ["g"] = new() { Fields = { ["a"] = new Item("x") } },
        };
        var cache = Hash(old);

        (await ((ISpanKeyHashCache<Item>)cache).RemoveFieldsAsync(new CacheKey("h"), ["a"], Ct)).Should().BeTrue();
        (await ((IHashCache<Item>)cache).RemoveAsync(new CacheKey("g"), Ct)).Should().BeTrue();

        old["h"].Fields.Keys.Should().Equal("b");
        old.Should().NotContainKey("g");
    }

    [Fact]
    public async Task A_hash_replace_whose_deadline_passed_while_it_waited_for_the_key_deletes_the_previous_version()
    {
        var old = new Dictionary<string, StoredHash> { ["g"] = new() { Fields = { ["a"] = new Item("x") } } };
        var own = new FakeHashBackend([], Clock);
        var cache = (IHashCache<Item>)Hash(old, own: own);
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        own.BeforeWrite = () => hold.Task;
        var values = new Dictionary<string, Item?> { ["a"] = new Item("late") };

        var first = cache.SetAsync(new CacheKey("g"), values, TimeSpan.FromMinutes(1), Ct).AsTask();
        var second = cache.SetAsync(new CacheKey("g"), values, Clock.GetUtcNow().AddSeconds(1), Ct).AsTask();
        Clock.Advance(TimeSpan.FromSeconds(2));
        own.BeforeWrite = null;
        hold.SetResult();
        await first;
        await second;

        old.Should().NotContainKey("g");
    }

    [Fact]
    public async Task A_bypassed_hash_delete_stays_on_the_own_version()
    {
        var old = new Dictionary<string, StoredHash> { ["g"] = new() { Fields = { ["a"] = new Item("x") } } };
        var cache = Hash(old, bypass: true);

        await ((IHashCache<Item>)cache).RemoveAsync(new CacheKey("g"), Ct);

        old.Should().ContainKey("g");
    }

    private RoutedHashCache<Item> Hash(Dictionary<string, StoredHash> old, bool bypass = false, FakeHashBackend? own = null)
    {
        var core = new RouterCore(Clock, _ => true, NullLogger.Instance) { BypassFlag = bypass ? () => true : null };
        var registration = new RouterHashCacheRegistration<Item>
        {
            Name = CacheName,
            Group = "g",
            Source = new FakeHashBackend([], Clock),
            RedisKey = key => TestNode.Versions.Format(key, SegmentVersionFormat.Of("v2")),
            Version = () => "v2",
            PreviousVersion = "v1",
            StandardKeyFormat = TestNode.Versions,
        };
        var previous = new FakeHashBackend(old, Clock);
        return new RoutedHashCache<Item>(core, registration, own ?? new FakeHashBackend([], Clock), "v2", v => v == "v1" ? previous : throw new InvalidOperationException(v), _sweep);
    }

    private TestNode Versioned(string version, string? previous = null, Func<bool>? bypass = null) =>
        Own(TestNode.Create(Bus, Clock, _stores[version], CacheName, version: () => version, previousVersion: previous, versionClient: Client, bypass: bypass, sweep: _sweep));

    private FakeBackend Client(string version)
    {
        if (!_clients.TryGetValue(version, out var client))
        {
            client = new FakeBackend(_stores[version], Clock);
            _clients[version] = client;
        }

        return client;
    }
}
