using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.FeatureFlags;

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

    private readonly Dictionary<string, FakeBackend> _clients = [with(StringComparer.Ordinal)];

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
        var node = Versioned("v2", previous: "v1", bypass: TestFlag.On);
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
    public async Task A_batch_delete_reaches_every_version_and_the_own_one_by_its_plain_batch()
    {
        var node = Versioned("v2", previous: "v1");
        node.LibraryBackend.UsesPlainBatch = true;
        _stores["v1"]["a"] = new Item("old");
        _stores["v1"]["b"] = new Item("old");

        await ((ICache<Item>)node.Cache).RemoveAsync([new CacheKey("a"), new CacheKey("b")], Ct);

        _stores["v1"].Should().BeEmpty();
        node.LibraryBackend.BatchCalls.Should().Equal("remove");
    }

    [Fact]
    public async Task A_batch_delete_reaches_each_other_version_by_one_batch_of_its_own()
    {
        var node = Versioned("v2", previous: "v1");
        node.Cache.Versions!.Attach(() => ["v1", "v3"]);
        Client("v1").UsesPlainBatch = true;
        Client("v3").UsesPlainBatch = true;
        _stores["v1"]["a"] = new Item("old");
        _stores["v3"]["b"] = new Item("old");
        CacheKey[] keys = [new("a"), new("b"), new("c")];

        (await ((ICache<Item>)node.Cache).RemoveAsync(keys, Ct)).Should().BeTrue();

        _stores["v1"].Should().BeEmpty();
        _stores["v3"].Should().BeEmpty();
        Client("v1").BatchCalls.Should().Equal("remove");
        Client("v3").BatchCalls.Should().Equal("remove");
        Client("v1").Removes.Should().Be(0);
        node.LibraryBackend.Removes.Should().Be(3, "without a plain batch the own version is deleted key by key");
    }

    [Fact]
    public async Task A_batch_delete_whose_version_client_has_no_batch_sends_all_its_keys_before_it_awaits_an_answer()
    {
        var node = Versioned("v2", previous: "v1");
        var answer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var sent = 0;
        Client("v1").InFlight = _ =>
        {
            sent++;
            return answer.Task;
        };

        // The fakes answer the own version at once, so the call reaches the other version's deletes before it returns.
        var removal = ((ICache<Item>)node.Cache).RemoveAsync([new CacheKey("a"), new CacheKey("b"), new CacheKey("c")], Ct).AsTask();
        var sentBeforeAnyAnswer = sent;
        answer.SetResult();

        (await removal).Should().BeTrue();
        sentBeforeAnyAnswer.Should().Be(3);
        Client("v1").Removes.Should().Be(3);
    }

    [Fact]
    public async Task A_pipelined_batch_delete_of_another_version_keeps_the_outcome_of_each_key()
    {
        var node = Versioned("v2", previous: "v1");
        _stores["v1"]["a"] = new Item("old");
        _stores["v1"]["b"] = new Item("old");
        _stores["v1"]["c"] = new Item("old");
        var calls = 0;
        Client("v1").InFlight = _ => Interlocked.Increment(ref calls) == 2 ? Task.FromException(new TimeoutException("timed out")) : Task.CompletedTask;

        (await ((ICache<Item>)node.Cache).RemoveAsync([new CacheKey("a"), new CacheKey("b"), new CacheKey("c")], Ct)).Should().BeFalse();

        _stores["v1"].Keys.Should().Equal("b");
        node.Cache.PendingKeyCount.Should().Be(1);
        node.Cache.VersionDeleteRetrier("v1")!.WaitingKeys.Should().Be(1);
    }

    [Fact]
    public async Task A_batch_write_of_nulls_removes_the_keys_of_every_version()
    {
        var node = Versioned("v2", previous: "v1");
        node.LibraryBackend.UsesPlainBatch = true;
        _stores["v1"]["a"] = new Item("old");

        await ((ICache<Item>)node.Cache).SetAsync([new KeyValuePair<CacheKey, Item?>(new CacheKey("a"), null)], Ct);

        _stores["v1"].Should().NotContainKey("a");
        node.LibraryBackend.BatchCalls.Should().Equal("remove");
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
        node.LibraryBackend.BatchCalls.Should().Equal("remove");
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
    public async Task A_removal_is_told_again_to_the_peers_on_the_previous_version_for_as_long_as_they_remember_their_fills()
    {
        var node = Versioned("v2", previous: "v1", localCap: TimeSpan.FromSeconds(1));

        // The last of them is more than three seconds after the first.
        Bus.FailNext = 6;
        Bus.FailNextFor = "v1";
        await node.Cache.RemoveAsync("k", Ct);
        await RunBackgroundAsync(node, TimeSpan.FromMilliseconds(100));

        Bus.Topics.Should().HaveCount(2).And.OnlyHaveUniqueItems();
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
    public async Task A_caller_cancellation_during_another_version_delete_hands_that_version_to_its_retry_worker_and_keeps_the_key_pending()
    {
        using var meters = new MeterCollector(CacheName);
        var logger = new RecordingLogger();
        var current = Own(TestNode.Create(Bus, Clock, _stores["v2"], CacheName, defaultExpiry: TimeSpan.FromMinutes(5), version: () => "v2", previousVersion: "v1", versionClient: Client, logger: logger));
        _stores["v1"]["k"] = new Item("old");
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        Client("v1").InFlight = token =>
        {
            cancel.Cancel();
            token.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        };

        var act = () => current.Cache.RemoveAsync("k", cancel.Token).AsTask();

        await act.Should().ThrowAsync<OperationCanceledException>();
        current.Cache.PendingKeyCount.Should().Be(1);
        meters.Count(RouterTelemetry.KeyMoveVersionDeleteFailed).Should().Be(1);
        logger.Entries.Count(e => e.Message.Contains("did not commit on its version v1", StringComparison.Ordinal)).Should().Be(1);
        current.Cache.VersionDeleteRetrier("v1")!.WaitingKeys.Should().Be(1);
        Client("v1").InFlight = null;
        await RunBackgroundAsync(current, TimeSpan.FromMilliseconds(100));
        _stores["v1"].Should().BeEmpty();
    }

    [Fact]
    public async Task A_caller_cancellation_during_a_batch_delete_of_another_version_hands_its_keys_to_the_retry_worker()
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

        var act = () => ((ICache<Item>)node.Cache).RemoveAsync([new CacheKey("a"), new CacheKey("b")], cancel.Token).AsTask();

        await act.Should().ThrowAsync<OperationCanceledException>();
        node.Cache.PendingKeyCount.Should().Be(2);
        meters.Count(RouterTelemetry.KeyMoveVersionDeleteFailed).Should().Be(2);
        node.Cache.VersionDeleteRetrier("v1")!.WaitingKeys.Should().Be(2);
    }

    [Fact]
    public async Task A_caller_cancellation_during_a_field_delete_of_another_version_hands_the_hash_to_its_retry_worker()
    {
        var old = new Dictionary<string, StoredHash> { ["h"] = new() { Fields = { ["a"] = new Item("x") } } };
        var previous = new FakeHashBackend(old, Clock);
        var cache = Hash(old, previous: previous);
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        previous.InFlight = token =>
        {
            cancel.Cancel();
            token.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        };

        var act = () => ((ISpanKeyHashCache<Item>)cache).RemoveFieldsAsync(new CacheKey("h"), ["a"], cancel.Token).AsTask();

        await act.Should().ThrowAsync<OperationCanceledException>();
        var worker = cache.VersionDeleteRetrier("v1");
        worker.Should().NotBeNull("a version whose delete the caller cancelled is handed to its retry worker");
        worker!.WaitingKeys.Should().Be(1);
    }

    [Fact]
    public async Task A_delete_that_throws_after_it_was_sent_still_tells_the_peers_of_the_previous_version()
    {
        var old = Versioned("v1");
        var current = Versioned("v2", previous: "v1");
        _stores["v1"]["k"] = new Item("old");
        await old.Cache.TryGetAsync("k", Ct);
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        Client("v1").InFlight = token =>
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
    public async Task A_delete_whose_own_version_was_not_sent_tells_no_other_version_when_the_fallback_is_cancelled()
    {
        var old = Versioned("v1");
        var current = Versioned("v2", previous: "v1");
        _stores["v1"]["k"] = new Item("old");
        await old.Cache.TryGetAsync("k", Ct);
        current.LibraryBackend.WriteOutcome = WriteOutcome.NotSent;
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        current.SourceBackend.InFlight = token =>
        {
            cancel.Cancel();
            token.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        };

        var act = () => current.Cache.RemoveAsync("k", cancel.Token).AsTask();

        await act.Should().ThrowAsync<OperationCanceledException>();
        old.IsLocal("k").Should().BeTrue("no delete was sent, so no version heard of one");
        _clients.Should().BeEmpty();
    }

    [Fact]
    public async Task A_publish_that_throws_while_a_sent_delete_fails_does_not_replace_the_cause()
    {
        var current = Own(TestNode.Create(Bus, Clock, _stores["v2"], CacheName, version: () => "v2", previousVersion: "v1", versionClient: Client, logger: new ThrowingLogger("Publishing")));
        Bus.FailCreateFor = "@v1";
        Bus.FailCreate = new InvalidOperationException("down");
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        Client("v1").InFlight = token =>
        {
            cancel.Cancel();
            token.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        };

        var act = () => current.Cache.RemoveAsync("k", cancel.Token).AsTask();

        await act.Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task A_bypassed_delete_that_a_cutover_sends_to_the_library_reaches_every_version()
    {
        var cutOver = false;
        var node = Own(TestNode.Create(Bus, Clock, _stores["v2"], CacheName, version: () => "v2", previousVersion: "v1", versionClient: Client, bypass: TestFlag.On, cutoverWhen: _ => cutOver, cutoverStore: new FakeCutoverStore(), sweep: _sweep));
        node.EvaluateCutovers();
        (await node.Core.Cutovers!.RefreshAsync(Ct)).Should().BeTrue();
        _stores["v1"]["k"] = new Item("old");
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        node.SourceBackend.InFlight = _ => hold.Task;
        var first = node.Cache.SetAsync("k", new Item("first"), CacheExpiry.After(TimeSpan.FromMinutes(1)), Ct).AsTask();
        var remove = node.Cache.RemoveAsync("k", Ct).AsTask();

        cutOver = true;
        node.EvaluateCutovers();
        node.SourceBackend.InFlight = null;
        hold.SetResult();
        await first;
        await remove;

        node.LibraryBackend.Removes.Should().Be(1, "the cutover sent the delete to the library");
        _stores["v1"].Should().NotContainKey("k");
    }

    [Fact]
    public async Task A_delete_that_did_not_commit_on_another_version_is_sent_again_until_it_commits_and_logged_once()
    {
        var logger = new RecordingLogger();
        var current = Own(TestNode.Create(Bus, Clock, _stores["v2"], CacheName, defaultExpiry: TimeSpan.FromMinutes(5), version: () => "v2", previousVersion: "v1", versionClient: Client, logger: logger));
        _stores["v1"]["a"] = new Item("old");
        _stores["v1"]["b"] = new Item("old");
        Client("v1").WriteOutcome = WriteOutcome.NotSent;

        (await current.Cache.RemoveAsync("a", Ct)).Should().Be(WriteOutcome.Unknown);
        (await current.Cache.RemoveAsync("b", Ct)).Should().Be(WriteOutcome.Unknown);

        current.Cache.VersionDeleteRetrier("v1")!.WaitingKeys.Should().Be(2);
        logger.Entries.Count(e => e.Message.Contains("did not commit on its version v1", StringComparison.Ordinal)).Should().Be(1);
        _stores["v1"].Should().ContainKeys("a", "b");
        Client("v1").WriteOutcome = WriteOutcome.Committed;
        await RunBackgroundAsync(current, TimeSpan.FromMilliseconds(100));
        _stores["v1"].Should().BeEmpty();
        current.Cache.VersionDeleteRetrier("v1")!.WaitingKeys.Should().Be(0);
    }

    [Fact]
    public async Task A_failed_batch_delete_of_another_version_keeps_its_keys_pending_and_retries_them()
    {
        var current = Versioned("v2", previous: "v1");
        Client("v1").UsesPlainBatch = true;
        Client("v1").BatchFails = new TimeoutException("timed out");
        _stores["v1"]["a"] = new Item("old");

        (await ((ICache<Item>)current.Cache).RemoveAsync([new CacheKey("a"), new CacheKey("b")], Ct)).Should().BeFalse();

        current.Cache.PendingKeyCount.Should().Be(2);
        current.Cache.VersionDeleteRetrier("v1")!.WaitingKeys.Should().Be(2);
    }

    [Fact]
    public async Task A_clear_lets_the_writes_of_the_own_version_through_while_it_sweeps_the_other_versions()
    {
        var current = Versioned("v2", previous: "v1");
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _sweep.Hold = () =>
        {
            entered.TrySetResult();
            return release.Task;
        };

        var clear = current.Cache.ClearAsync(Ct).AsTask();
        await entered.Task;
        var set = current.Cache.SetAsync("k", new Item("during"), CacheExpiry.After(TimeSpan.FromMinutes(1)), Ct).AsTask();
        var landed = _stores["v2"].ContainsKey("k");
        release.SetResult();
        await clear;
        await set;

        landed.Should().BeTrue("the sweep of the other versions holds no write of the own version back");
    }

    [Fact]
    public async Task A_hash_clear_lets_the_writes_of_the_own_version_through_while_it_sweeps_the_other_versions()
    {
        var own = new FakeHashBackend([], Clock);
        var cache = Hash([], own: own);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _sweep.Hold = () =>
        {
            entered.TrySetResult();
            return release.Task;
        };

        var clear = cache.ClearAsync(Ct).AsTask();
        await entered.Task;
        var remove = ((IHashCache<Item>)cache).RemoveAsync(new CacheKey("g"), Ct).AsTask();
        var landed = own.Removes == 1;
        release.SetResult();
        await clear;
        await remove;

        landed.Should().BeTrue("the sweep of the other versions holds no write of the own version back");
    }

    [Fact]
    public async Task A_batch_cancelled_in_flight_rethrows_with_the_stack_of_its_cause()
    {
        var node = Own(TestNode.Create(Bus, Clock, _stores["v2"], CacheName + "u"));
        node.LibraryBackend.UsesPlainBatch = true;
        node.LibraryBackend.BatchFails = new OperationCanceledException("cancelled in flight");

        var act = () => ((ICache<Item>)node.Cache).SetAsync([new KeyValuePair<CacheKey, Item?>(new CacheKey("a"), new Item("x"))], TimeSpan.FromMinutes(1), Ct).AsTask();

        (await act.Should().ThrowAsync<OperationCanceledException>()).Which.StackTrace.Should().Contain(nameof(FakeBatch));
    }

    [Fact]
    public async Task A_version_that_leaves_the_union_has_its_client_dropped()
    {
        var node = Versioned("v2", previous: "v1");
        IReadOnlyList<string> durable = ["v1", "v3"];
        node.Cache.Versions!.Attach(() => durable);
        await node.Cache.RemoveAsync("k", Ct);
        node.Cache.VersionClients!.All.Should().HaveCount(2);

        durable = ["v3"];
        await node.Cache.RemoveAsync("k", Ct);

        node.Cache.VersionClients.All.Should().ContainSingle().Which.Should().BeSameAs(Client("v3"));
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

    private RoutedHashCache<Item> Hash(Dictionary<string, StoredHash> old, bool bypass = false, FakeHashBackend? own = null, FakeHashBackend? previous = null)
    {
        var core = new RouterCore(Clock, TestSettings.Of(_ => true), NullLogger.Instance) { BypassFlag = bypass ? new PolledFlag(TestFlag.On, TestNode.FlagInterval, Clock) : null };
        core.Start();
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
        var older = previous ?? new FakeHashBackend(old, Clock);
        return new RoutedHashCache<Item>(core, registration, own ?? new FakeHashBackend([], Clock), "v2", v => v == "v1" ? older : throw new InvalidOperationException(v), _sweep);
    }

    private TestNode Versioned(string version, string? previous = null, Func<CancellationToken, ValueTask<bool>>? bypass = null, TimeSpan? localCap = null) =>
        Own(TestNode.Create(Bus, Clock, _stores[version], CacheName, localCap: localCap, version: () => version, previousVersion: previous, versionClient: Client, bypass: bypass, sweep: _sweep));

    private FakeBackend Client(string version)
    {
        if (!_clients.TryGetValue(version, out var client))
        {
            client = new FakeBackend(_stores[version], Clock);
            _clients[version] = client;
        }

        return client;
    }

    // A logger that throws on the messages that hold the given text, as a broken log sink does.
    private sealed class ThrowingLogger(string text) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (formatter(state, exception).Contains(text, StringComparison.Ordinal))
            {
                throw new InvalidOperationException("log sink down");
            }
        }
    }
}
