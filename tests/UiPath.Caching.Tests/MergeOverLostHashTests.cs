using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary>A merge that lands leaves in memory no field that the shared tier does not hold: none of a write that did not land, and none of a hash that was gone.</summary>
public class MergeOverLostHashTests
{
    private const string Key = "k";

    private static readonly DateTimeOffset Now = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly CachePolicy InBackground = new() { BackgroundDistributedWrite = true };
    private static readonly HashCacheEntryOptions Merge = new(SetOption: HashCacheSetOption.HashReplace);
    private static readonly HashCacheEntryOptions Replace = new(SetOption: HashCacheSetOption.KeyReplace);

    /// <summary>How a merge reaches the shared tier, which decides how it learns whether it found a hash.</summary>
    public enum Sent
    {
        Counted,
        Uncounted,
    }

    /// <summary>How a node issues a merge.</summary>
    public enum Issued
    {
        Awaited,
        Background,
        Many,
    }

    public enum First
    {
        Fill,
        Set,
        Merge,
    }

    public static TheoryData<Sent> Sends { get; } = [.. Enum.GetValues<Sent>()];

    public static TheoryData<Issued> Issues { get; } = [.. Enum.GetValues<Issued>()];

    public static MatrixTheoryData<Issued, bool> IssuesBothWays { get; } = new(Enum.GetValues<Issued>(), [false, true]);

    public static MatrixTheoryData<Sent, bool> SendsBothWays { get; } = new(Enum.GetValues<Sent>(), [false, true]);

    public static MatrixTheoryData<Sent, Issued> SendsAndIssues { get; } = new(Enum.GetValues<Sent>(), Enum.GetValues<Issued>());

    public static MatrixTheoryData<Sent, Issued, bool> SendsAndIssuesBothWays { get; } = new(Enum.GetValues<Sent>(), Enum.GetValues<Issued>(), [false, true]);

    public static MatrixTheoryData<Sent, Issued, bool, bool> LateMerges { get; } = new(Enum.GetValues<Sent>(), Enum.GetValues<Issued>(), [false, true], [false, true]);

    public static MatrixTheoryData<Sent, int, bool, bool> Chains { get; } = new(Enum.GetValues<Sent>(), [2, 3], [false, true], [false, true]);

    public static MatrixTheoryData<Sent, Issued> SendsAndWaits { get; } = new(Enum.GetValues<Sent>(), [Issued.Awaited, Issued.Many]);

    public static MatrixTheoryData<Sent, Issued, bool> Overtaken { get; } = new(Enum.GetValues<Sent>(), [Issued.Awaited, Issued.Many], [false, true]);

    public static MatrixTheoryData<First, Sent, Issued> Failures { get; } = new(Enum.GetValues<First>(), Enum.GetValues<Sent>(), Enum.GetValues<Issued>());

    public static MatrixTheoryData<First, Sent, int> QueuedFailures { get; } = new(Enum.GetValues<First>(), Enum.GetValues<Sent>(), [1, 2]);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [MemberData(nameof(Failures))]
    public async Task A_merge_that_lands_after_a_background_write_failed_leaves_no_field_of_it(First first, Sent sent, Issued issued)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent);
        if (first == First.Merge)
        {
            await SetAsync(node, Replace, null, "old");
        }

        node.Inner.Refuses = true;
        await FirstAsync(node, first);
        await node.Settled();
        Held(node).Should().ContainKey("f0", "in an outage the local copy is the fallback");
        node.Inner.Refuses = false;

        // A hash the merge finds and overwrites a field of, so only the failed write tells that the copy is not it.
        c.Redis.Write(Key, Fields("old", "f1"), Replace, default, counted: sent == Sent.Counted);
        await MergeAsync(node, issued, "f1");
        await node.Settled();

        c.Redis.Fields().Should().BeEquivalentTo(Fields("old", "f1"));
        Held(node).Should().BeNull();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(c.Redis.Fields());
    }

    [Theory]
    [MemberData(nameof(QueuedFailures))]
    public async Task Merges_laid_over_a_background_write_before_it_failed_leave_no_field_of_it(First first, Sent sent, int merges)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent);
        var held = new TaskCompletionSource();
        node.Inner.Refusing = static fields => fields.ContainsKey("f0");
        if (first == First.Fill)
        {
            node.Inner.Sending = removal => removal ? null : held.Task;
        }
        else
        {
            await SetAsync(node, Replace, null, "old");
            node.Inner.AfterWrite = fields => fields.ContainsKey("before") ? held.Task : null;
            await SetAsync(node, Merge, InBackground, "before");
        }

        await FirstAsync(node, first);
        for (var i = 1; i <= merges; i++)
        {
            await SetAsync(node, Merge, InBackground, $"f{i}");
        }

        Held(node).Should().ContainKeys("f0", $"f{merges}");
        held.SetResult();
        await node.Settled();

        c.Redis.Fields().Should().ContainKey("f1").And.NotContainKey("f0");
        Held(node).Should().BeNull();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(c.Redis.Fields());
    }

    [Theory]
    [MemberData(nameof(SendsAndIssuesBothWays))]
    public async Task A_merge_over_a_hash_the_shared_tier_lost_leaves_none_of_its_fields(Sent sent, Issued issued, bool overwrites)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent);
        await SetAsync(node, Replace, null, "f0", "f1");
        c.Redis.Remove(Key).Should().BeTrue();

        var merged = overwrites ? "f1" : "f2";
        await MergeAsync(node, issued, merged);
        await node.Settled();

        c.Redis.Fields().Should().BeEquivalentTo(Fields(merged));
        Held(node).Should().BeNull();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(Fields(merged));
    }

    [Theory]
    [MemberData(nameof(Sends))]
    public async Task Two_background_merges_over_a_hash_the_shared_tier_lost_leave_none_of_its_fields(Sent sent)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent);
        await SetAsync(node, Replace, null, "f0");
        c.Redis.Remove(Key).Should().BeTrue();
        var held = new TaskCompletionSource();
        node.Inner.AfterWrite = fields => fields.ContainsKey("f1") ? held.Task : null;

        await SetAsync(node, Merge, InBackground, "f1");
        await SetAsync(node, Merge, InBackground, "f2");
        Held(node).Should().BeEquivalentTo(Fields("f0", "f1", "f2"));
        held.SetResult();
        await node.Settled();

        c.Redis.Fields().Should().BeEquivalentTo(Fields("f1", "f2"));
        Held(node).Should().BeNull();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(c.Redis.Fields());
    }

    [Theory]
    [MemberData(nameof(SendsAndIssues))]
    public async Task A_merge_over_a_hash_the_shared_tier_holds_keeps_its_other_fields(Sent sent, Issued issued)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent);
        await SetAsync(node, Replace, null, "f0", "f1");
        var reads = node.InnerReads;

        await MergeAsync(node, issued, "f2");
        await node.Settled();

        c.Redis.Fields().Should().BeEquivalentTo(Fields("f0", "f1", "f2"));
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(c.Redis.Fields());
        node.InnerReads.Should().Be(reads);
    }

    [Theory]
    [MemberData(nameof(IssuesBothWays))]
    public async Task An_uncounted_merge_asks_whether_it_found_a_hash_only_over_a_held_copy(Issued issued, bool holds)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, Sent.Uncounted);
        c.Redis.Write(Key, Fields("f0"), Replace, default, counted: false);
        if (holds)
        {
            await node.Cache.GetAsync<string>(Key, Ct);
        }

        var (writes, asked) = (node.Inner.PlainWrites, node.Inner.AskedMerges);

        await MergeAsync(node, issued, "f1");
        await node.Settled();

        node.Inner.PlainWrites.Should().Be(writes + 1);
        node.Inner.AskedMerges.Should().Be(asked + (holds ? 1 : 0));
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(Fields("f0", "f1"));
    }

    [Theory]
    [InlineData(Issued.Awaited)]
    [InlineData(Issued.Many)]
    public async Task A_copy_that_comes_after_a_merge_was_sent_without_asking_goes_when_it_lands(Issued issued)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = c.Add("a", peerFieldUpdates: false);
        c.Redis.Write(Key, Fields("f0"), Replace, default, counted: false);
        var landing = new TaskCompletionSource();
        node.Inner.AfterWrite = _ => landing.Task;
        var merging = MergeAsync(node, issued, "f1");

        // Put there by hand: the cache keeps no read of the key while a write of it is in flight.
        node.Local.Set(Key, new CacheEntryFactory().Create<IDictionary<string, string?>>(Fields("f0"), Now.AddHours(1)));
        landing.SetResult();
        await merging;

        node.Inner.AskedMerges.Should().Be(0);
        Held(node).Should().BeNull();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(Fields("f0", "f1"));
    }

    [Theory]
    [MemberData(nameof(Sends))]
    public async Task A_background_merge_whose_copy_left_before_it_was_sent_leaves_the_next_read_to_the_shared_tier(Sent sent)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent);
        await SetAsync(node, Replace, null, "f0");
        var held = new TaskCompletionSource();
        node.Inner.AfterWrite = fields => fields.ContainsKey("before") ? held.Task : null;
        await SetAsync(node, Merge, InBackground, "before");
        await SetAsync(node, Merge, InBackground, "f1");
        var asked = node.Inner.AskedMerges;

        node.Local.Remove(Key);
        held.SetResult();
        await node.Settled();

        node.Inner.AskedMerges.Should().Be(asked);
        Held(node).Should().BeNull();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(Fields("f0", "before", "f1"));
    }

    [Theory]
    [MemberData(nameof(Issues))]
    public async Task A_peers_update_added_to_a_copy_with_fields_of_a_failed_merge_leaves_none_of_them_after_the_next_merge(Issued issued)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var (node, other) = (await StartAsync(c, Sent.Counted), c.Add("b"));
        await SetAsync(node, Replace, null, "base");
        c.AutoDeliver = false;
        await SetAsync(other, Merge, null, "peer");
        await SetAsync(node, Merge, null, "own");
        node.Inner.Refuses = true;
        await SetAsync(node, Merge, InBackground, "f0");
        await node.Settled();
        node.Inner.Refuses = false;

        // The peer's write came before the node's own: its event fills the gap, short of the merge that failed.
        c.Deliver(node, other.Published[^1]);
        Held(node).Should().BeEquivalentTo(Fields("base", "peer", "own", "f0"));

        await MergeAsync(node, issued, "f1");
        await node.Settled();

        c.Redis.Fields().Should().BeEquivalentTo(Fields("base", "peer", "own", "f1"));
        Held(node).Should().BeNull();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(c.Redis.Fields());
    }

    [Theory]
    [MemberData(nameof(SendsAndIssuesBothWays))]
    public async Task A_peers_refresh_of_a_copy_with_fields_of_a_failed_merge_leaves_none_of_them_after_the_next_merge(Sent sent, Issued issued, bool metadata)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var (node, other) = (await StartAsync(c, sent), c.Add("b", peerFieldUpdates: sent == Sent.Counted));
        await SetAsync(node, Replace, null, "base");
        node.Inner.Refuses = true;
        await SetAsync(node, Merge, InBackground, "f0");
        await node.Settled();
        node.Inner.Refuses = false;
        var before = Entry(node);

        (metadata
            ? await other.Cache.SetMetadataAsync<string>(Key, new Dictionary<string, string?> { ["m"] = "1" }, Ct)
            : await other.Cache.RefreshAsync<string>(Key, TimeSpan.FromHours(2), policy: null, Ct)).Should().BeTrue();
        Entry(node).Should().NotBeNull().And.NotBeSameAs(before, "the event makes the entry anew");
        Held(node).Should().BeEquivalentTo(Fields("base", "f0"));

        await MergeAsync(node, issued, "f1");
        await node.Settled();

        c.Redis.Fields().Should().BeEquivalentTo(Fields("base", "f1"));
        Held(node).Should().BeNull();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(c.Redis.Fields());
    }

    [Theory]
    [MemberData(nameof(Sends))]
    public async Task A_peers_refresh_beside_a_merge_that_fails_leaves_no_copy_with_its_fields(Sent sent)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var (node, other) = (await StartAsync(c, sent), c.Add("b", peerFieldUpdates: sent == Sent.Counted));
        await SetAsync(node, Replace, null, "base");
        var held = new TaskCompletionSource();
        node.Inner.Refusing = static fields => fields.ContainsKey("f0");
        node.Inner.AfterWrite = fields => fields.ContainsKey("before") ? held.Task : null;
        await SetAsync(node, Merge, InBackground, "before");
        await SetAsync(node, Merge, InBackground, "f0");

        (await other.Cache.RefreshAsync<string>(Key, TimeSpan.FromHours(2), policy: null, Ct)).Should().BeTrue();
        held.SetResult();
        await node.Settled();
        await SetAsync(node, Merge, null, "f1");

        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(Fields("base", "before", "f1"));
    }

    [Theory]
    [MemberData(nameof(Sends))]
    public async Task A_refresh_told_after_the_merge_under_the_copy_failed_leaves_none_of_its_fields_after_the_next_merge(Sent sent)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        LateToken token = null!;
        c.Tokens = new TestChangeTokenFactory((_, _) => token = new LateToken());
        var node = await StartAsync(c, sent);
        await SetAsync(node, Replace, null, "base");
        var held = new TaskCompletionSource();
        node.Inner.Refusing = static fields => fields.ContainsKey("f0");
        node.Inner.AfterWrite = fields => fields.ContainsKey("before") ? held.Task : null;
        await SetAsync(node, Merge, InBackground, "before");
        await SetAsync(node, Merge, InBackground, "f0");

        // Changed already, so the copy is not found when its merge fails, and not told yet.
        var changed = token;
        changed.Expiration = Now.AddHours(2);
        held.SetResult();
        await node.Settled();
        changed.Tell();
        Held(node).Should().BeEquivalentTo(Fields("base", "before", "f0"), "the refresh makes the entry anew");

        await SetAsync(node, Merge, null, "f1");

        c.Redis.Fields().Should().BeEquivalentTo(Fields("base", "before", "f1"));
        Held(node).Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(SendsAndIssues))]
    public async Task A_copy_read_again_after_a_failed_merge_is_the_hash_and_stays(Sent sent, Issued issued)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var (node, other) = (await StartAsync(c, sent), c.Add("b", peerFieldUpdates: sent == Sent.Counted));
        await SetAsync(node, Replace, null, "base");
        node.Inner.Refuses = true;
        await SetAsync(node, Merge, InBackground, "f0");
        await node.Settled();
        node.Inner.Refuses = false;

        // Whole, so the node takes it by a read of the hash.
        await SetAsync(other, Replace, null, "peer");
        await node.Settled();
        Held(node).Should().BeEquivalentTo(Fields("peer"));
        var reads = node.InnerReads;

        await MergeAsync(node, issued, "f1");
        await node.Settled();

        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(Fields("peer", "f1"));
        node.InnerReads.Should().Be(reads);
    }

    [Theory]
    [MemberData(nameof(SendsAndIssues))]
    public async Task A_merge_the_shared_tier_refuses_leaves_the_local_copy_until_one_lands(Sent sent, Issued issued)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent);
        await SetAsync(node, Replace, null, "f0");
        c.Redis.Remove(Key).Should().BeTrue();
        node.Inner.Refuses = true;
        var reads = node.InnerReads;

        await MergeAsync(node, issued, "f1");
        await node.Settled();

        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(issued == Issued.Background ? Fields("f0", "f1") : Fields("f0"));
        node.InnerReads.Should().Be(reads);

        node.Inner.Refuses = false;
        await MergeAsync(node, issued, "f2");
        await node.Settled();

        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(Fields("f2"));
    }

    [Theory]
    [MemberData(nameof(Sends))]
    public async Task A_fill_that_gives_way_to_an_awaited_write_is_dropped_at_once(Sent sent)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent);
        var held = new TaskCompletionSource();
        node.Inner.Sending = removal => removal ? held.Task : null;
        var removing = node.Cache.RemoveAsync<string>(Key, Ct).AsTask();
        await FirstAsync(node, First.Fill);
        var writing = SetAsync(node, Replace, null, "f1");

        node.Inner.Refuses = true;
        held.SetResult();
        await Task.WhenAll(removing, writing);
        await node.Settled();

        Held(node).Should().BeNull("the awaited write may have landed although its reply was lost");
    }

    [Theory]
    [MemberData(nameof(Sends))]
    public async Task A_fill_that_gives_way_is_dropped_with_the_merge_over_it(Sent sent)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent);
        var held = new TaskCompletionSource();
        node.Inner.Sending = removal => removal ? held.Task : null;
        var removing = node.Cache.RemoveAsync<string>(Key, Ct).AsTask();
        await FirstAsync(node, First.Fill);
        await SetAsync(node, Merge, InBackground, "f1");
        node.Inner.Refusing = static fields => fields.ContainsKey("f1");
        node.Inner.AfterWrite = static _ => Task.FromException(new TimeoutException("the reply was lost"));
        var writing = SetAsync(node, Replace, null, "f2");

        held.SetResult();
        await Task.WhenAll(removing, writing);
        await node.Settled();

        c.Redis.Fields().Should().BeEquivalentTo(Fields("f2"));
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(Fields("f2"));
    }

    [Theory]
    [MemberData(nameof(Sends))]
    public async Task A_whole_background_write_after_a_merge_over_a_lost_hash_stays(Sent sent)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent);
        await SetAsync(node, Replace, null, "f0");
        c.Redis.Remove(Key).Should().BeTrue();
        var held = new TaskCompletionSource();
        node.Inner.AfterWrite = fields => fields.ContainsKey("f1") ? held.Task : null;
        var reads = node.InnerReads;

        await SetAsync(node, Merge, InBackground, "f1");
        await SetAsync(node, Replace, InBackground, "f2");
        held.SetResult();
        await node.Settled();

        c.Redis.Fields().Should().BeEquivalentTo(Fields("f2"));
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(Fields("f2"));
        node.InnerReads.Should().Be(reads);
    }

    [Theory]
    [MemberData(nameof(SendsAndIssues))]
    public async Task A_merge_that_lands_after_an_awaited_fill_failed_leaves_no_field_of_it(Sent sent, Issued issued)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent);
        node.Inner.Refuses = true;
        await node.Cache.GetOrAddAsync<string>(Key, static _ => Task.FromResult<IDictionary<string, string?>>(Fields("f0")), policy: null, Ct);
        Held(node).Should().BeEquivalentTo(Fields("f0"));
        node.Inner.Refuses = false;

        c.Redis.Write(Key, Fields("old", "f1"), Replace, default, counted: sent == Sent.Counted);
        await MergeAsync(node, issued, "f1");
        await node.Settled();

        Held(node).Should().BeNull();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(Fields("old", "f1"));
    }

    [Theory]
    [MemberData(nameof(SendsAndIssuesBothWays))]
    public async Task A_merge_that_lands_after_a_write_made_while_disconnected_leaves_no_field_of_it(Sent sent, Issued issued, bool whole)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = c.Add("a", peerFieldUpdates: sent == Sent.Counted, monitorsConnection: true);
        node.Inner.IsConnected = false;
        await SetAsync(node, whole ? Replace : Merge, null, "f0");
        Held(node).Should().BeEquivalentTo(Fields("f0"));
        node.Inner.IsConnected = true;
        Held(node).Should().BeEquivalentTo(Fields("f0"), "the node does not clear its copies as it reconnects");

        c.Redis.Write(Key, Fields("old", "f1"), Replace, default, counted: sent == Sent.Counted);
        await MergeAsync(node, issued, "f1");
        await node.Settled();

        Held(node).Should().BeNull();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(Fields("old", "f1"));
    }

    [Theory]
    [MemberData(nameof(LateMerges))]
    public async Task A_merge_that_lands_late_leaves_a_newer_write_that_did_not_until_the_next_one_lands(Sent sent, Issued issued, bool whole, bool existed)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent, monitored: true);
        await SetAsync(node, Replace, null, "f0");
        if (!existed)
        {
            c.Redis.Remove(Key).Should().BeTrue();
        }

        var (merging, reply) = await SendAsync(node, issued, Fields("f1"));
        node.Inner.IsConnected = false;
        await SetAsync(node, whole ? Replace : Merge, null, "later");
        reply.SetResult();
        await merging;
        await node.Settled();

        var reads = node.InnerReads;
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(whole ? Fields("later") : Fields("f0", "f1", "later"));
        node.InnerReads.Should().Be(reads);

        node.Inner.IsConnected = true;
        await MergeAsync(node, issued, "f2");
        await node.Settled();

        Held(node).Should().BeNull("that write is older than the merge which has landed now");
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(existed ? Fields("f0", "f1", "f2") : Fields("f1", "f2"));
    }

    [Theory]
    [MemberData(nameof(SendsAndIssues))]
    public async Task A_merge_that_lands_late_gives_way_only_in_the_fields_a_newer_write_wrote(Sent sent, Issued issued)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent, monitored: true);
        await SetAsync(node, Replace, null, "f0", "f1", "f2");
        node.Inner.IsConnected = false;
        await MergeAsync(node, issued, new() { ["f1"] = "before", ["f2"] = "before" }, null);
        node.Inner.IsConnected = true;

        var (merging, reply) = await SendAsync(node, issued, new() { ["f1"] = "merged", ["f2"] = "merged" });
        node.Inner.IsConnected = false;
        await MergeAsync(node, issued, new() { ["f2"] = "later" }, null, Merge with { ExpireTime = Now.AddDays(30) });
        reply.SetResult();
        await merging;
        await node.Settled();

        Held(node).Should().BeEquivalentTo(new Dictionary<string, string?> { ["f0"] = "f0", ["f1"] = "merged", ["f2"] = "later" });
        Entry(node)!.Expiration.Should().Be(Now.AddDays(30), "the newer write set it");
    }

    [Theory]
    [MemberData(nameof(IssuesBothWays))]
    public async Task What_a_merge_that_landed_late_leaves_lives_no_longer_than_the_copy_it_found(Issued issued, bool customEntries)
    {
        var clock = new ManualTimeProvider(Now);
        using var c = new PeerCluster(clock);
        var node = c.Add("a", peerFieldUpdates: false, monitorsConnection: true, entries: customEntries ? new TestCacheEntryFactory() : null);
        await SetAsync(node, Replace, null, "f0");
        var policy = new CachePolicy { BackgroundDistributedWrite = issued == Issued.Background, LocalExpiration = TimeSpan.FromMinutes(10), LocalExpirationDisconnected = TimeSpan.FromMinutes(1) };

        var (merging, reply) = await SendAsync(node, issued, Fields("f1"), policy);
        node.Inner.IsConnected = false;
        await SetAsync(node, Merge, policy, "later");
        clock.Advance(TimeSpan.FromSeconds(40));
        reply.SetResult();
        await merging;
        await node.Settled();
        Held(node).Should().ContainKeys("f1", "later");
        clock.Advance(TimeSpan.FromSeconds(19));
        Held(node).Should().ContainKeys("f1", "later");

        clock.Advance(TimeSpan.FromSeconds(1));

        Held(node).Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(LateMerges))]
    public async Task A_merge_that_lands_late_gives_way_to_the_metadata_of_a_newer_write(Sent sent, Issued issued, bool whole, bool described)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent, monitored: true);
        await SetAsync(node, Replace, null, "f0");

        var (merging, reply) = await SendAsync(node, issued, Fields("f1"), options: Merge with { Metadata = Fields("merged") });
        node.Inner.IsConnected = false;
        var field = described ? "later" : "f1";
        await MergeAsync(node, issued, Fields(field), null, (whole ? Replace : Merge) with { Metadata = described ? Fields("later") : null });
        reply.SetResult();
        await merging;
        await node.Settled();

        Held(node).Should().BeEquivalentTo(whole ? Fields(field) : Fields([.. new[] { "f0", "f1", field }.Distinct()]));
        Entry(node)!.Metadata.Should().BeEquivalentTo(described ? Fields("later") : whole ? null : Fields("merged"));
    }

    [Fact]
    public async Task A_write_that_does_not_land_costs_no_copy_of_those_before_it()
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now)) { NoBroadcast = true };
        var node = c.Add("a", peerFieldUpdates: false, monitorsConnection: true);
        node.Inner.IsConnected = false;
        var costs = new List<long>();
        for (var i = 1; i <= 1000; i++)
        {
            var fields = Fields($"f{i}");
            var before = GC.GetAllocatedBytesForCurrentThread();
            var writing = node.Cache.SetAsync<string>(Key, fields, Merge, null, Ct);
            costs.Add(GC.GetAllocatedBytesForCurrentThread() - before);
            writing.IsCompletedSuccessfully.Should().BeTrue();
        }

        costs[^50..].Min().Should().BeLessThan(costs[9] * 4, "each write adds to what the others share");
    }

    [Theory]
    [InlineData(Issued.Awaited)]
    [InlineData(Issued.Many)]
    public async Task A_late_merge_whose_deadline_had_passed_takes_the_copy_with_it(Issued issued)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, Sent.Uncounted, monitored: true);
        await SetAsync(node, Replace, null, "f0");

        var (merging, reply) = await SendAsync(node, issued, Fields("f1"), options: Merge with { ExpireTime = Now.AddMinutes(-1) });
        node.Inner.IsConnected = false;
        await SetAsync(node, Merge, null, "later");
        reply.SetResult();
        await merging;

        Held(node).Should().BeNull("such a merge deletes the hash");
    }

    [Theory]
    [MemberData(nameof(Sends))]
    public async Task A_background_merge_that_fails_after_an_older_one_landed_stays_until_the_next_one_lands(Sent sent)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent);
        await SetAsync(node, Replace, null, "f0");
        node.Inner.Refusing = static fields => fields.ContainsKey("f2");

        var (merging, reply) = await SendAsync(node, Issued.Background, Fields("f1"));
        await SetAsync(node, Merge, InBackground, "f2");
        reply.SetResult();
        await merging;
        await node.Settled();
        Held(node).Should().BeEquivalentTo(Fields("f0", "f1", "f2"));

        await SetAsync(node, Merge, InBackground, "f3");
        await node.Settled();

        Held(node).Should().BeNull();
        c.Redis.Fields().Should().BeEquivalentTo(Fields("f0", "f1", "f3"));
    }

    [Theory]
    [MemberData(nameof(SendsAndIssues))]
    public async Task Writes_that_wait_in_the_queue_stand_where_they_were_issued(Sent sent, Issued issued)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent, monitored: true);
        await SetAsync(node, Replace, null, "f0");
        node.Inner.Refusing = static fields => fields.ContainsKey("f2");

        var (merging, reply) = await SendAsync(node, Issued.Background, Fields("f1"));
        await SetAsync(node, Merge, InBackground, "f2");
        var waiting = MergeAsync(node, issued, "f3");
        node.Inner.IsConnected = false;
        await SetAsync(node, Merge, null, "later");
        node.Inner.IsConnected = true;
        reply.SetResult();
        await Task.WhenAll(merging, waiting);
        await node.Settled();

        c.Redis.Fields().Should().BeEquivalentTo(Fields("f0", "f1", "f3"));
        Held(node).Should().BeEquivalentTo(Fields("f0", "f1", "f2", "f3", "later"), "each was issued before the last write, which did not land");

        await MergeAsync(node, issued, "f4");
        await node.Settled();

        Held(node).Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(Chains))]
    public async Task A_copy_with_a_merge_that_waits_stays_until_that_one_lands(Sent sent, int merges, bool lost, bool lands)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent);
        await SetAsync(node, Replace, null, "f0");
        if (lost)
        {
            node.Inner.Refuses = true;
            await SetAsync(node, Merge, InBackground, "lost");
            await node.Settled();
            node.Inner.Refuses = false;
        }
        else
        {
            c.Redis.Remove(Key).Should().BeTrue();
        }

        var names = Enumerable.Range(1, merges).Select(static i => $"f{i}").ToArray();
        var (merging, first) = await SendAsync(node, Issued.Background, Fields(names[0]));
        var (answering, last) = (new TaskCompletionSource(), new TaskCompletionSource());
        node.Inner.AfterWrite = fields =>
        {
            if (!fields.ContainsKey(names[^1]))
            {
                return null;
            }

            answering.SetResult();
            return last.Task;
        };
        foreach (var name in names[1..])
        {
            await SetAsync(node, Merge, InBackground, name);
        }

        var held = Fields([.. names, "f0", .. lost ? ["lost"] : Array.Empty<string>()]);
        var reads = node.InnerReads;
        first.SetResult();
        await merging;
        await answering.Task.WaitAsync(Ct);
        var read = await node.Cache.GetAsync<string>(Key, Ct);
        reads = node.InnerReads - reads;

        // Before any check: a reply still out would keep the node from closing.
        if (lands)
        {
            last.SetResult();
        }
        else
        {
            last.SetException(new TimeoutException("the reply was lost"));
        }

        await node.Settled();
        read.Should().BeEquivalentTo(held, "the last merge was not answered yet");
        reads.Should().Be(0);
        if (!lands)
        {
            Held(node).Should().BeEquivalentTo(held, "it is the fallback");
            await SetAsync(node, Merge, InBackground, "next");
            await node.Settled();
        }

        Held(node).Should().BeNull();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(c.Redis.Fields());
    }

    [Theory]
    [InlineData(Sent.Counted, false)]
    [InlineData(Sent.Counted, true)]
    [InlineData(Sent.Uncounted, false)]
    [InlineData(Sent.Uncounted, true)]
    public async Task A_copy_without_the_awaited_merge_that_waits_goes_at_once(Sent sent, bool overLimit)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = c.Add("a", options: new() { PeerFieldUpdates = sent == Sent.Counted, MaxBackgroundWrites = 1 });
        await SetAsync(node, Replace, InBackground, "f0");
        await node.Settled();
        c.Redis.Remove(Key).Should().BeTrue();

        var (merging, reply) = await SendAsync(node, Issued.Background, Fields("f1"));
        var (behind, last) = (new TaskCompletionSource(), new TaskCompletionSource());
        node.Inner.AfterWrite = _ =>
        {
            behind.SetResult();
            return last.Task;
        };
        var waiting = SetAsync(node, Merge, overLimit ? InBackground : null, "f2");
        var waited = !waiting.IsCompleted;
        reply.SetResult();
        await merging;
        await behind.Task.WaitAsync(Ct);
        var between = Held(node);
        last.SetResult();
        await waiting;
        await node.Settled();

        waited.Should().BeTrue();
        between.Should().BeNull();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(Fields("f1", "f2"));
    }

    [Theory]
    [MemberData(nameof(Sends))]
    public async Task A_whole_background_write_that_waits_takes_no_mark(Sent sent)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent);
        await SetAsync(node, Replace, null, "f0");
        c.Redis.Remove(Key).Should().BeTrue();

        var (merging, reply) = await SendAsync(node, Issued.Background, Fields("f1"));
        await SetAsync(node, Replace, InBackground, "f2");
        reply.SetResult();
        await merging;
        await node.Settled();
        await SetAsync(node, Merge, InBackground, "f3");
        await node.Settled();

        Held(node).Should().BeEquivalentTo(Fields("f2", "f3")).And.BeEquivalentTo(c.Redis.Fields());
    }

    [Fact]
    public async Task A_copy_that_only_a_peer_changed_since_the_merge_goes_at_once()
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var (node, other) = (await StartAsync(c, Sent.Counted), c.Add("b"));
        await SetAsync(node, Replace, null, "f0");
        c.AutoDeliver = false;
        await SetAsync(other, Merge, null, "peer");
        await SetAsync(node, Merge, null, "own");
        node.Inner.Refuses = true;
        await SetAsync(node, Merge, InBackground, "lost");
        await node.Settled();
        node.Inner.Refuses = false;

        var (merging, reply) = await SendAsync(node, Issued.Background, Fields("f1"));
        c.Deliver(node, other.Published[^1]);
        var between = Held(node);
        reply.SetResult();
        await merging;
        await node.Settled();

        between.Should().BeEquivalentTo(Fields("f0", "own", "lost", "peer", "f1"));
        Held(node).Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(Sends))]
    public async Task A_background_merge_of_another_type_drops_a_copy_with_fields_of_a_failed_one(Sent sent)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent);
        await SetAsync(node, Replace, null, "f0");
        node.Inner.Refuses = true;
        await SetAsync(node, Merge, InBackground, "f1");
        await node.Settled();
        Held(node).Should().BeEquivalentTo(Fields("f0", "f1"));
        node.Inner.Refuses = false;

        await node.Cache.SetAsync<int?>(Key, new Dictionary<string, int?> { ["f2"] = 2 }, Merge, InBackground, Ct);
        await node.Settled();

        c.Redis.Fields().Should().ContainKeys("f0", "f2").And.HaveCount(2);
        Held(node).Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(Sends))]
    public async Task A_copy_without_the_background_merge_that_waits_goes_at_once(Sent sent)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent);
        await SetAsync(node, Replace, null, "f0");
        c.Redis.Remove(Key).Should().BeTrue();
        node.Inner.Refusing = static fields => fields.ContainsKey("f2");

        var (merging, reply) = await SendAsync(node, Issued.Background, Fields("f1"));
        await node.Cache.SetAsync<int?>(Key, new Dictionary<string, int?> { ["f2"] = 2 }, Merge, InBackground, Ct);
        reply.SetResult();
        await merging;
        await node.Settled();

        Held(node).Should().BeNull("a merge of another type is not made over the copy");
    }

    [Theory]
    [MemberData(nameof(Issues))]
    public async Task A_memory_cache_that_throws_on_a_look_keeps_no_merge_from_the_shared_tier(Issued issued)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, Sent.Uncounted);
        await SetAsync(node, Replace, null, "f0");
        var (_, reply) = await SendAsync(node, Issued.Background, Fields("before"));
        var writing = MergeAsync(node, issued, "f1");
        var asked = node.Inner.AskedMerges;
        void Throw()
        {
            node.AfterLookup = Throw;
            throw new InvalidOperationException("the local tier is broken");
        }

        node.Published.Clear();
        node.AfterLookup = Throw;
        reply.SetResult();

        (await writing).Should().BeTrue();
        await node.Settled();
        node.AfterLookup = null;

        c.Redis.Fields().Should().BeEquivalentTo(Fields("f0", "before", "f1"));
        node.Inner.AskedMerges.Should().Be(asked + 1, "a copy may be held");
        node.Published.Should().HaveCount(2);
    }

    [Theory]
    [InlineData(Issued.Awaited)]
    [InlineData(Issued.Many)]
    public async Task A_merge_goes_on_after_a_look_that_threw(Issued issued)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, Sent.Uncounted);
        await SetAsync(node, Replace, null, "f0");
        node.Published.Clear();
        node.AfterLookup = static () => throw new InvalidOperationException("the local tier is broken");

        (await MergeAsync(node, issued, "f1")).Should().BeTrue();

        node.AfterLookup.Should().BeNull();
        Held(node).Should().BeEquivalentTo(Fields("f0", "f1")).And.BeEquivalentTo(c.Redis.Fields());
        node.Published.Should().ContainSingle();
    }

    [Theory]
    [MemberData(nameof(SendsAndIssues))]
    public async Task A_merge_that_landed_is_told_to_the_peers_although_the_copy_cannot_be_dropped(Sent sent, Issued issued)
    {
        var logger = new RecordedLogger();
        using var c = new PeerCluster(new ManualTimeProvider(Now)) { Logger = logger };
        var node = await StartAsync(c, sent);
        await SetAsync(node, Replace, null, "f0");
        c.Redis.Remove(Key).Should().BeTrue();
        node.Published.Clear();
        var refused = false;
        node.BeforeRemove = () =>
        {
            refused = true;
            throw new InvalidOperationException("the local tier is broken");
        };

        (await MergeAsync(node, issued, "f1")).Should().Be(issued == Issued.Background);
        await node.Settled();

        refused.Should().BeTrue();
        c.Redis.Fields().Should().BeEquivalentTo(Fields("f1"));
        node.Published.Should().ContainSingle();
        logger.Records.Should().ContainSingle(static r => r.Level == LogLevel.Warning).Which.Message.Should().StartWith("Unable to drop the local copy");
    }

    [Theory]
    [MemberData(nameof(Overtaken))]
    public async Task A_background_write_is_older_than_a_merge_that_took_its_place_before_the_local_write(Sent sent, Issued issued, bool whole)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent);
        await SetAsync(node, Replace, null, "f0");
        node.Inner.Refusing = static fields => fields.Values.Contains("lost");
        Task<bool>? merging = null;
        node.Cache.BackgroundIssued = _ => merging = MergeAsync(node, issued, new Dictionary<string, string?> { ["f1"] = "new" }, null);

        await node.Cache.SetAsync<string>(Key, new Dictionary<string, string?> { ["f1"] = "lost" }, whole ? Replace : Merge, InBackground, Ct);

        (await merging!).Should().BeTrue();
        await node.Settled();
        c.Redis.Fields().Should().HaveCount(2).And.Contain("f1", "new");
        Held(node).Should().BeNull();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(c.Redis.Fields());
    }

    [Theory]
    [MemberData(nameof(SendsBothWays))]
    public async Task A_background_write_is_older_than_a_merge_that_had_begun_but_took_its_place_behind_it(Sent sent, bool whole)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent);
        await SetAsync(node, Replace, InBackground, "f0");
        await node.Settled();
        node.Inner.Refusing = static fields => fields.Values.Contains("lost");
        IDictionary<string, string?>? stored = null;
        node.BeforeSubscribe = () =>
        {
            // The merge attaches the topic before it goes to the queue.
            stored = c.Redis.Fields();
            node.Cache.SetAsync<string>(Key, new Dictionary<string, string?> { ["f1"] = "lost" }, whole ? Replace : Merge, InBackground, Ct).AsTask().IsCompletedSuccessfully.Should().BeTrue();
        };

        (await MergeAsync(node, Issued.Awaited, new Dictionary<string, string?> { ["f1"] = "new" }, null)).Should().BeTrue();

        await node.Settled();
        stored.Should().BeEquivalentTo(Fields("f0"), "the merge was not sent yet");
        c.Redis.Fields().Should().HaveCount(2).And.Contain("f1", "new");
        Held(node).Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(SendsAndIssues))]
    public async Task A_merge_that_lands_late_gives_way_to_no_fill_kept_while_disconnected(Sent sent, Issued issued)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent, monitored: true);
        var (merging, reply) = (Task.CompletedTask, new TaskCompletionSource());

        var generated = await node.Cache.GetOrAddAsync<string>(
            Key,
            async _ =>
            {
                (merging, reply) = await SendAsync(node, issued, new Dictionary<string, string?> { ["f1"] = "new" });
                node.Inner.IsConnected = false;
                return new Dictionary<string, string?> { ["f1"] = "old" };
            },
            policy: null,
            Ct);
        node.Inner.IsConnected = true;
        reply.SetResult();
        await merging;
        await node.Settled();

        generated.Should().Contain("f1", "old");
        Held(node).Should().BeNull("the fill was generated before the merge");
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(c.Redis.Fields()).And.Contain("f1", "new");
    }

    [Theory]
    [MemberData(nameof(SendsAndIssues))]
    public async Task A_copy_that_could_not_be_dropped_goes_with_the_next_merge(Sent sent, Issued issued)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent);
        await SetAsync(node, Replace, null, "f0");
        c.Redis.Remove(Key).Should().BeTrue();
        node.BeforeRemove = static () => throw new InvalidOperationException("the local tier is broken");
        await MergeAsync(node, issued, "f1");
        await node.Settled();
        Held(node).Should().ContainKey("f0", "the removal failed");

        await MergeAsync(node, issued, "f2");
        await node.Settled();

        Held(node).Should().BeNull();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(c.Redis.Fields()).And.HaveCount(2);
    }

    [Fact]
    public async Task A_copy_a_peer_changed_that_could_not_be_dropped_goes_with_the_next_merge()
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var (node, other) = (await StartAsync(c, Sent.Counted), c.Add("b"));
        await SetAsync(node, Replace, null, "f0");
        c.AutoDeliver = false;
        await SetAsync(other, Merge, null, "peer");
        await SetAsync(node, Merge, null, "own");
        c.Redis.Remove(Key).Should().BeTrue();
        var (merging, reply) = await SendAsync(node, Issued.Background, Fields("f1"));
        c.Deliver(node, other.Published[^1]);
        node.BeforeRemove = static () => throw new InvalidOperationException("the local tier is broken");
        reply.SetResult();
        await merging;
        await node.Settled();
        Held(node).Should().BeEquivalentTo(Fields("f0", "own", "peer", "f1"), "the removal failed");

        await MergeAsync(node, Issued.Awaited, "f2");

        c.Redis.Fields().Should().BeEquivalentTo(Fields("f1", "f2"));
        Held(node).Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(SendsAndWaits))]
    public async Task Merges_that_overlapped_are_told_to_the_peers_although_a_look_threw(Sent sent, Issued issued)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent);
        await SetAsync(node, Replace, null, "f0");
        node.Published.Clear();
        var (first, firstReply) = await SendAsync(node, issued, Fields("f1"));
        var (second, secondReply) = await SendAsync(node, issued, Fields("f2"));
        node.AfterLookup = static () => throw new InvalidOperationException("the local tier is broken");
        firstReply.SetResult();
        var written = await (Task<bool>)first;
        var (looked, held) = (node.AfterLookup is null, Held(node));
        secondReply.SetResult();

        (written, await (Task<bool>)second).Should().Be((true, true));
        looked.Should().BeTrue();
        held.Should().BeNull("the copy may be marked");
        node.Published.Should().HaveCount(2);
    }

    [Theory]
    [MemberData(nameof(Sends))]
    public async Task A_background_merge_that_landed_apart_drops_the_copy_although_a_look_threw(Sent sent)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent);
        await SetAsync(node, Replace, null, "f0");
        c.Redis.Remove(Key).Should().BeTrue();
        node.Published.Clear();
        var (merging, reply) = await SendAsync(node, Issued.Background, Fields("f1"));
        node.AfterLookup = static () => throw new InvalidOperationException("the local tier is broken");
        reply.SetResult();
        await merging;
        await node.Settled();

        node.AfterLookup.Should().BeNull();
        node.Published.Should().ContainSingle();
        Held(node).Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(Sends))]
    public async Task A_copy_with_a_merge_that_waits_is_dropped_when_it_cannot_be_marked(Sent sent)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent);
        await SetAsync(node, Replace, null, "f0");
        c.Redis.Remove(Key).Should().BeTrue();
        var (merging, reply) = await SendAsync(node, Issued.Background, Fields("f1"));
        await SetAsync(node, Merge, InBackground, "f2");
        node.AfterLookup = () => node.AfterLookup = static () => throw new InvalidOperationException("the local tier is broken");
        reply.SetResult();
        await merging;
        await node.Settled();

        node.AfterLookup.Should().BeNull();
        c.Redis.Fields().Should().BeEquivalentTo(Fields("f1", "f2"));
        Held(node).Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(Sends))]
    public async Task A_copy_over_a_failed_background_merge_is_dropped_when_it_cannot_be_marked(Sent sent)
    {
        using var c = new PeerCluster(new ManualTimeProvider(Now));
        var node = await StartAsync(c, sent);
        await SetAsync(node, Replace, null, "f0");
        var refused = new TaskCompletionSource();
        node.Inner.AfterWrite = _ =>
        {
            node.Inner.AfterWrite = null;
            return refused.Task;
        };
        await SetAsync(node, Merge, InBackground, "f1");
        await SetAsync(node, Merge, InBackground, "f2");

        // Redis did not keep it, and its reply is a failure.
        c.Redis.RemoveFields(c.Redis.Key(), ["f1"]);
        node.AfterLookup = static () => throw new InvalidOperationException("the local tier is broken");
        refused.SetException(new TimeoutException("the reply was lost"));
        await node.Settled();

        node.AfterLookup.Should().BeNull();
        c.Redis.Fields().Should().BeEquivalentTo(Fields("f0", "f2"));
        Held(node).Should().BeNull();
    }

    // Past the first background write: before it, one beside an awaited write is done in the foreground.
    private static async Task<PeerCluster.Node> StartAsync(PeerCluster c, Sent sent, bool monitored = false)
    {
        var node = c.Add("a", peerFieldUpdates: sent == Sent.Counted, monitorsConnection: monitored);
        await SetAsync(node, Replace, InBackground, "warm");
        await node.Settled();
        await node.Cache.RemoveAsync<string>(Key, Ct);
        return node;
    }

    private static async Task FirstAsync(PeerCluster.Node node, First first)
    {
        if (first == First.Fill)
        {
            await node.Cache.GetOrAddAsync<string>(Key, static _ => Task.FromResult<IDictionary<string, string?>>(Fields("f0")), InBackground, Ct);
            return;
        }

        await SetAsync(node, first == First.Set ? Replace : Merge, InBackground, "f0");
    }

    /// <summary>Sends a merge that lands at once; its reply comes when told.</summary>
    private static async Task<(Task Merging, TaskCompletionSource Reply)> SendAsync(PeerCluster.Node node, Issued issued, Dictionary<string, string?> fields, CachePolicy? policy = null, HashCacheEntryOptions? options = null)
    {
        var (sent, reply) = (new TaskCompletionSource(), new TaskCompletionSource());
        node.Inner.AfterWrite = _ =>
        {
            node.Inner.AfterWrite = null;
            sent.SetResult();
            return reply.Task;
        };
        var merging = MergeAsync(node, issued, fields, policy, options);
        await sent.Task.WaitAsync(Ct);
        return (merging, reply);
    }

    private static Task<bool> MergeAsync(PeerCluster.Node node, Issued issued, params string[] fields) => MergeAsync(node, issued, Fields(fields), null);

    private static async Task<bool> MergeAsync(PeerCluster.Node node, Issued issued, Dictionary<string, string?> fields, CachePolicy? policy, HashCacheEntryOptions? options = null)
    {
        if (issued == Issued.Many)
        {
            return (await node.Cache.SetManyAsync<string>([new(Key, fields)], options ?? Merge, policy, Ct)).Count == 0;
        }

        return await node.Cache.SetAsync<string>(Key, fields, options ?? Merge, policy ?? (issued == Issued.Background ? InBackground : null), Ct);
    }

    private static async Task SetAsync(PeerCluster.Node node, HashCacheEntryOptions options, CachePolicy? policy, params string[] fields) =>
        await node.Cache.SetAsync<string>(Key, Fields(fields), options, policy, Ct);

    private static Dictionary<string, string?> Fields(params string[] fields) => fields.ToDictionary(static f => f, static f => (string?)f);

    private static ICacheEntry<IDictionary<string, string?>>? Entry(PeerCluster.Node node) => node.Local.TryGetValue(Key, out ICacheEntry<IDictionary<string, string?>>? held) ? held : null;

    private static IDictionary<string, string?>? Held(PeerCluster.Node node) => Entry(node)?.Value;

    /// <summary>A token that has changed for whoever looks at it from the moment it has an expiration, and calls back only when told to.</summary>
    private sealed class LateToken : ICacheChangeToken
    {
        private readonly List<(Action<object?> Callback, object? State)> _callbacks = [];

        public IDictionary<string, string?>? Metadata => null;

        public bool MetadataHasChanged => false;

        public DateTimeOffset? Expiration { get; set; }

        public string? TransportId => null;

        public bool HasChanged => Expiration is not null;

        public bool ActiveChangeCallbacks => true;

        public IDisposable RegisterChangeCallback(Action<object?> callback, object? state)
        {
            _callbacks.Add((callback, state));
            return Substitute.For<IDisposable>();
        }

        public void Tell()
        {
            foreach (var (callback, state) in _callbacks.ToArray())
            {
                callback(state);
            }
        }
    }
}
