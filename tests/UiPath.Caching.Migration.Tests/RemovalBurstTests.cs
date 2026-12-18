using System.Text;
using Microsoft.Extensions.Logging.Abstractions;

namespace UiPath.Caching.Migration.Tests;

/// <summary>The removals of a burst, one cache's keys that wait for the same send, as the router sends them and a node reads them.</summary>
public sealed class RemovalBurstTests : RouterTestBase
{
    private static readonly TopicKey DirectTopic = new("Item");

    /// <summary>The direct topic's name as the bus sees it: a topic key keeps names in lower case.</summary>
    private static readonly string Direct = DirectTopic.Name;

    private string RouterTopic => new TopicKey($"router:{CacheName}").Name;

    [Fact]
    public async Task A_burst_costs_the_first_key_alone_and_one_merged_entry_for_the_keys_that_arrived_while_it_was_in_flight()
    {
        var node = NewNode();
        string[] keys = [.. Enumerable.Range(1, 9).Select(i => $"k{i}")];

        var burst = await HoldAsync(node, "k0", keys);
        await burst.ReleaseAsync();

        var entries = Entries(RouterTopic);
        // The removal in flight went alone and the nine that waited went together.
        entries.Select(e => e.Type).Should().Equal(KnownEventTypes.CacheRemoved, KnownEventTypes.TopicInvalidated);
        Named(entries[0]).Should().Equal("k0");
        Named(entries[1]).Should().BeEquivalentTo(keys);
        entries.SelectMany(Named).Should().BeEquivalentTo(keys.Prepend("k0"), "every key is named, and none twice");
    }

    [Fact]
    public async Task A_removal_that_arrives_while_a_merged_entry_is_being_sent_waits_for_the_next_send()
    {
        var node = NewNode();
        var first = await HoldAsync(node, "k0", ["a", "b"]);
        var second = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Bus.Hold = second;

        first.Hold.SetResult();
        await SpinAsync(() => Bus.Attempts >= 2);
        var late = node.Cache.RemoveAsync("late", Ct).AsTask();
        await SpinAsync(() => node.Cache.Removals!.Waiting > 0);
        second.SetResult();
        await Task.WhenAll(first.Removals.Append(late)).WaitAsync(Ct);

        var entries = Entries(RouterTopic);
        entries.Select(Named).Should().SatisfyRespectively(
            lone => lone.Should().Equal("k0"),
            merged => merged.Should().BeEquivalentTo(["a", "b"]),
            last => last.Should().Equal("late"));
        entries.Select(e => e.Type).Should().Equal(KnownEventTypes.CacheRemoved, KnownEventTypes.TopicInvalidated, KnownEventTypes.CacheRemoved);
    }

    [Fact]
    public async Task A_lone_removal_is_the_removal_event_it_always_was()
    {
        var node = NewNode();

        await node.Cache.RemoveAsync("k", Ct);

        var entry = Entries(RouterTopic).Should().ContainSingle().Subject;
        entry.Type.Should().Be(KnownEventTypes.CacheRemoved);
        entry.Key.Should().Be("k");
        entry.Data!.Properties.Should().BeNull("a lone removal carries nothing a node on an older build would not know");
    }

    [Fact]
    public async Task Removals_that_wait_for_the_same_send_are_one_topic_invalidation_that_names_its_keys()
    {
        var node = NewNode();

        var burst = await HoldAsync(node, "z", ["a", "b"]);
        await burst.ReleaseAsync();

        var merged = Entries(RouterTopic).Single(e => e.Type == KnownEventTypes.TopicInvalidated);
        merged.Key.Should().Be(KnownFieldNames.AllKeys);
        Named(merged).Should().BeEquivalentTo(["a", "b"]);
    }

    [Fact]
    public async Task With_a_direct_peer_topic_that_topic_still_gets_one_removal_event_per_key()
    {
        var node = NewNode(directTopic: DirectTopic);
        string[] keys = [.. Enumerable.Range(1, 9).Select(i => $"k{i}")];

        var burst = await HoldAsync(node, "k0", keys, heldAttempts: 2);
        await burst.ReleaseAsync();

        var direct = Entries(Direct);
        direct.Should().OnlyContain(e => e.Type == KnownEventTypes.CacheRemoved);
        direct.Select(e => e.Key).Should().BeEquivalentTo(keys.Prepend("k0"), "one event per key, as before");
        var own = Entries(RouterTopic);
        own.Should().HaveCountLessThan(direct.Count, "the own topic merges and the direct topic does not");
        own.SelectMany(Named).Should().BeEquivalentTo(keys.Prepend("k0"));
    }

    [Fact]
    public async Task A_merged_publish_that_failed_reports_every_key_to_the_retrier_which_sends_each_again()
    {
        var node = NewNode();
        string[] keys = [.. Enumerable.Range(1, 5).Select(i => $"k{i}")];

        var burst = await HoldAsync(node, "k0", keys);
        Bus.FailNext = 2;
        await burst.ReleaseAsync();
        Entries(RouterTopic).Should().BeEmpty("the lone removal and the merged entry both failed");

        await node.Cache.FlushAsync();

        Entries(RouterTopic).SelectMany(Named).Should().BeEquivalentTo(keys.Prepend("k0"), "the retrier sends each of the six keys again");
        Entries(RouterTopic).Should().OnlyContain(e => e.Type == KnownEventTypes.CacheRemoved);
    }

    [Fact]
    public async Task Sets_are_not_merged()
    {
        var node = NewNode();
        Bus.Hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var sets = Enumerable.Range(0, 4).Select(i => node.Cache.SetAsync($"k{i}", new Item("v"), default, Ct).AsTask()).ToArray();
        await SpinAsync(() => Bus.Attempts >= 4);
        Bus.Hold.SetResult();
        await Task.WhenAll(sets).WaitAsync(Ct);

        Entries(RouterTopic).Select(e => e.Type).Should().Equal(Enumerable.Repeat(KnownEventTypes.CacheSet, 4));
    }

    [Fact]
    public async Task A_peer_node_evicts_the_keys_of_a_merged_entry_and_keeps_its_other_entries()
    {
        var writer = NewNode();
        var peer = NewNode();
        string[] keys = ["a", "b", "c", "d"];
        foreach (var key in keys)
        {
            Store[key] = new Item(key);
            await peer.Cache.TryGetAsync(key, Ct);
            peer.IsLocal(key).Should().BeTrue();
        }

        var burst = await HoldAsync(writer, "z", ["a", "b"]);
        await burst.ReleaseAsync();

        Entries(RouterTopic).Should().Contain(e => e.Type == KnownEventTypes.TopicInvalidated, "the keys went as one entry");
        peer.IsLocal("a").Should().BeFalse();
        peer.IsLocal("b").Should().BeFalse();
        peer.IsLocal("c").Should().BeTrue("a merged entry names its keys and does not clear the cache");
        peer.IsLocal("d").Should().BeTrue();
    }

    [Fact]
    public async Task A_merged_entry_written_as_json_names_its_keys_and_is_read_back_into_evictions()
    {
        var node = NewNode();
        var burst = await HoldAsync(node, "z", ["a", "b"]);
        await burst.ReleaseAsync();
        var merged = Entries(RouterTopic).Single(e => e.Type == KnownEventTypes.TopicInvalidated);
        var formatter = new CacheEventFormatter();

        var bytes = formatter.Encode(merged);

        var json = Encoding.UTF8.GetString(bytes.Span);
        json.Should().Contain("\"Type\":\"TopicInvalidated\"").And.Contain("\"Key\":\"*\"").And.Contain("\"_removedKeys_\":[\"a\",\"b\"]");
        var log = new List<string>();
        var subject = new KeyedSubject<ICacheEvent>(NullLogger.Instance);
        subject.Subscribe(new PeerObserver(new Uri("urn:another-node"), key => log.Add($"evict:{key}"), () => log.Add("clear")));
        subject.OnNext(formatter.Decode(bytes)!);
        log.Should().Equal("evict:a", "evict:b");
    }

    private static string[] Named(ICacheEvent entry)
    {
        if (entry.Type == KnownEventTypes.TopicInvalidated && entry.Data?.Properties is { } properties && properties.TryGetValue(RemovalMerger.KeysProperty, out var list))
        {
            return (string[])list!;
        }

        return [entry.Key!];
    }

    private static async Task SpinAsync(Func<bool> condition)
    {
        // The bound only turns a condition that never comes true into a failure; it is not a delay.
        using var bound = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        bound.CancelAfter(TimeSpan.FromSeconds(20));
        while (!condition())
        {
            bound.Token.ThrowIfCancellationRequested();
            await Task.Yield();
        }
    }

    private List<ICacheEvent> Entries(string topic) => [.. Bus.Events.Where((_, i) => Bus.Topics[i] == topic)];

    /// <summary>Holds the publish of <paramref name="held"/> in flight, then removes <paramref name="keys"/> one after the other, each once it waits in the merger.</summary>
    private async Task<Burst> HoldAsync(TestNode node, string held, IReadOnlyList<string> keys, int heldAttempts = 1)
    {
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Bus.Hold = hold;
        var removals = new List<Task> { node.Cache.RemoveAsync(held, Ct).AsTask() };
        await SpinAsync(() => Bus.Attempts >= heldAttempts);
        foreach (var key in keys)
        {
            var waiting = node.Cache.Removals!.Waiting;
            removals.Add(node.Cache.RemoveAsync(key, Ct).AsTask());
            await SpinAsync(() => node.Cache.Removals!.Waiting > waiting);
        }

        return new Burst(hold, removals);
    }

    private sealed record Burst(TaskCompletionSource Hold, List<Task> Removals)
    {
        public async Task ReleaseAsync()
        {
            Hold.SetResult();
            await Task.WhenAll(Removals).WaitAsync(TestContext.Current.CancellationToken);
        }
    }
}
