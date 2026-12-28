using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary>Writes of one key that overlap in one node leave no local copy that differs from the shared tier, in whatever order their answers are handled.</summary>
public class OverlappingWriteTests
{
    private const string Key = "k";

    private static readonly DateTimeOffset Now = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly CachePolicy Background = new() { BackgroundDistributedWrite = true };
    private static readonly CachePolicy FailSafe = new() { FailSafeEnabled = true, FailSafeCooldown = TimeSpan.Zero };
    private static readonly HashCacheEntryOptions Merge = new(SetOption: HashCacheSetOption.HashReplace);
    private static readonly HashCacheEntryOptions Replace = new(SetOption: HashCacheSetOption.KeyReplace);

    public enum Write
    {
        Set,
        SetBatch,
        SetMany,
        TryAdd,
        Recorded,
        Fill,
    }

    public enum Later
    {
        Set,
        SetBatch,
        Remove,
        RemoveBatch,
        RemoveMany,
        Refresh,
    }

    public static MatrixTheoryData<Write, Later, bool> Pairs { get; } = new(Enum.GetValues<Write>(), Enum.GetValues<Later>(), [false, true]);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [MemberData(nameof(Pairs))]
    public async Task A_write_answered_after_a_later_one_of_the_node_is_not_kept(Write write, Later later, bool ordered)
    {
        using var c = new CachePeers(Clock());
        var node = await StartAsync(c, ordered);
        node.Inner.OnRefresh = static (_, _) => Task.FromResult(true);
        var held = new TaskCompletionSource();
        node.Inner.AfterWrite = held.Task;
        var early = WriteAsync(node, write, "earlier");
        early.IsCompleted.Should().BeFalse();
        node.Inner.AfterWrite = null;

        await LaterAsync(node, later);
        held.SetResult();
        await early;

        Held(node).Should().BeNull();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be(Stored(c));
        await KeepsALoneWriteAsync(node);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task A_removal_that_lands_after_a_write_begun_later_leaves_no_copy(bool fill, bool ordered)
    {
        using var c = new CachePeers(Clock());
        var node = await StartAsync(c, ordered);
        var held = new TaskCompletionSource();
        node.Inner.RemoveHold = held.Task;
        var removing = node.Cache.RemoveAsync<string>(Key, Ct).AsTask();
        await WriteAsync(node, fill ? Write.Fill : Write.Set, "written");

        held.SetResult();
        await removing;

        Stored(c).Should().BeNull();
        Held(node).Should().BeNull();
        await KeepsALoneWriteAsync(node);
    }

    [Fact]
    public async Task The_write_answered_first_is_not_kept_either_since_the_other_may_be_the_newer()
    {
        using var c = new CachePeers(Clock());
        var node = await StartAsync(c, ordered: false);
        var held = new TaskCompletionSource();
        node.Inner.BeforeWrite = held.Task;
        var late = WriteAsync(node, Write.Set, "later");
        node.Inner.BeforeWrite = null;
        await WriteAsync(node, Write.Set, "earlier");
        Held(node).Should().BeNull();

        held.SetResult();
        await late;

        Stored(c).Should().Be("later");
        Held(node).Should().BeNull();
    }

    [Fact]
    public async Task A_removal_that_overlaps_a_write_under_fail_safe_leaves_no_value_to_fall_back_to()
    {
        using var c = new CachePeers(Clock());
        var node = c.Add("a");
        await node.Cache.SetAsync(Key, "older", FailSafe, Ct);
        var held = new TaskCompletionSource();
        node.Inner.AfterWrite = held.Task;
        var early = node.Cache.SetAsync(Key, "earlier", FailSafe, Ct).AsTask();
        await node.Cache.RemoveAsync<string>(Key, Ct);
        held.SetResult();
        (await early).Should().BeTrue();

        var loading = async () => await node.Cache.GetOrAddAsync<string>(Key, static _ => throw new InvalidOperationException("source down"), FailSafe, Ct);

        await loading.Should().ThrowAsync<InvalidOperationException>();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_first_background_write_beside_an_awaited_one_leaves_no_older_copy(bool removal)
    {
        using var c = new CachePeers(Clock());
        var node = await StartAsync(c, ordered: false);
        var held = new TaskCompletionSource();
        node.Inner.AfterWrite = held.Task;
        node.Inner.RemoveHold = held.Task;
        var early = removal ? node.Cache.RemoveAsync<string>(Key, Ct).AsTask() : WriteAsync(node, Write.Set, "earlier");
        node.Inner.AfterWrite = null;

        await node.Cache.SetAsync(Key, "later", Background, Ct);
        await node.Settled();
        held.SetResult();
        await early;
        await node.Settled();

        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be(Stored(c));
        await KeepsALoneWriteAsync(node);
    }

    [Fact]
    public async Task What_a_background_write_kept_stays_beside_the_awaited_ones_before_it()
    {
        using var c = new CachePeers(Clock());
        var node = await StartAsync(c, ordered: true);
        var held = new TaskCompletionSource();
        node.Inner.AfterWrite = held.Task;
        var awaited = new[] { WriteAsync(node, Write.Set, "first"), WriteAsync(node, Write.Set, "second") };
        node.Inner.AfterWrite = null;
        await node.Cache.SetAsync(Key, "newest", Background, Ct);

        held.SetResult();
        await Task.WhenAll(awaited);
        await node.Settled();

        Stored(c).Should().Be("newest");
        Held(node).Should().Be("newest");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_write_beside_one_of_a_key_that_shares_its_lock_is_kept(bool ordered)
    {
        using var c = new CachePeers(Clock());
        var node = await StartAsync(c, ordered);
        await WriteAsync(node, Write.Set, "older");
        c.Store.Values.Should().ContainKey(Key);
        var neighbour = Enumerable.Range(0, 1_000_000).Select(static i => $"n{i}").First(n => BackgroundWrites.Stripe(n) == BackgroundWrites.Stripe(Key));
        var held = new TaskCompletionSource();
        node.Inner.AfterWrite = held.Task;
        var write = WriteAsync(node, Write.Set, "mine");
        node.Inner.AfterWrite = null;
        await node.Cache.SetAsync(neighbour, "other", Ct);
        await node.Cache.RemoveAsync<string>(neighbour, Ct);

        held.SetResult();
        await write;

        Held(node).Should().Be("mine");
    }

    [Fact]
    public async Task Writes_that_overlap_on_a_cache_without_a_shared_tier_are_kept()
    {
        await using var services = new ServiceCollection().AddSingleton<TimeProvider>(Clock()).AddCaching(static b => b.AddMemory()).BuildServiceProvider();
        var factory = services.GetRequiredService<ICacheFactory>();
        var strings = factory.CreateCache(KnownCacheProviderNames.InMemory);
        var hashes = factory.CreateHashCache(KnownCacheProviderNames.InMemory);
        var missing = 0;
        using var barrier = new Barrier(2);

        await Task.WhenAll(Task.Run(() => RaceAsync("0"), Ct), Task.Run(() => RaceAsync("1"), Ct));

        missing.Should().Be(0, "its entry is the only copy");

        async Task RaceAsync(string value)
        {
            for (var i = 0; i < 20_000; i++)
            {
                barrier.SignalAndWait(Ct);
                await strings.SetAsync(Key, value, Ct);
                await hashes.SetAsync<string>(Key, Fields(("f0", value)), Merge, Ct);
                barrier.SignalAndWait(Ct);
                if (await strings.GetAsync<string>(Key, Ct) is null || (await hashes.GetAsync<string>(Key, Ct)).Count == 0)
                {
                    Interlocked.Increment(ref missing);
                }
            }
        }
    }

    [Fact]
    public async Task A_key_given_twice_in_one_batch_is_one_write_and_kept()
    {
        using var c = new CachePeers(Clock());
        var node = await StartAsync(c, ordered: false);

        (await node.Cache.SetAsync<string>([new(Key, "one"), new("other", "x"), new(Key, "two")], Ct)).Should().BeTrue();

        Held(node).Should().Be("two");
        await KeepsALoneWriteAsync(node);
    }

    [Fact]
    public async Task A_read_after_the_first_removal_of_a_node_that_only_wrote_keeps_no_removed_value()
    {
        using var c = new CachePeers(Clock()) { NoBroadcast = true };
        var node = c.Add("a");
        await WriteAsync(node, Write.Set, "older");
        var held = new TaskCompletionSource();
        node.Inner.RemoveHold = held.Task;
        var removing = node.Cache.RemoveAsync<string>(Key, Ct).AsTask();
        await node.Cache.GetAsync<string>(Key, Ct);

        held.SetResult();
        await removing;

        Held(node).Should().BeNull();
    }

    [Theory]
    [InlineData(ChangeOutcome.Replaced, false)]
    [InlineData(ChangeOutcome.Replaced, true)]
    [InlineData(ChangeOutcome.Failed, false)]
    public async Task A_write_answered_after_a_set_if_changed_that_replaced_it_is_not_kept(ChangeOutcome outcome, bool background)
    {
        using var c = new CachePeers(Clock());
        var node = await StartAsync(c, ordered: background);
        var held = new TaskCompletionSource();
        node.Inner.AfterWrite = held.Task;
        var early = node.Cache.SetAsync(Key, "earlier", background ? Background : null, Ct).AsTask();
        await CachePeers.Until(() => Stored(c) == "earlier");
        if (outcome == ChangeOutcome.Failed)
        {
            // The compare-and-set landed, and its answer was lost.
            c.Store.WriteQuietly(Key, "later");
            node.Inner.ChangeGate = Task.FromResult(default(ChangeResult<string>));
        }

        (await node.Cache.SetIfChangedAsync(Key, "later", StringComparer.Ordinal, TimeSpan.FromHours(1), null, Ct)).Outcome.Should().Be(outcome);
        held.SetResult();
        await early;
        await node.Settled();

        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be("later");
    }

    [Fact]
    public async Task A_batch_drops_the_older_copy_of_a_key_after_one_that_could_not_be_kept()
    {
        var sizes = new RefusingSizes();
        using var c = new CachePeers(Clock());
        var node = c.Add("a", new InMemoryRedisCacheOptions { SizeLimit = 1_000, SizeProvider = sizes });
        await WriteAsync(node, Write.Set, "older");
        sizes.Refused = "refused";

        (await node.Cache.SetAsync<string>([new("first", "refused"), new(Key, "newer")], Ct)).Should().BeFalse();

        Held(node).Should().Be("newer");
    }

    [Theory]
    [InlineData(false, true, false)]
    [InlineData(false, true, true)]
    [InlineData(false, false, false)]
    [InlineData(false, false, true)]
    [InlineData(true, true, false)]
    [InlineData(true, true, true)]
    [InlineData(true, false, false)]
    [InlineData(true, false, true)]
    public async Task A_hash_write_answered_after_a_removal_is_not_kept(bool versioned, bool merges, bool fieldsOnly)
    {
        using var c = new PeerCluster(Clock());
        var node = await StartHashAsync(c, versioned);
        var held = new TaskCompletionSource();
        node.Inner.AfterWrite = _ => held.Task;
        var early = SetAsync(node, "f0", "earlier", merges ? Merge : Replace);
        node.Inner.AfterWrite = null;
        if (fieldsOnly)
        {
            await node.Cache.RemoveFieldsAsync<string>(Key, ["f0"], Ct);
        }
        else
        {
            await node.Cache.RemoveAsync<string>(Key, Ct);
        }

        held.SetResult();
        await early;

        HeldHash(node).Should().BeNull();
        await KeepsALoneHashWriteAsync(c, node);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_hash_write_begun_while_a_removal_waits_is_not_kept(bool versioned)
    {
        using var c = new PeerCluster(Clock());
        var node = await StartHashAsync(c, versioned);
        var held = new TaskCompletionSource();
        node.Inner.Sending = removal => removal ? held.Task : null;
        var removing = node.Cache.RemoveAsync<string>(Key, Ct).AsTask();
        await SetAsync(node, "f0", "written", Replace);

        held.SetResult();
        await removing;

        c.Redis.Fields().Should().BeNull();
        HeldHash(node).Should().BeNull();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_hash_filled_while_a_removal_waits_is_not_kept(bool versioned)
    {
        using var c = new PeerCluster(Clock());
        var node = c.Add("a", peerFieldUpdates: versioned);
        var held = new TaskCompletionSource();
        node.Inner.RemoveHold = held.Task;
        node.Inner.Sending = removal => removal ? held.Task : null;
        var removing = node.Cache.RemoveAsync<string>(Key, Ct).AsTask();
        (await FillAsync(node, "filled")).Should().Be("filled");

        held.SetResult();
        await removing;

        c.Redis.Fields().Should().BeNull();
        HeldHash(node).Should().BeNull();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_hash_write_answered_after_a_fill_that_replaced_its_expired_hash_is_not_kept(bool answered)
    {
        using var c = new PeerCluster(Clock());
        var node = c.Add("a");
        var held = new TaskCompletionSource();
        node.Inner.AfterWrite = _ => held.Task;
        var early = SetAsync(node, "f0", "expired", Replace);
        node.Inner.AfterWrite = null;
        c.Redis.Remove(Key).Should().BeTrue();
        node.Inner.ReportsUnwritten = !answered;
        await FillAsync(node, "filled");
        node.Inner.ReportsUnwritten = false;

        held.SetResult();
        await early;

        c.Redis.Fields().Should().BeEquivalentTo(Fields(("f0", "filled")));
        HeldHash(node).Should().BeNull();
    }

    [Fact]
    public async Task A_versioned_hash_stays_beside_a_fill_that_found_it()
    {
        using var c = new PeerCluster(Clock());
        var node = c.Add("a");
        var (landing, answered) = (new TaskCompletionSource(), new TaskCompletionSource());
        node.Inner.Hold = landing.Task;
        node.Inner.AfterWrite = values => values["f0"] == "written" ? answered.Task : null;
        var early = SetAsync(node, "f0", "written", Replace);
        node.Inner.Hold = null;
        var filling = node.Cache.GetOrAddAsync<string>(
            Key,
            _ =>
            {
                landing.SetResult();
                return Task.FromResult<IDictionary<string, string?>>(Fields(("f0", "filled")));
            },
            Ct);
        (await filling)["f0"].Should().Be("written");

        answered.SetResult();
        await early;

        HeldHash(node).Should().BeEquivalentTo(Fields(("f0", "written")));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Overlapping_merges_answered_in_order_keep_the_hash_only_where_versions_tell_the_order(bool versioned, bool many)
    {
        using var c = new PeerCluster(Clock());
        var node = await StartHashAsync(c, versioned);
        var held = new[] { new TaskCompletionSource(), new TaskCompletionSource() };
        var writes = new Task[2];
        for (var i = 0; i < 2; i++)
        {
            var hold = held[i];
            node.Inner.AfterWrite = _ => hold.Task;
            writes[i] = many
                ? node.Cache.SetManyAsync<string>([new(Key, Fields(("f0", $"v{i}")))], Merge, null, Ct).AsTask()
                : SetAsync(node, "f0", $"v{i}", Merge);
        }

        for (var i = 0; i < 2; i++)
        {
            held[i].SetResult();
            await writes[i];
        }

        if (versioned)
        {
            HeldHash(node).Should().BeEquivalentTo(c.Redis.Fields());
        }
        else
        {
            HeldHash(node).Should().BeNull();
        }
    }

    [Theory]
    [InlineData(false, false, false)]
    [InlineData(false, true, false)]
    [InlineData(true, false, false)]
    [InlineData(true, true, false)]
    [InlineData(false, false, true)]
    [InlineData(false, true, true)]
    [InlineData(true, false, true)]
    [InlineData(true, true, true)]
    public async Task A_versioned_write_beside_one_that_took_no_version_is_not_kept(bool versionlessFirst, bool written, bool many)
    {
        using var c = new PeerCluster(Clock());
        var node = await StartHashAsync(c, versioned: true);
        var (versionless, versioned) = (new TaskCompletionSource(), new TaskCompletionSource());
        node.Inner.ReportsVersion = static version => version;
        node.Inner.AfterWrite = _ => versioned.Task;
        var first = MergeAsync("earlier");
        node.Inner.AfterWrite = _ => versionless.Task;
        var second = MergeAsync("later");

        await AnswerAsync(!versionlessFirst);
        await AnswerAsync(versionlessFirst);

        HeldHash(node).Should().BeNull("which of the two is newer is not known");
        await KeepsALoneHashWriteAsync(c, node);

        Task MergeAsync(string value) => many
            ? node.Cache.SetManyAsync<string>([new(Key, Fields(("f0", value)))], Merge, null, Ct).AsTask()
            : SetAsync(node, "f0", value, Merge);

        // The fake reads its settings as it answers.
        async Task AnswerAsync(bool withVersion)
        {
            node.Inner.ReportsVersion = withVersion ? null : static _ => 0;
            node.Inner.ReportsUnwritten = !withVersion && !written;
            (withVersion ? versioned : versionless).SetResult();
            await (withVersion ? first : second);
            node.Inner.ReportsVersion = null;
            node.Inner.ReportsUnwritten = false;
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_merge_that_took_no_version_is_not_laid_over_a_peer_s_update_heard_meanwhile(bool background)
    {
        using var c = new PeerCluster(Clock());
        var node = await StartHashAsync(c, versioned: true);
        var peer = c.Add("b");
        await peer.Cache.GetAsync<string>(Key, Ct);
        var held = new TaskCompletionSource();
        node.Inner.Hold = held.Task;
        var merging = node.Cache.SetAsync<string>(Key, Fields(("f0", "mine")), Merge, background ? Background : null, Ct).AsTask();
        await SetAsync(peer, "f0", "peer", Merge);

        // Stands for a merge in chunks: its fields landed before the peer's, its count came after.
        node.Inner.ReportsVersion = static _ => 0;
        node.Inner.AfterWrite = _ =>
        {
            c.Redis.WriteQuietly(("f0", "peer"));
            return Task.CompletedTask;
        };
        held.SetResult();
        await merging;
        await node.Settled();

        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(c.Redis.Fields());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_lone_merge_that_took_no_version_is_kept(bool background)
    {
        using var c = new PeerCluster(Clock());
        var node = await StartHashAsync(c, versioned: true);
        node.Inner.ReportsVersion = static _ => 0;

        await node.Cache.SetAsync<string>(Key, Fields(("f0", "mine")), Merge, background ? Background : null, Ct);
        await node.Settled();

        HeldHash(node).Should().BeEquivalentTo(c.Redis.Fields());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_merge_laid_over_one_that_took_no_version_is_kept_when_no_peer_wrote(bool refused)
    {
        using var c = new PeerCluster(Clock());
        var node = await StartHashAsync(c, versioned: true);
        var answered = new TaskCompletionSource();
        var writes = 0;
        node.Inner.ReportsVersion = version => writes == 1 ? 0 : version;
        node.Inner.AfterWrite = _ =>
        {
            writes++;
            node.Inner.Refuses = refused;
            return answered.Task;
        };
        await SetAsync(node, "f0", "first", Merge, Background);
        await SetAsync(node, "f1", "second", Merge, Background);
        var both = HeldHash(node);

        answered.SetResult();
        await node.Settled();

        both.Should().Contain("f0", "first").And.Contain("f1", "second");
        HeldHash(node).Should().BeEquivalentTo(both);
    }

    [Fact]
    public async Task A_copy_under_more_merges_than_are_tracked_goes_with_the_one_that_took_no_version()
    {
        using var c = new PeerCluster(Clock());
        var node = await StartHashAsync(c, versioned: true);
        var peer = c.Add("b");
        await peer.Cache.GetAsync<string>(Key, Ct);
        var held = new TaskCompletionSource();
        node.Inner.Hold = held.Task;
        await SetAsync(node, "f0", "mine", Merge, Background);
        await SetAsync(peer, "f0", "peer", Merge);
        for (var i = 0; i < 40; i++)
        {
            await SetAsync(node, "f1", $"merged {i}", Merge, Background);
        }

        // Stands for a merge in chunks: its fields landed before the peer's, its count came after.
        node.Inner.ReportsVersion = static _ => 0;
        node.Inner.AfterWrite = _ =>
        {
            c.Redis.WriteQuietly(("f0", "peer"));
            return Task.CompletedTask;
        };
        held.SetResult();
        await node.Settled();

        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(c.Redis.Fields());
    }

    [Fact]
    public async Task A_whole_hash_kept_after_a_merge_that_took_no_version_stays()
    {
        using var c = new PeerCluster(Clock());
        var node = await StartHashAsync(c, versioned: true);
        var peer = c.Add("b");
        await peer.Cache.GetAsync<string>(Key, Ct);
        var held = new TaskCompletionSource();
        node.Inner.Hold = held.Task;
        node.Inner.ReportsVersion = static _ => 0;
        await SetAsync(node, "f0", "mine", Merge, Background);
        await SetAsync(peer, "f1", "peer", Merge);
        await SetAsync(node, "f0", "whole", Replace, Background);

        held.SetResult();
        await node.Settled();

        HeldHash(node).Should().BeEquivalentTo(Fields(("f0", "whole")));
    }

    [Fact]
    public async Task A_merge_that_landed_is_told_to_the_peers_when_the_local_tier_fails_to_drop_the_copy()
    {
        using var c = new PeerCluster(Clock());
        var node = await StartHashAsync(c, versioned: true);
        var peer = c.Add("b");
        await peer.Cache.GetAsync<string>(Key, Ct);
        var answered = new TaskCompletionSource();
        node.Inner.ReportsVersion = static _ => 0;
        node.Inner.Hold = answered.Task;
        await SetAsync(node, "f0", "mine", Merge, Background);
        await SetAsync(peer, "f1", "peer", Merge);
        var told = node.Published.Count;
        node.BeforeRemove = static () => throw new InvalidOperationException("no removal");

        answered.SetResult();
        await node.Settled();

        node.BeforeRemove.Should().BeNull("the copy with the peer's update was to go");
        node.Published.Should().HaveCount(told + 1);
        await peer.Settled();
        (await peer.Cache.GetAsync<string>(Key, Ct)).Should().BeEquivalentTo(c.Redis.Fields());
    }

    [Theory]
    [InlineData(1, false)]
    [InlineData(2, false)]
    [InlineData(0, true)]
    [InlineData(1, true)]
    public async Task A_hash_kept_by_a_background_write_stays_beside_an_awaited_one_only_if_it_is_whole(int merges, bool whole)
    {
        using var c = new PeerCluster(Clock());
        var node = await StartHashAsync(c, versioned: false);
        await SetAsync(node, "f0", "warm", Replace, Background);
        await node.Settled();
        var held = new TaskCompletionSource();
        node.Inner.AfterWrite = _ => held.Task;
        var awaited = SetAsync(node, "f0", "awaited", Merge);
        node.Inner.AfterWrite = null;
        for (var i = 0; i < merges; i++)
        {
            await SetAsync(node, "f1", $"merged {i}", Merge, Background);
        }

        if (whole)
        {
            await SetAsync(node, "f1", "whole", Replace, Background);
        }

        held.SetResult();
        await awaited;
        await node.Settled();

        if (whole)
        {
            HeldHash(node).Should().BeEquivalentTo(c.Redis.Fields());
        }
        else
        {
            HeldHash(node).Should().BeNull("the merge was laid over a hash without the awaited write");
        }
    }

    private static ManualTimeProvider Clock() => new(Now);

    private static async Task<CachePeers.Node> StartAsync(CachePeers c, bool ordered)
    {
        var node = c.Add("a");
        if (ordered)
        {
            await node.Cache.SetAsync("warm", "x", Background, Ct);
            await node.Settled();
        }

        CachePeers.BackgroundOf(node.Cache).Active.Should().Be(ordered);
        return node;
    }

    private static async Task<PeerCluster.Node> StartHashAsync(PeerCluster c, bool versioned)
    {
        var node = c.Add("a", peerFieldUpdates: versioned);
        await node.Cache.SetAsync<string>(Key, Fields(("f0", "s"), ("f1", "s")), Replace, Ct);
        HeldHash(node).Should().NotBeNull();
        return node;
    }

    private static string? Stored(CachePeers c) => c.Store.Values.TryGetValue(Key, out var stored) ? (string?)stored : null;

    private static string? Held(CachePeers.Node node) => node.Local.TryGetValue(Key, out ICacheEntry<string?>? held) ? held!.Value : null;

    private static IDictionary<string, string?>? HeldHash(PeerCluster.Node node) => node.Local.TryGetValue(Key, out ICacheEntry<IDictionary<string, string?>>? held) ? held!.Value : null;

    // A mark left behind would keep the key out of the local tier for good.
    private static async Task KeepsALoneWriteAsync(CachePeers.Node node)
    {
        node.Inner.AfterWrite = null;
        await WriteAsync(node, Write.Set, "alone");
        Held(node).Should().Be("alone");
    }

    private static async Task KeepsALoneHashWriteAsync(PeerCluster c, PeerCluster.Node node)
    {
        await SetAsync(node, "f0", "alone", Replace);
        HeldHash(node).Should().BeEquivalentTo(c.Redis.Fields());
    }

    private static Dictionary<string, string?> Fields(params (string Field, string? Value)[] fields) => fields.ToDictionary(static f => f.Field, static f => f.Value);

    private static async Task<string?> FillAsync(PeerCluster.Node node, string value) =>
        (await node.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<IDictionary<string, string?>>(Fields(("f0", value))), Ct))["f0"];

    private static async Task SetAsync(PeerCluster.Node node, string field, string value, HashCacheEntryOptions options, CachePolicy? policy = null) =>
        await node.Cache.SetAsync<string>(Key, Fields((field, value)), options, policy, Ct);

    private static async Task LaterAsync(CachePeers.Node node, Later later)
    {
        var done = later switch
        {
            Later.Set => await node.Cache.SetAsync(Key, "later", Ct),
            Later.SetBatch => await node.Cache.SetAsync<string>([new("other", "x"), new(Key, "later")], Ct),
            Later.Remove => await node.Cache.RemoveAsync<string>(Key, Ct),
            Later.RemoveBatch => await node.Cache.RemoveAsync<string>([new CacheKey("other"), new CacheKey(Key)], Ct),
            Later.RemoveMany => (await node.Cache.RemoveManyAsync<string>([new CacheKey(Key)], Ct)).Count == 0,
            _ => await node.Cache.RefreshAsync<string>(Key, TimeSpan.FromMinutes(1), Ct),
        };
        done.Should().BeTrue();
    }

    private static async Task WriteAsync(CachePeers.Node node, Write write, string value)
    {
        switch (write)
        {
            case Write.Set:
                (await node.Cache.SetAsync(Key, value, Ct)).Should().BeTrue();
                break;
            case Write.SetBatch:
                (await node.Cache.SetAsync<string>([new(Key, value), new("another", value)], Ct)).Should().BeTrue();
                break;
            case Write.SetMany:
                (await node.Cache.SetManyAsync<string>([new(Key, value), new("another", value)], null, Ct)).Should().BeEmpty();
                break;
            case Write.Recorded:
                (await ((IMigrationCache)node.Cache).WriteAsync(Key, value, Now.AddHours(1), null, Ct)).Should().Be(StoreOutcome.Committed);
                break;
            case Write.Fill:
                (await node.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>(value), Ct)).Should().Be(value);
                break;
            default:
                (await node.Cache.TryAddAsync(Key, value, Ct)).Should().BeTrue();
                break;
        }
    }

    private sealed class RefusingSizes : ICacheEntrySizeProvider
    {
        public string? Refused { get; set; }

        public long GetSize(ICacheEntry entry) =>
            Refused is not null && entry is ICacheEntry<string?> { Value: var value } && value == Refused ? throw new InvalidOperationException("no size") : 1;
    }
}
