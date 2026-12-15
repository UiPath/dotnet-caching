using UiPath.Caching.Migration.Tests.Support.SurfaceRules;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// While a group's keys move, a value the store did not take is kept in the local tier, so the next call does not run the generator again. It is kept under the rules of any local copy.
public sealed class UnstoredValueKeepTests : RouterTestBase
{
    private const string Key = "k";

    private static readonly TimeSpan LocalCap = TimeSpan.FromMinutes(1);

    public static TheoryData<ClientFault> Faults() => [.. Enum.GetValues<ClientFault>()];

    [Theory]
    [MemberData(nameof(Faults))]
    public async Task A_value_the_store_did_not_take_is_kept_locally_and_the_next_call_runs_no_generator(ClientFault fault)
    {
        var client = new FaultingPathClient(fault);
        var node = NewNode(library: client, localCap: LocalCap);
        var probe = new SurfaceProbe(Key, Clock.GetUtcNow());
        ICache<Item> cache = node.Cache;

        var first = await cache.GetOrAddAsync(probe.Key, probe.Make, Ct);
        var reads = client.Reads;
        var second = await cache.GetOrAddAsync(probe.Key, probe.Make, Ct);

        (first, second).Should().Be((new Item(SurfaceProbe.MadeName), new Item(SurfaceProbe.MadeName)));
        probe.GeneratorRuns.Should().Be(1);
        client.Reads.Should().Be(reads, "the second call is answered from the local copy");
        node.IsLocal(Key).Should().BeTrue();
    }

    [Theory]
    [MemberData(nameof(Faults))]
    public async Task A_cache_with_no_origin_keeps_no_value_the_store_did_not_take(ClientFault fault)
    {
        var node = NewNode(library: new FaultingPathClient(fault, noOrigin: true), localCap: LocalCap);
        var probe = new SurfaceProbe(Key, Clock.GetUtcNow());
        ICache<Item> cache = node.Cache;

        await cache.GetOrAddAsync(probe.Key, probe.Make, Ct);
        await cache.GetOrAddAsync(probe.Key, probe.Make, Ct);

        node.IsLocal(Key).Should().BeFalse("the value lives in the store alone");
        probe.GeneratorRuns.Should().Be(2);
    }

    [Fact]
    public async Task A_kept_value_expires_at_the_local_cap()
    {
        var node = NewNode(library: new FaultingPathClient(ClientFault.NotSent), localCap: LocalCap);
        var probe = new SurfaceProbe(Key, Clock.GetUtcNow());
        ICache<Item> cache = node.Cache;
        await cache.GetOrAddAsync(probe.Key, probe.Make, Ct);

        Clock.Advance(LocalCap - TimeSpan.FromSeconds(1));
        await cache.GetOrAddAsync(probe.Key, probe.Make, Ct);
        probe.GeneratorRuns.Should().Be(1, "the copy lives up to the cap");

        Clock.Advance(TimeSpan.FromSeconds(1));
        await cache.GetOrAddAsync(probe.Key, probe.Make, Ct);

        probe.GeneratorRuns.Should().Be(2);
    }

    [Fact]
    public async Task A_kept_value_never_outlives_the_life_its_generator_gave_it()
    {
        var node = NewNode(library: new FaultingPathClient(ClientFault.NotSent), localCap: LocalCap);
        var probe = new SurfaceProbe(Key, Clock.GetUtcNow());
        ICache<Item> cache = node.Cache;
        var life = TimeSpan.FromSeconds(10);
        await cache.GetOrAddAsync(probe.Key, probe.Make, life, Ct);

        Clock.Advance(life);
        await cache.GetOrAddAsync(probe.Key, probe.Make, life, Ct);

        probe.GeneratorRuns.Should().Be(2);
    }

    [Fact]
    public async Task A_peer_write_evicts_a_kept_value()
    {
        var node = NewNode(library: new FaultingPathClient(ClientFault.NotSent), localCap: LocalCap);
        var peer = NewNode();
        var probe = new SurfaceProbe(Key, Clock.GetUtcNow());
        ICache<Item> cache = node.Cache;
        await cache.GetOrAddAsync(probe.Key, probe.Make, Ct);
        node.IsLocal(Key).Should().BeTrue();

        await peer.Cache.RemoveAsync(Key, Ct);

        node.IsLocal(Key).Should().BeFalse();
    }

    [Theory]
    [InlineData(MissedEventsReason.Lost)]
    [InlineData(MissedEventsReason.SubscriptionGap)]
    public async Task A_gap_in_the_events_drops_a_kept_value(MissedEventsReason reason)
    {
        var node = NewNode(library: new FaultingPathClient(ClientFault.NotSent), localCap: LocalCap);
        var probe = new SurfaceProbe(Key, Clock.GetUtcNow());
        ICache<Item> cache = node.Cache;
        await cache.GetOrAddAsync(probe.Key, probe.Make, Ct);

        Bus.Gap(node.Source, reason);

        node.IsLocal(Key).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_local_write_that_commits_evicts_a_kept_value(bool remove)
    {
        var node = NewNode(library: new FaultingPathClient(ClientFault.NotSent) { TakesWrites = true }, localCap: LocalCap);
        var probe = new SurfaceProbe(Key, Clock.GetUtcNow());
        ICache<Item> cache = node.Cache;
        await cache.GetOrAddAsync(probe.Key, probe.Make, Ct);
        node.IsLocal(Key).Should().BeTrue();

        (remove ? await cache.RemoveAsync(probe.Key, Ct) : await cache.SetAsync(probe.Key, probe.Value, Ct)).Should().BeTrue();

        node.IsLocal(Key).Should().BeFalse();
    }

    [Fact]
    public async Task A_local_write_of_unknown_outcome_evicts_a_kept_value_and_one_that_was_not_sent_leaves_it_as_on_any_path()
    {
        var node = NewNode(library: new FaultingPathClient(ClientFault.NoAnswer), localCap: LocalCap);
        var unknown = NewNode(library: new FaultingPathClient(ClientFault.Throws), localCap: LocalCap, cacheName: CacheName + "u");
        var probe = new SurfaceProbe(Key, Clock.GetUtcNow());
        await ((ICache<Item>)node.Cache).GetOrAddAsync(probe.Key, probe.Make, Ct);
        await ((ICache<Item>)unknown.Cache).GetOrAddAsync(probe.Key, probe.Make, Ct);

        (await ((ICache<Item>)node.Cache).RemoveAsync(probe.Key, Ct)).Should().BeFalse();
        (await ((ICache<Item>)unknown.Cache).RemoveAsync(probe.Key, Ct)).Should().BeFalse();

        node.IsLocal(Key).Should().BeTrue("a write the store was closed to changed nothing");
        unknown.IsLocal(Key).Should().BeFalse("a write that may have landed takes the key off the local tier");
    }

    [Fact]
    public async Task A_fill_that_lost_to_a_value_nothing_reads_keeps_no_local_copy()
    {
        var node = NewNode(library: new FaultingPathClient(ClientFault.NotSent) { LosesFills = true }, localCap: LocalCap);
        var probe = new SurfaceProbe(Key, Clock.GetUtcNow());
        ICache<Item> cache = node.Cache;

        (await cache.GetOrAddAsync(probe.Key, probe.Make, Ct)).Should().Be(new Item(SurfaceProbe.MadeName));

        node.IsLocal(Key).Should().BeFalse("the store holds another value under the key");
    }

    [Theory]
    [MemberData(nameof(Faults))]
    public async Task A_cache_that_is_not_subscribed_to_peer_events_keeps_no_value_until_it_is(ClientFault fault)
    {
        var node = NewNode(library: new FaultingPathClient(fault), localCap: LocalCap);
        var probe = new SurfaceProbe(Key, Clock.GetUtcNow());
        ICache<Item> cache = node.Cache;
        Bus.Subscribed = false;

        await cache.GetOrAddAsync(probe.Key, probe.Make, Ct);
        var keptWithoutEvents = node.IsLocal(Key);
        Bus.Subscribed = true;
        await cache.GetOrAddAsync(probe.Key, probe.Make, Ct);

        keptWithoutEvents.Should().BeFalse("no peer event would evict the copy");
        node.IsLocal(Key).Should().BeTrue();
        probe.GeneratorRuns.Should().Be(2);
    }

    [Fact]
    public async Task A_cache_with_no_local_cap_keeps_no_value_the_store_did_not_take()
    {
        var node = NewNode(library: new FaultingPathClient(ClientFault.NotSent), localCap: TimeSpan.Zero);
        var probe = new SurfaceProbe(Key, Clock.GetUtcNow());
        ICache<Item> cache = node.Cache;

        await cache.GetOrAddAsync(probe.Key, probe.Make, Ct);
        var kept = node.IsLocal(Key);
        await cache.GetOrAddAsync(probe.Key, probe.Make, Ct);

        kept.Should().BeFalse();
        probe.GeneratorRuns.Should().Be(2);
    }

    [Theory]
    [InlineData(ClientFault.NotSent)]
    [InlineData(ClientFault.NoAnswer)]
    public async Task A_peer_write_while_the_generator_runs_keeps_no_value(ClientFault fault)
    {
        var node = NewNode(library: new FaultingPathClient(fault), localCap: LocalCap);
        var peer = NewNode();
        var probe = new SurfaceProbe(Key, Clock.GetUtcNow());
        ICache<Item> cache = node.Cache;

        var made = await cache.GetOrAddAsync(
            probe.Key,
            async token =>
            {
                await peer.Cache.RemoveAsync(Key, token);
                return await probe.Make(token);
            },
            Ct);

        made.Should().Be(new Item(SurfaceProbe.MadeName));
        node.IsLocal(Key).Should().BeFalse("the key changed after the read");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_local_write_that_commits_while_the_generator_runs_keeps_no_value(bool remove)
    {
        var node = NewNode(library: new FaultingPathClient(ClientFault.NotSent) { TakesWrites = true }, localCap: LocalCap);
        var probe = new SurfaceProbe(Key, Clock.GetUtcNow());
        ICache<Item> cache = node.Cache;

        var made = await cache.GetOrAddAsync(
            probe.Key,
            async token =>
            {
                var write = remove ? cache.RemoveAsync(probe.Key, token) : cache.SetAsync(probe.Key, probe.Value, token);
                write.IsCompleted.Should().BeTrue("a write does not wait for the load of its key");
                (await write).Should().BeTrue();

                return await probe.Make(token);
            },
            Ct);

        made.Should().Be(new Item(SurfaceProbe.MadeName));
        node.IsLocal(Key).Should().BeFalse("the key was written after the read");
    }

    [Fact]
    public async Task A_group_that_does_not_move_keeps_no_value_its_store_did_not_take()
    {
        var node = NewNode(localCap: LocalCap, withoutSource: true);
        node.LibraryBackend.WriteOutcome = WriteOutcome.NotSent;
        var probe = new SurfaceProbe(Key, Clock.GetUtcNow());
        ICache<Item> cache = node.Cache;

        await cache.GetOrAddAsync(probe.Key, probe.Make, Ct);

        node.IsLocal(Key).Should().BeFalse();
    }
}
