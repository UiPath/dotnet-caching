using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests;

/// <summary>A cache registered with no source: the library path serves every call, a read on the source path misses, and a write there is not sent in bypass and goes to the library outside it.</summary>
public sealed class RouterWithoutSourceTests : RouterTestBase
{
    private static readonly Item Stored = new("stored");

    public static TheoryData<string, string, bool, bool> Groups() => new()
    {
        { "none", KeyMoveStates.Off, false, false },
        { "S3", KeyMoveStates.Copying, false, false },
        { "S4", KeyMoveStates.Copied, false, false },
        { "S5", KeyMoveStates.Done, false, false },
        { "S5", KeyMoveStates.Done, true, true },
    };

    [Fact]
    public async Task The_library_path_reads_writes_adds_and_removes_with_no_source()
    {
        var node = NewNode(withoutSource: true);
        await WaitForLibraryAsync(node.Router, Ct);

        (await node.Cache.SetAsync("a", Stored, default, Ct)).Should().Be(WriteOutcome.Committed);
        (await node.Cache.TryGetAsync("a", Ct)).Should().Be(Stored);
        (await node.Cache.TryCreateAsync("a", new Item("again"), default, Ct)).Should().NotBe(AddOutcome.Added, "the key exists");
        (await node.Cache.GetOrAddAsync("b", _ => Task.FromResult<Item?>(Stored), default, Ct)).Should().Be(Stored);
        (await node.Cache.RemoveAsync("a", Ct)).Should().Be(WriteOutcome.Committed);
        (await node.Cache.TryGetAsync("a", Ct)).Should().BeNull();
    }

    [Fact]
    public async Task In_bypass_a_read_misses_and_a_write_is_not_sent_with_no_source()
    {
        var node = NewNode(useLibrary: _ => false, bypass: TestFlag.On, localCap: TimeSpan.Zero, withoutSource: true);
        node.Router.Start();
        node.Router.Mode.Should().Be(RouterMode.BypassLibrary);
        Store["a"] = Stored;

        (await node.Cache.TryGetAsync("a", Ct)).Should().BeNull("the library holds the value, and the source path cannot reach it");
        (await node.Cache.SetAsync("b", Stored, default, Ct)).Should().Be(WriteOutcome.NotSent);
        (await node.Cache.TryCreateAsync("c", Stored, default, Ct)).Should().Be(AddOutcome.NotSent);
        (await node.Cache.RemoveAsync("d", Ct)).Should().Be(WriteOutcome.NotSent);
        Store.Keys.Should().Equal("a");
    }

    [Fact]
    public async Task Outside_bypass_a_source_path_write_is_resent_on_the_library_and_a_source_path_read_misses_with_no_source()
    {
        var node = NewNode(useLibrary: _ => false, localCap: TimeSpan.Zero, withoutSource: true);
        await WaitForLibraryAsync(node.Router, Ct);
        node.Router.Mode.Should().Be(RouterMode.Library);
        Store["a"] = Stored;

        (await node.Cache.TryGetAsync("a", Ct)).Should().BeNull("a read on the source path finds nothing, and the library is not asked");
        (await node.Cache.SetAsync("b", Stored, default, Ct)).Should().Be(WriteOutcome.Committed);
        Store.Should().ContainKey("b");
        (await node.Cache.TryCreateAsync("c", Stored, default, Ct)).Should().Be(AddOutcome.Added);
        (await node.Cache.RemoveAsync("b", Ct)).Should().Be(WriteOutcome.Committed);
        Store.Keys.Should().BeEquivalentTo("a", "c");
    }

    [Fact]
    public async Task A_group_whose_cutover_applied_serves_the_library_with_no_source()
    {
        var node = NewNode(useLibrary: _ => false, cutoverWhen: _ => true, withoutSource: true);
        await WaitForLibraryAsync(node.Router, Ct);
        node.EvaluateCutovers();

        (await node.Cache.SetAsync("a", Stored, default, Ct)).Should().Be(WriteOutcome.Committed);
        (await node.Cache.TryGetAsync("a", Ct)).Should().Be(Stored);
    }

    [Fact]
    public async Task Clear_with_no_source_throws_before_it_clears_or_publishes_anything()
    {
        var node = NewNode(withoutSource: true);
        var peer = NewNode();
        await WaitForLibraryAsync(node.Router, Ct);
        Store["k"] = Stored;
        await peer.Cache.TryGetAsync("k", Ct);
        peer.IsLocal("k").Should().BeTrue();
        var published = 0;
        Bus.OnPublish = _ => published++;

        var clear = async () => await node.Cache.ClearAsync(Ct);

        await clear.Should().ThrowAsync<NotSupportedException>().WithMessage("*no source*");
        published.Should().Be(0, "the refusal comes before the clear is announced to peers");
        peer.IsLocal("k").Should().BeTrue();
        Store.Should().ContainKey("k");
    }

    [Fact]
    public async Task The_retired_hash_source_answers_as_a_source_that_is_down_and_refuses_a_clear()
    {
        var source = RetiredHashSource<Item>.Instance;

        (await source.GetAsync("k", null, Ct)).Should().Be(SourceRead<IDictionary<string, Item?>>.Unavailable);
        (await source.SetAsync("k", new Dictionary<string, Item?> { ["f"] = Stored }, HashCacheSetOption.HashReplace, default, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
        (await source.RemoveAsync("k", Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
        (await source.RemoveFieldsAsync("k", ["f"], Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
        await source.Invoking(s => s.ClearAsync(Ct).AsTask()).Should().ThrowAsync<NotSupportedException>();
    }

    [Fact]
    public async Task A_hash_cache_with_no_source_serves_the_library_path_and_refuses_a_clear()
    {
        var node = Own(HashTestNode.Create(Clock, CacheName, withoutSource: true));
        node.Router.Start();
        var fields = new Dictionary<string, Item?> { ["f"] = Stored };

        (await node.Surface.SetAsync("k", fields, TimeSpan.FromMinutes(5), Ct)).Should().BeTrue();
        (await node.Surface.GetAsync("k", Ct)).Should().ContainKey("f");
        (await node.Surface.RemoveAsync("k", Ct)).Should().BeTrue();
        (await node.Surface.GetAsync("k", Ct)).Should().BeEmpty();
        await node.Cache.Invoking(c => c.ClearAsync(Ct).AsTask()).Should().ThrowAsync<NotSupportedException>().WithMessage("*no source*");
    }

    [Fact]
    public async Task In_bypass_a_hash_read_misses_and_a_hash_write_is_not_sent_with_no_source()
    {
        var hashes = new Dictionary<string, StoredHash> { ["a"] = new() { Fields = new Dictionary<string, Item?> { ["f"] = Stored } } };
        var node = Own(HashTestNode.Create(Clock, CacheName, useLibrary: _ => false, bypass: TestFlag.On, store: hashes, withoutSource: true));
        node.Router.Start();
        node.Router.Mode.Should().Be(RouterMode.BypassLibrary);

        (await node.Surface.GetAsync("a", Ct)).Should().BeEmpty("the library holds the hash, and the source path cannot reach it");
        (await node.Surface.SetAsync("b", new Dictionary<string, Item?> { ["f"] = Stored }, TimeSpan.FromMinutes(5), Ct)).Should().BeFalse();
        hashes.Keys.Should().Equal("a");
    }

    [Theory]
    [MemberData(nameof(Groups))]
    public void The_library_route_of_a_move_managed_cache_with_no_source_attaches_only_when_its_group_is_done_and_swept(string name, string state, bool swept, bool attaches)
    {
        var core = new RouterCore(Clock, TestSettings.Of(_ => true), NullLogger.Instance);
        var plane = new KeyMove.StubPlane("g", new EpochGate()) { Rules = RulesOf(name, state, swept) };
        var routed = new RoutedCache<Item>(core, new RouterCacheRegistration<Item>
        {
            Name = "items",
            Group = "g",
            WithoutSource = true,
            RedisKey = key => key,
            KeyMove = new KeyMoveBinding<Item>(KeyMove.ItemCodec.Instance, KeyMove.ItemCodec.Instance, key => key, key => "lib:n:" + key, false),
        });

        Attaches(() => routed.Prepare(Parts(new FakeMigrationCache()) with { KeyMove = plane }), attaches, name);
    }

    [Theory]
    [MemberData(nameof(Groups))]
    public void The_library_route_of_a_move_managed_hash_cache_with_no_source_attaches_only_when_its_group_is_done_and_swept(string name, string state, bool swept, bool attaches)
    {
        var core = new RouterCore(Clock, TestSettings.Of(_ => true), NullLogger.Instance);
        var plane = new KeyMove.StubPlane("g", new EpochGate()) { Rules = RulesOf(name, state, swept) };
        var routed = new RoutedHashCache<Item>(core, new RouterHashCacheRegistration<Item>
        {
            Name = "items",
            Group = "g",
            WithoutSource = true,
            RedisKey = key => key,
            KeyMove = new KeyMoveHashBinding<Item>(new KeyMove.ItemHashCodec(), new KeyMove.ItemHashCodec(), key => key, key => "lib:n:" + key, false, 4096),
        });

        Attaches(() => routed.Prepare(Parts(new FakeMigrationCache()) with { HashStore = new FakeMigrationHashCache(), KeyMove = plane }), attaches, name);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, true)]
    public void A_cache_must_set_a_source_or_say_it_has_none_and_not_both(bool withoutSource, bool withSource)
    {
        var registration = new RouterCacheRegistration<Item> { Name = "items", Group = "g", RedisKey = key => key, WithoutSource = withoutSource, Source = withSource ? new FakeBackend(Store, Clock) : null };
        var hash = new RouterHashCacheRegistration<Item> { Name = "items", Group = "g", RedisKey = key => key, WithoutSource = withoutSource, Source = withSource ? new FakeHashBackend([], Clock) : null };

        new RouterBuilder().Invoking(b => b.Add(registration)).Should().Throw<ArgumentException>().WithMessage("*'items'*Source*");
        new RouterBuilder().Invoking(b => b.AddHash(hash)).Should().Throw<ArgumentException>().WithMessage("*'items'*Source*");
    }

    [Fact]
    public void A_reverse_move_that_is_done_and_swept_still_refuses_a_cache_with_no_source()
    {
        var core = new RouterCore(Clock, TestSettings.Of(_ => true), NullLogger.Instance);
        var plane = new KeyMove.StubPlane("g", new EpochGate()) { Rules = RulesOf("S5", KeyMoveStates.Done, true, "rev") };
        var routed = new RoutedCache<Item>(core, new RouterCacheRegistration<Item>
        {
            Name = "items",
            Group = "g",
            WithoutSource = true,
            RedisKey = key => key,
            KeyMove = new KeyMoveBinding<Item>(KeyMove.ItemCodec.Instance, KeyMove.ItemCodec.Instance, key => key, key => "lib:n:" + key, false),
        });

        Attaches(() => routed.Prepare(Parts(new FakeMigrationCache()) with { KeyMove = plane }), false);
    }

    [Fact]
    public void A_group_with_no_state_in_view_refuses_a_cache_with_no_source_and_says_why()
    {
        var core = new RouterCore(Clock, TestSettings.Of(_ => true), NullLogger.Instance);
        var plane = new KeyMove.StubPlane("g", new EpochGate()) { Rules = GroupRules.Unaffected };
        var routed = new RoutedCache<Item>(core, new RouterCacheRegistration<Item>
        {
            Name = "items",
            Group = "g",
            WithoutSource = true,
            RedisKey = key => key,
            KeyMove = new KeyMoveBinding<Item>(KeyMove.ItemCodec.Instance, KeyMove.ItemCodec.Instance, key => key, key => "lib:n:" + key, false),
        });

        var prepare = () => routed.Prepare(Parts(new FakeMigrationCache()) with { KeyMove = plane });

        prepare.Should().Throw<InvalidOperationException>().WithMessage("*no state in view*");
    }

    [Fact]
    public void A_cache_the_move_does_not_manage_refuses_to_run_with_no_source()
    {
        var core = new RouterCore(Clock, TestSettings.Of(_ => true), NullLogger.Instance);
        var rules = new GroupRules(true, ReadRule.Follow, WriteRule.Follow, new ActedState(KeyMoveStates.Done, "fwd", 1, "id1", 1, true), null, false, true, [], new HashSet<string> { "other" });
        var plane = new KeyMove.StubPlane("g", new EpochGate()) { Rules = rules };
        var routed = new RoutedCache<Item>(core, new RouterCacheRegistration<Item>
        {
            Name = "items",
            Group = "g",
            WithoutSource = true,
            RedisKey = key => key,
            KeyMove = new KeyMoveBinding<Item>(KeyMove.ItemCodec.Instance, KeyMove.ItemCodec.Instance, key => key, key => "lib:n:" + key, false),
        });

        var prepare = () => routed.Prepare(Parts(new FakeMigrationCache()) with { KeyMove = plane });

        prepare.Should().Throw<InvalidOperationException>().WithMessage("*does not manage it*");
    }

    [Fact]
    public void A_cache_with_a_source_attaches_whatever_the_state_of_its_group()
    {
        var core = new RouterCore(Clock, TestSettings.Of(_ => true), NullLogger.Instance);
        var plane = new KeyMove.StubPlane("g", new EpochGate()) { Rules = RulesOf("S3", KeyMoveStates.Copying, false) };
        var routed = new RoutedCache<Item>(core, new RouterCacheRegistration<Item>
        {
            Name = "items",
            Group = "g",
            Source = new FakeBackend(Store, Clock),
            RedisKey = key => key,
            KeyMove = new KeyMoveBinding<Item>(KeyMove.ItemCodec.Instance, KeyMove.ItemCodec.Instance, key => key, key => "lib:n:" + key, false),
        });

        var prepare = () => routed.Prepare(Parts(new FakeMigrationCache()) with { KeyMove = plane }).Dispose();

        prepare.Should().NotThrow();
    }

    private static GroupRules RulesOf(string name, string state, bool swept, string direction = "fwd") =>
        name == "none" ? GroupRules.Unaffected : new GroupRules(true, ReadRule.Follow, WriteRule.Follow, new ActedState(state, direction, 1, "id1", 1, swept), null, false, true, []);

    private static void Attaches(Func<IRouterParticipant.IAttachment> prepare, bool attaches, string name = "S5")
    {
        if (attaches)
        {
            prepare().Dispose();
            return;
        }

        prepare.Should().Throw<InvalidOperationException>().WithMessage(name == "none" ? "*'items'*group 'g'*no state in view*" : "*'items'*group 'g'*Done and swept*");
    }
}
