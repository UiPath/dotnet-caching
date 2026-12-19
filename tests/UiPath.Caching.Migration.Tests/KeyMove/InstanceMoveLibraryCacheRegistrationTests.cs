using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

public sealed class InstanceMoveLibraryCacheRegistrationTests
{
    private const string Group = "g1";
    private const string Other = "g2";
    private const string Library = "lib:";

    private static readonly LibraryCacheDefinition<Item> Units = Definition("units", "org-unit");

    [Fact]
    public void A_library_cache_is_a_cache_of_the_move_that_owns_the_keys_its_factory_cache_writes()
    {
        var setup = Build(moves => moves.AddLibraryCache(Units, Group));

        var cache = setup.Caches.Single(c => c.Name == "units");
        cache.Group.Should().Be(Group);
        cache.Kind.Should().Be(KeyMoveKind.String);
        cache.StandardPattern.Should().Be("lib:s:org-unit:*");
        cache.Library!.StrategyPrefix.Should().Be("org-unit:");
        setup.KeySpace.OwnersOf(Group, MoveSide.Standard, "lib:s:org-unit:7").Should().Equal("units");
        setup.KeySpace.OwnersOf(Group, MoveSide.Standard, "lib:s:org-unit:a:b").Should().Equal("units");
    }

    [Fact]
    public void A_library_cache_key_is_movable_as_it_is_with_the_key_it_has()
    {
        var setup = Build(moves => moves.AddLibraryCache(Units, Group));

        var inspection = setup.KeySpace.Inspect(Group, MoveSide.Standard, "lib:s:org-unit:7");

        inspection.Owners.Should().Equal("units");
        inspection.Blockers.Should().BeEmpty();
        var map = inspection.Map(TimeSpan.FromDays(1));
        map.Valid.Should().BeTrue();
        map.Movable.Should().BeTrue();
        setup.KeySpace.IsMovable(Group, MoveSide.Standard, "units", "lib:s:org-unit:7", TimeSpan.FromDays(1)).Should().BeTrue();
    }

    [Fact]
    public void A_key_of_another_prefix_is_not_owned_by_a_library_cache()
    {
        var setup = Build(moves => moves.AddLibraryCache(Units, Group));

        setup.KeySpace.OwnersOf(Group, MoveSide.Standard, "lib:s:org-units:7").Should().BeEmpty();
        setup.KeySpace.OwnersOf(Group, MoveSide.Standard, "lib:s:other:7").Should().BeEmpty();
        setup.KeySpace.OwnersOf(Group, MoveSide.Standard, "lib:n:items:7").Should().Equal("items");
    }

    [Fact]
    public void Two_library_caches_with_apart_prefixes_each_own_their_keys()
    {
        var setup = Build(moves => moves.AddLibraryCache(Units, Group).AddLibraryCache(Definition("roles", "role"), Group));

        setup.KeySpace.OwnersOf(Group, MoveSide.Standard, "lib:s:org-unit:1").Should().Equal("units");
        setup.KeySpace.OwnersOf(Group, MoveSide.Standard, "lib:s:role:1").Should().Equal("roles");
    }

    [Fact]
    public void A_key_owned_by_two_library_caches_has_no_owner()
    {
        var setup = Build(moves => moves.AddLibraryCache(Units, Group).AddLibraryCache(Definition("nested", "org-unit:team"), Group));

        // The caches overlap, which the start refuses; the inventory never counts such a key as a cache's own.
        setup.KeySpace.OwnersOf(Group, MoveSide.Standard, "lib:s:org-unit:team:1").Should().BeEquivalentTo("units", "nested");
        InstanceKeyRegistration.FinalDataOwner(setup.KeySpace, [Group], "lib:s:org-unit:team:1", RedisType.String).Should().BeNull();
        InstanceKeyRegistration.FinalDataOwner(setup.KeySpace, [Group], "lib:s:org-unit:1", RedisType.String).Should().Be("units");
    }

    [Fact]
    public void The_final_owner_of_a_library_cache_key_is_the_cache_and_the_key_of_no_cache_has_none()
    {
        var setup = Build(moves => moves.AddLibraryCache(Units, Group));

        InstanceKeyRegistration.FinalDataOwner(setup.KeySpace, [Group], "lib:s:org-unit:7", RedisType.String).Should().Be("units");
        InstanceKeyRegistration.FinalDataOwner(setup.KeySpace, [Group], "lib:s:stray:7", RedisType.String).Should().BeNull();
    }

    [Theory]
    [InlineData(KnownCacheProviderNames.Redis)]
    [InlineData(KnownCacheProviderNames.InMemoryRedis)]
    [InlineData(KnownCacheProviderNames.InMemoryRedisStreams)]
    [InlineData(KnownCacheProviderNames.InMemoryRedisPubSub)]
    public void A_cache_of_a_provider_that_keeps_its_data_in_redis_is_accepted(string provider)
    {
        var act = () => Build(moves => moves.AddLibraryCache(LibraryCacheDefinition.Create<Item>("units", provider, new PrefixCacheKeyStrategy("org-unit")), Group));

        act.Should().NotThrow();
    }

    [Fact]
    public void A_cache_of_the_memory_provider_has_no_keys_to_move_and_is_refused()
    {
        var act = () => Build(moves => moves.AddLibraryCache(LibraryCacheDefinition.Create<Item>("units", KnownCacheProviderNames.InMemory, new PrefixCacheKeyStrategy("org-unit")), Group));

        act.Should().Throw<InvalidOperationException>().WithMessage("*'units'*keeps no data in Redis*");
    }

    [Fact]
    public void A_library_cache_of_a_group_that_was_not_added_is_refused()
    {
        var act = () => Build(moves => moves.AddLibraryCache(Units, Other));

        act.Should().Throw<InvalidOperationException>().WithMessage($"*'units'*'{Other}'*was not added*");
    }

    [Fact]
    public void A_library_cache_named_as_another_cache_of_the_move_is_refused()
    {
        var routed = () => Build(moves => moves.AddLibraryCache(Definition("items", "org-unit"), Group));
        var twice = () => Build(moves => moves.AddLibraryCache(Units, Group).AddLibraryCache(Definition("units", "role"), Group));

        routed.Should().Throw<InvalidOperationException>().WithMessage("*'items'*added twice*");
        twice.Should().Throw<InvalidOperationException>().WithMessage("*'units'*added twice*");
    }

    [Fact]
    public void A_library_cache_of_a_key_move_is_refused_since_only_an_instance_move_copies_its_keys()
    {
        var builder = new RouterBuilder().Add(Cache("items", Group));

        var act = () => builder.UseKeyMove(Stages(), moves => Groups(moves, Group).AddLibraryCache(Units, Group)).BuildKeyMove(Redis());

        act.Should().Throw<InvalidOperationException>().WithMessage("*'units'*instance move*");
    }

    [Fact]
    public void A_library_cache_needs_the_application_redis_key_strategy_to_be_built()
    {
        var builder = new RouterBuilder().Add(Cache("items", Group));

        var act = () => builder.UseInstanceMove(Options(Group), moves => Groups(moves, Group).AddLibraryCache(Units, Group)).BuildKeyMove();

        act.Should().Throw<InvalidOperationException>().WithMessage("*'units'*Redis key strategy*");
    }

    [Fact]
    public void A_library_cache_outside_the_library_key_prefix_is_refused_since_the_inventory_would_not_count_its_keys_as_owned()
    {
        var builder = new RouterBuilder().Add(Cache("items", Group));
        var other = RedisKeyStrategies.Resolve(new RedisCacheOptions(), new CacheOptions { KeyNamespace = "app" }, typeof(RedisCache));

        var act = () => builder.UseInstanceMove(Options(Group), moves => Groups(moves, Group).AddLibraryCache(Units, Group)).BuildKeyMove(other);

        act.Should().Throw<InvalidOperationException>().WithMessage($"*'units'*'app:s:org-unit:'*'{Library}'*");
    }

    [Theory]
    [InlineData("lib:mx", "claim")]
    [InlineData("lib:mg", "control")]
    public void A_library_cache_that_could_overlap_a_key_space_the_move_writes_in_is_refused(string keyNamespace, string space)
    {
        var builder = new RouterBuilder().Add(Cache("items", Group));
        var inside = RedisKeyStrategies.Resolve(new RedisCacheOptions(), new CacheOptions { KeyNamespace = keyNamespace }, typeof(RedisCache));

        var act = () => builder.UseInstanceMove(Options(Group), moves => Groups(moves, Group).AddLibraryCache(Units, Group)).BuildKeyMove(inside);

        act.Should().Throw<InvalidOperationException>().WithMessage($"*'units'*move key space*'lib:{(space == "claim" ? "mx" : "mg")}:*'*");
    }
    [Fact]
    public void Arguments_are_checked()
    {
        var noDefinition = () => new KeyMoveBuilder().AddLibraryCache(null!, Group);
        var noGroup = () => new KeyMoveBuilder().AddLibraryCache(Units, " ");

        noDefinition.Should().Throw<ArgumentNullException>().WithParameterName("definition");
        noGroup.Should().Throw<ArgumentException>().WithParameterName("group");
    }

    [Fact]
    public void A_move_with_only_library_caches_in_a_group_has_a_cache_in_that_group()
    {
        var builder = new RouterBuilder().Add(Cache("items", Group));

        var setup = builder.UseInstanceMove(Options(Group, Other), moves => Groups(moves, Group).AddGroup(Other).AddLibraryCache(Units, Other)).BuildKeyMove(Redis())!;

        setup.Caches.Where(c => c.Group == Other).Select(c => c.Name).Should().Equal("units");
    }

    [Fact]
    public void A_sharded_redis_key_format_gives_the_cache_the_scan_of_its_wrapped_keys_and_no_scan_of_the_whole_keyspace()
    {
        var builder = new RouterBuilder().Add(Cache("items", Group));
        var sharded = RedisKeyStrategies.Resolve(new RedisCacheOptions { KeyFormat = RedisKeyFormat.Create(':', shardKey: true) }, new CacheOptions { KeyNamespace = "lib" }, typeof(RedisCache));

        var setup = builder.UseInstanceMove(Options(Group), moves => Groups(moves, Group).AddLibraryCache(Units, Group)).BuildKeyMove(sharded)!;

        setup.KeySpace.PatternsOf(Group, "units", MoveSide.Standard).Should().Equal("lib:s:{org-unit:*");
        setup.KeySpace.Patterns(Group, MoveSide.Standard).Should().NotContain("lib:s:*");
        setup.KeySpace.OwnersOf(Group, MoveSide.Standard, "lib:s:{org-unit:7}").Should().Equal("units");
        setup.KeySpace.OwnersOf(Group, MoveSide.Standard, "lib:s:org-unit:7").Should().BeEmpty("an unwrapped key is one the format never writes");
        setup.KeySpace.OwnersOf(Group, MoveSide.Standard, "lib:s:{role:7}").Should().BeEmpty();
    }
    [Theory]
    [InlineData("no_prefix")]
    [InlineData("default")]
    public void A_library_cache_whose_key_strategy_has_no_fixed_prefix_is_refused_when_it_is_added(string strategy)
    {
        ICacheKeyStrategy keys = strategy == "default" ? new DefaultCacheKeyStrategy() : new NoPrefix();

        var act = () => new KeyMoveBuilder().AddLibraryCache(LibraryCacheDefinition.Create<Item>("plain", KnownCacheProviderNames.Redis, keys), Group);

        act.Should().Throw<ArgumentException>().WithParameterName("definition").WithMessage("*'plain'*PrefixCacheKeyStrategy*");
    }

    [Fact]
    public void A_library_cache_is_refused_when_the_application_names_its_redis_keys_with_a_custom_strategy()
    {
        var builder = new RouterBuilder().Add(Cache("items", Group));
        var strategy = Substitute.For<IRedisKeyStrategy>();
        strategy.GetRedisKey(Arg.Any<CacheKey>()).Returns(call => (RedisKey)(Library + "s:" + call.Arg<CacheKey>().Name));

        var act = () => builder.UseInstanceMove(Options(Group), moves => Groups(moves, Group).AddLibraryCache(Units, Group)).BuildKeyMove(strategy);

        act.Should().Throw<InvalidOperationException>().WithMessage("*'units'*custom IRedisKeyStrategy*");
    }

    [Theory]
    [InlineData(" org-unit")]
    [InlineData("{org-unit")]
    public void A_library_cache_whose_prefix_the_key_normalization_or_a_hash_tag_would_change_is_refused_when_it_is_added(string prefix)
    {
        var act = () => new KeyMoveBuilder().AddLibraryCache(Definition("units", prefix), Group);

        act.Should().Throw<ArgumentException>().WithParameterName("definition").WithMessage("*'units'*");
    }

    [Fact]
    public void A_router_with_only_library_caches_in_its_instance_move_has_the_caches_it_needs()
    {
        var builder = new RouterBuilder();

        var setup = builder.UseInstanceMove(Options(Group), moves => moves.UseLibraryKeyPrefix(Library).AddGroup(Group).AddLibraryCache(Units, Group)).BuildKeyMove(Redis())!;

        setup.Caches.Should().ContainSingle().Which.Name.Should().Be("units");
        builder.HasLibraryCaches.Should().BeTrue();
        builder.KeyMoveGroupCount.Should().Be(1);
    }

    [Theory]
    [InlineData("org-unit", "org-unit-id-per-key")]
    [InlineData("user-folder-permissions", "user-folder-permissions-generation")]
    public void A_prefix_that_starts_another_as_text_is_apart_from_it_once_the_separator_is_counted(string shorter, string longer)
    {
        var setup = Build(moves => moves.AddLibraryCache(Definition("short", shorter, ':'), Group).AddLibraryCache(Definition("long", longer, ':'), Group));

        setup.KeySpace.OwnersOf(Group, MoveSide.Standard, $"lib:s:{shorter}:1").Should().Equal("short");
        setup.KeySpace.OwnersOf(Group, MoveSide.Standard, $"lib:s:{longer}:1").Should().Equal("long");
        LibraryKeyspaceGates.Check(InstanceGateInputs.LibraryKeyspacesOf(setup.Caches)).Should().BeNull();
    }

    [Fact]
    public void Two_definitions_of_one_cache_with_the_same_prefix_provider_and_value_type_in_one_group_are_one_owner()
    {
        var plain = Definition("tenant-migrated", "tasks-proxy-tenant-migrated-v1", ':');
        var locking = LibraryCacheDefinition.Create<Item>("tenant-migrated-locking", KnownCacheProviderNames.Redis, new PrefixCacheKeyStrategy("tasks-proxy-tenant-migrated-v1", ':'), new CachePolicy { LocalExpiration = TimeSpan.FromSeconds(5) });

        var setup = Build(moves => moves.AddLibraryCache(plain, Group).AddLibraryCache(locking, Group));

        var cache = setup.Caches.Single(c => c.Library is not null);
        cache.Name.Should().Be("tenant-migrated", "the owner is the first name in ordinal order, whichever was added first");
        setup.KeySpace.OwnersOf(Group, MoveSide.Standard, "lib:s:tasks-proxy-tenant-migrated-v1:7").Should().Equal("tenant-migrated");
        InstanceKeyRegistration.FinalDataOwner(setup.KeySpace, [Group], "lib:s:tasks-proxy-tenant-migrated-v1:7", RedisType.String).Should().Be("tenant-migrated");
        LibraryKeyspaceGates.Check(InstanceGateInputs.LibraryKeyspacesOf(setup.Caches)).Should().BeNull();
    }

    [Fact]
    public void The_same_definition_added_twice_is_one_owner_and_not_a_duplicate_name()
    {
        var setup = Build(moves => moves.AddLibraryCache(Units, Group).AddLibraryCache(Units, Group));

        setup.Caches.Count(c => c.Library is not null).Should().Be(1);
        setup.KeySpace.OwnersOf(Group, MoveSide.Standard, "lib:s:org-unit:7").Should().Equal("units");
    }

    [Fact]
    public void The_owner_of_two_definitions_of_one_cache_does_not_depend_on_the_order_they_were_added()
    {
        var one = Definition("b-cache", "same", ':');
        var two = Definition("a-cache", "same", ':');

        var forward = Build(moves => moves.AddLibraryCache(one, Group).AddLibraryCache(two, Group));
        var reverse = Build(moves => moves.AddLibraryCache(two, Group).AddLibraryCache(one, Group));

        forward.Caches.Single(c => c.Library is not null).Name.Should().Be("a-cache");
        reverse.Caches.Single(c => c.Library is not null).Name.Should().Be("a-cache");
    }

    [Fact]
    public void Two_definitions_with_one_prefix_in_two_groups_are_refused()
    {
        var builder = new RouterBuilder().Add(Cache("items", Group));

        var act = () => builder.UseInstanceMove(Options(Group, Other), moves => Groups(moves, Group).AddGroup(Other).AddLibraryCache(Definition("one", "same"), Group).AddLibraryCache(Definition("two", "same"), Other)).BuildKeyMove(Redis());

        act.Should().Throw<InvalidOperationException>().WithMessage("*'one'*'two'*same keys*group*");
    }

    [Fact]
    public void Two_definitions_with_one_prefix_and_another_provider_or_value_type_are_refused()
    {
        var redis = LibraryCacheDefinition.Create<Item>("one", KnownCacheProviderNames.Redis, new PrefixCacheKeyStrategy("same"));
        var layered = LibraryCacheDefinition.Create<Item>("two", KnownCacheProviderNames.InMemoryRedis, new PrefixCacheKeyStrategy("same"));
        var other = LibraryCacheDefinition.Create<string>("two", KnownCacheProviderNames.Redis, new PrefixCacheKeyStrategy("same"));

        var provider = () => Build(moves => moves.AddLibraryCache(redis, Group).AddLibraryCache(layered, Group));
        var value = () => Build(moves => moves.AddLibraryCache(redis, Group).AddLibraryCache(other, Group));

        provider.Should().Throw<InvalidOperationException>().WithMessage("*'one'*'two'*same keys*provider*");
        value.Should().Throw<InvalidOperationException>().WithMessage("*'one'*'two'*same keys*value type*");
    }
    private static KeyMoveSetup Build(Action<KeyMoveBuilder> add)
    {
        var builder = new RouterBuilder().Add(Cache("items", Group));
        return builder.UseInstanceMove(Options(Group), moves => add(Groups(moves, Group))).BuildKeyMove(Redis())!;
    }

    private static LibraryCacheDefinition<Item> Definition(string name, string prefix, char? separator = null) =>
        LibraryCacheDefinition.Create<Item>(name, KnownCacheProviderNames.Redis, new PrefixCacheKeyStrategy(prefix, separator));

    private static IRedisKeyStrategy Redis() =>
        RedisKeyStrategies.Resolve(new RedisCacheOptions(), new CacheOptions { KeyNamespace = "lib" }, typeof(RedisCache));

    private static KeyMoveBuilder Groups(KeyMoveBuilder moves, string group) =>
        moves.UseLibraryKeyPrefix(Library).AddGroup(group).AddCache(new KeyMoveCacheRegistration
        {
            Name = "items",
            Group = group,
            InPlacePattern = "items:*",
            ParseInPlaceKey = key => key,
            StandardKeyFormat = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib", "n"),
        });

    private static InstanceMoveOptions Options(params string[] groups) => new() { Source = Connector(), StageSource = Stages(), Groups = groups, ClockRegressionBound = TimeSpan.Zero };

    private static IntFlagStageSource Stages() => new((_, _, _) => ValueTask.FromResult(0));

    private static IRedisConnector Connector() => InterceptingProxy.Wrap<IRedisConnector>(null!, (_, _) => null);

    private static RouterCacheRegistration<Item> Cache(string name, string group) => new()
    {
        Name = name,
        Group = group,
        Source = new FakeBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch)),
        RedisKey = key => key,
    };

    private sealed class NoPrefix : ICacheKeyStrategy
    {
        public CacheKey GetCacheKey<T>(CacheKey key) => key;
    }
}
