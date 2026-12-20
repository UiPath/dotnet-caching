using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

public sealed class InstanceKeyOwnersLibraryTests
{
    private const string Group = "g1";

    [Fact]
    public void A_key_in_the_scan_of_a_library_cache_that_no_definition_owns_belongs_to_nobody()
    {
        // The scan is wider than the keys the definition owns, as a sharded format's was before each beginning had a scan of its own.
        var space = Space(wideScan: true);
        var ownership = InstanceKeyOwners.Of(space, Group);

        ownership("app:s:org-unit:7").Should().Be(InstanceKeyOwnership.Group);
        ownership("app:s:stray").Should().Be(InstanceKeyOwnership.Foreign, "the mover must not copy or delete a key no definition owns");
        ownership("app:s:{role:1}").Should().Be(InstanceKeyOwnership.Foreign);
    }

    [Fact]
    public void A_key_no_cache_owns_outside_every_library_scan_still_belongs_to_the_group()
    {
        var ownership = InstanceKeyOwners.Of(Space(wideScan: true), Group);

        ownership("app:other:key").Should().Be(InstanceKeyOwnership.Group);
    }

    [Fact]
    public void The_scans_of_a_definition_reach_only_its_own_keys()
    {
        var space = Space(wideScan: false);

        space.Patterns(Group, MoveSide.Standard).Should().Equal("app:s:org-unit:*");
        space.IsLibraryKey(Group, "app:s:stray").Should().BeFalse();
    }

    [Fact]
    public void Each_group_with_its_own_library_cache_is_the_only_owner_of_its_keys_for_the_final_owner_of_a_key()
    {
        var space = TwoGroups();

        InstanceKeyRegistration.FinalDataOwner(space, [Group, "g2"], "app:s:org-unit:7", RedisType.String).Should().Be("units");
        InstanceKeyRegistration.FinalDataOwner(space, [Group, "g2"], "app:s:role:7", RedisType.String).Should().Be("roles", "a key of the second group's cache is not a conflict with the first");
        space.OwnersOf("g2", MoveSide.Standard, "app:s:org-unit:7").Should().Equal(["units"], "the owner stays visible to another group, which treats the key as foreign");
    }

    [Fact]
    public void The_owners_of_a_key_are_asked_once_whatever_its_ownership()
    {
        var space = Substitute.For<IGroupKeySpace>();
        space.CacheIds(Group).Returns(["units"]);
        space.OwnersOf(Group, MoveSide.Standard, Arg.Any<string>(), Arg.Any<KeyMoveKind?>()).Returns(["units"]);

        var ownership = InstanceKeyOwners.Of(space, Group)("app:s:org-unit:7");

        ownership.Should().Be(InstanceKeyOwnership.Group);
        space.Received(1).OwnersOf(Group, MoveSide.Standard, "app:s:org-unit:7", Arg.Any<KeyMoveKind?>());
    }

    [Fact]
    public void A_library_key_of_another_group_is_foreign_to_a_group_whose_scan_reaches_it()
    {
        // The routed cache scans the whole standard keyspace and its predicate rejects the library key, so only the library owner can keep the mover from the key.
        var space = new RegisteredKeySpace([RoutedCache("items", Group, "app:s:items:"), LibraryCache("units", "g2", "org-unit", Redis())], "app:");
        var ownership = InstanceKeyOwners.Of(space, Group);

        ownership("app:s:org-unit:7").Should().Be(InstanceKeyOwnership.Foreign, "the key is another group's library cache's, so this group must neither copy nor delete it");
        ownership("app:s:items:1").Should().Be(InstanceKeyOwnership.Group);
        ownership("app:s:stray:1").Should().Be(InstanceKeyOwnership.Group, "a key no cache owns still belongs to the group of a routed scan that reaches it");
    }

    [Fact]
    public void A_key_in_the_scan_of_another_groups_library_cache_is_a_library_key_for_a_group_with_none_of_its_own()
    {
        var space = new RegisteredKeySpace([RoutedCache("items", Group, "app:s:items:"), LibraryCache("units", "g2", "org-unit", Redis())], "app:");

        space.IsLibraryKey(Group, "app:s:org-unit:7").Should().BeTrue();
        space.IsLibraryKey(Group, "app:s:stray:7").Should().BeFalse();
    }

    [Fact]
    public void A_routed_key_has_one_final_owner_beside_a_group_of_library_caches_alone()
    {
        var space = new RegisteredKeySpace([RoutedCache("items", Group, "app:s:items:"), LibraryCache("units", "g2", "org-unit", Redis())], "app:");

        InstanceKeyRegistration.FinalDataOwner(space, [Group, "g2"], "app:s:items:1", RedisType.String).Should().Be("items", "an owner counts in its own group only");
        InstanceKeyRegistration.FinalDataOwner(space, [Group, "g2"], "app:s:org-unit:1", RedisType.String).Should().Be("units");
        InstanceKeyRegistration.FinalDataOwner(space, [Group, "g2"], "app:s:stray:1", RedisType.String).Should().BeNull();
    }

    [Fact]
    public void A_key_two_groups_both_own_has_no_final_owner()
    {
        var space = new RegisteredKeySpace([RoutedCache("items", Group, "app:s:org-unit:"), LibraryCache("units", "g2", "org-unit", Redis())], "app:");

        InstanceKeyRegistration.FinalDataOwner(space, [Group, "g2"], "app:s:org-unit:1", RedisType.String).Should().BeNull();
    }

    [Fact]
    public void A_key_a_library_cache_owns_that_is_shaped_like_a_staging_record_is_its_data_on_both_sides()
    {
        // The factory cache of an unsharded format can write a key that ends as a staging record does, on the destination as well as the source.
        var staged = "app:s:org-unit:order-7:stg:" + new string('a', 32);
        var space = Space(wideScan: false);
        var source = Substitute.For<IDatabase>();
        source.Multiplexer.Returns(Substitute.For<IConnectionMultiplexer>());
        var destination = Substitute.For<IDatabase>();
        destination.Multiplexer.Returns(Substitute.For<IConnectionMultiplexer>());
        using var views = MoveViews.Create(source, destination, string.Empty);
        InstanceSide SideOf(RecordSide record) => new(views, record, new MoveKeyNames(string.Empty, "lib:", cluster: false), new SideCapabilities([], ScanMode.PerShard, false, [], []), ["app:"], libraryOwns: key => space.OwnsLibraryKey(Group, key));
        var registration = new InstanceKeyRegistration((key, _) => space.OwnsLibraryKey(Group, key) ? "units" : null, LibraryOwns: key => space.OwnsLibraryKey(Group, key));

        registration.Classify(SideOf(RecordSide.Src), staged, RedisType.String, out var onSource).Should().Be(InstanceKeyClass.Data);
        onSource.Should().Be("units");
        registration.Classify(SideOf(RecordSide.Dst), staged, RedisType.String, out var onDestination).Should().Be(InstanceKeyClass.Data, "the factory wrote it, so it must not block the start as a staging record");
        onDestination.Should().Be("units");
        new InstanceKeyRegistration((_, _) => null).Classify(SideOf(RecordSide.Dst), staged, RedisType.String, out _).Should().Be(InstanceKeyClass.TransferRecord);
        registration.Classify(SideOf(RecordSide.Dst), "app:s:other:x:stg:" + new string('a', 32), RedisType.String, out _).Should().Be(InstanceKeyClass.TransferRecord, "no library cache owns it");
    }

    [Fact]
    public void The_final_owner_of_a_library_key_shaped_like_a_staging_record_is_its_library_cache()
    {
        var staged = "app:s:org-unit:order-7:stg:" + new string('a', 32);
        var space = Space(wideScan: false);

        InstanceKeyRegistration.FinalOwnerOf(space, [Group])(staged, RedisType.String).Should().Be("units");
        InstanceKeyRegistration.FinalOwnerOf(space, [Group])("app:s:other:x:stg:" + new string('a', 32), RedisType.String).Should().BeNull("no library cache owns it");
    }

    [Fact]
    public void A_key_is_retired_only_when_one_library_cache_alone_owns_it()
    {
        var space = new RegisteredKeySpace([RoutedCache("items", Group, "app:s:org-unit:7"), LibraryCache("units", Group, "org-unit", Redis()), LibraryCache("roles", "g2", "role", Redis())], "app:");
        var retires = InstanceKeyOwners.RetirementOf(space, Group, new HashSet<string> { "units", "roles" });

        retires("app:s:org-unit:8").Should().BeTrue();
        retires("app:s:org-unit:7").Should().BeNull("a routed cache and a library cache both own it, so the mover must not delete it");
        retires("app:s:stray:1").Should().BeFalse();
        retires("app:s:items:1").Should().BeFalse();
    }
    private static IRedisKeyStrategy Redis() =>
        RedisKeyStrategies.Resolve(new RedisCacheOptions(), new CacheOptions { KeyNamespace = "app" }, typeof(RedisCache));

    private static KeyMoveCache RoutedCache(string name, string group, string ownedPrefix)
    {
        bool Owns(string key) => key.StartsWith(ownedPrefix, StringComparison.Ordinal);
        return new KeyMoveCache(name, group, false, false, false, null, "app:s:*", key => key, key => Owns(key) ? key : null, "app:s:*", key => key, key => Owns(key) ? key : null, Owns, Owns);
    }
    private static RegisteredKeySpace TwoGroups()
    {
        var redis = RedisKeyStrategies.Resolve(new RedisCacheOptions(), new CacheOptions { KeyNamespace = "app" }, typeof(RedisCache));
        return new RegisteredKeySpace([LibraryCache("units", Group, "org-unit", redis), LibraryCache("roles", "g2", "role", redis)], "app:");
    }

    private static KeyMoveCache LibraryCache(string name, string group, string prefix, IRedisKeyStrategy redis)
    {
        var keyspace = LibraryKeyspace.Of(LibraryCacheDefinition.Create<Item>(name, KnownCacheProviderNames.Redis, new PrefixCacheKeyStrategy(prefix)), redis);
        var pattern = keyspace.Patterns[0];
        return new KeyMoveCache(name, group, false, false, false, null, pattern, key => key, key => keyspace.Owns(key) ? key : null, pattern, key => key, key => keyspace.Owns(key) ? key : null, keyspace.Owns, keyspace.Owns)
        {
            Library = keyspace,
            StandardPatterns = [.. keyspace.Patterns],
        };
    }
    private static RegisteredKeySpace Space(bool wideScan)
    {
        var redis = RedisKeyStrategies.Resolve(new RedisCacheOptions(), new CacheOptions { KeyNamespace = "app" }, typeof(RedisCache));
        var keyspace = LibraryKeyspace.Of(LibraryCacheDefinition.Create<Item>("units", KnownCacheProviderNames.Redis, new PrefixCacheKeyStrategy("org-unit")), redis);
        var patterns = wideScan ? ["app:s:*"] : keyspace.Patterns;
        var cache = new KeyMoveCache("units", Group, false, false, false, null, patterns[0], key => key, key => keyspace.Owns(key) ? key : null, patterns[0], key => key, key => keyspace.Owns(key) ? key : null, keyspace.Owns, keyspace.Owns)
        {
            Library = keyspace,
            StandardPatterns = [.. patterns],
        };
        return new RegisteredKeySpace([cache], "app:");
    }
}
