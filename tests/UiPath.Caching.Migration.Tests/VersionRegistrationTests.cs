using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests;

// A versioned cache maps every version to its key, declares the version before it, and binds a client per other version over the same key move steps.
public sealed class VersionRegistrationTests : RouterTestBase
{
    public static TheoryData<bool> Kinds => [false, true];

    private static SegmentVersionFormat LFormat { get; } = new("l:", ":");

    [Fact]
    public void A_versioned_cache_owns_its_version_topics_and_not_the_bare_topic_it_never_reads()
    {
        var builder = Register(hash: false, version: () => "v2", previous: "v1");
        var options = new CacheOptions { KeyNamespace = "ns" };
        var prefix = new PrefixStrategy(RedisKeyspaces.Streams, options).GetRedisKey(string.Empty).ToString();

        var owns = RouterServiceCollectionExtensions.OwnStreams(RouterServiceCollectionExtensions.UnversionedStreamCaches(builder), RouterServiceCollectionExtensions.StreamCacheVersions(builder), options);

        owns(prefix + "router:items@v2").Should().BeTrue();
        owns(prefix + "router:items@v1").Should().BeTrue();
        owns(prefix + "router:items").Should().BeFalse("a versioned cache subscribes only to its version topics, so the bare one is another writer's");
    }

    [Fact]
    public void The_maintainer_keys_probed_for_claims_are_those_of_the_topics_the_stack_owns_and_no_synthetic_version_topic()
    {
        var builder = Register(hash: false, version: () => "v2", previous: "v1");
        var options = new CacheOptions { KeyNamespace = "ns" };
        var prefix = new PrefixStrategy(RedisKeyspaces.Streams, options).GetRedisKey(string.Empty).ToString();

        var keys = RouterServiceCollectionExtensions.OwnStreamKeys(RouterServiceCollectionExtensions.UnversionedStreamCaches(builder), RouterServiceCollectionExtensions.StreamCacheVersions(builder), options);

        keys.Should().BeEquivalentTo([prefix + "router:items@v2", prefix + "router:items@v1"]);
    }
    [Theory]
    [MemberData(nameof(Kinds))]
    public void A_version_without_a_key_format_is_refused(bool hash)
    {
        var act = () => Register(hash, version: () => "v2", defaultFormat: false);

        act.Should().Throw<ArgumentException>().WithMessage("*'items'*StandardKeyFormat*'version' part*");
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public void A_key_format_whose_own_version_key_is_not_the_router_key_is_refused(bool hash)
    {
        var act = () => Register(hash, version: () => "v2", redisKey: key => $"other:v2:{key}");

        act.Should().Throw<ArgumentException>().WithMessage("*StandardKeyFormat*own version*RedisKey*");
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public void A_key_format_with_no_version_part_is_refused(bool hash)
    {
        var act = () => Register(hash, version: () => "v2", format: new RedisStandardKeyFormat(RedisKeyFormat.Colon, "l", "items"));

        act.Should().Throw<ArgumentException>().WithMessage("*must declare a 'version' part*");
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public void Parts_that_set_the_version_themselves_are_refused(bool hash)
    {
        var act = () => Register(hash, version: () => "v2", parts: SegmentVersionFormat.Of("v2"));

        act.Should().Throw<ArgumentException>().WithMessage("*leave the version to Version*");
    }

    [Fact]
    public void Another_version_key_keeps_the_prefix_the_router_key_puts_before_the_format()
    {
        var keys = VersionedRedisKeys.Create(LFormat, StandardKeyParts.None, "v2", k => "pre:" + Versioned(k, "v2"), "items", "registration");

        keys.KeyOf("k", "v1").Should().Be("pre:l:v1:k");
        keys.KeyOf("k", "v2").Should().Be("pre:l:v2:k");
        keys.SweepPattern.Should().Be("pre:l:*:*");
        keys.VersionOf("pre:l:v1:k").Should().Be("v1");
        keys.VersionOf("xyz:l:v1:k").Should().BeNull("a key under another prefix is not the cache's");
    }

    [Fact]
    public async Task A_version_key_in_the_reserved_keyspace_is_refused_and_never_a_sweep_candidate()
    {
        var reserved = new StackReservedKeyspace();
        var keys = VersionedRedisKeys.Create(LFormat, StandardKeyParts.None, "v2", k => "pre:" + Versioned(k, "v2"), "items", "registration", reserved);
        var sweep = new RecordingSweep();

        keys.KeyOf("k", "v1").Should().Be("pre:l:v1:k", "nothing is reserved yet");
        reserved.Reserve("pre:l:v1:");
        keys.Invoking(k => k.KeyOf("k", "v1")).Should().Throw<InvalidOperationException>().WithMessage("*'items'*pre:l:v1:*");
        keys.KeyOf("k", "v3").Should().Be("pre:l:v3:k");
        await keys.SweepAsync(sweep, ["v1", "v3"], "items", TestContext.Current.CancellationToken);

        sweep.Calls.Single().Owned("pre:l:v3:k").Should().BeTrue();
        sweep.Calls.Single().Owned("pre:l:v1:k").Should().BeFalse("a key in the reserved keyspace is never swept");
    }
    [Theory]
    [InlineData("l:~west~v1~items:k", "v1")]
    [InlineData("l:~east~v1~items:k", null)]
    [InlineData("l:~west~v1~other:k", null)]
    [InlineData("m:~west~v1~items:k", null)]
    public void A_key_is_owned_only_under_the_prefix_with_the_cache_parts(string key, string? version)
    {
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "l", "items", "region", "version");
        var parts = new StandardKeyParts(format.Parts, "west", null);
        var keys = VersionedRedisKeys.Create(format, parts, "v2", k => format.Format(k, new StandardKeyParts(format.Parts, "west", "v2")), "items", "registration");

        keys.VersionOf(key).Should().Be(version);
        keys.SweepPattern.Should().Be(format.Pattern(parts));
    }

    [Theory]
    [InlineData(false, "v2")]
    [InlineData(true, "v2")]
    [InlineData(false, "v+1")]
    [InlineData(true, " ")]
    public void A_previous_version_equal_to_the_version_or_outside_the_grammar_is_refused(bool hash, string previous)
    {
        var act = () => Register(hash, version: () => "v2", previous: previous);

        act.Should().Throw<ArgumentException>().WithMessage("*PreviousVersion*");
    }

    [Theory]
    [InlineData(false, true, false)]
    [InlineData(true, true, false)]
    [InlineData(false, false, true)]
    [InlineData(true, false, true)]
    public void A_previous_version_or_a_key_format_without_a_version_is_refused(bool hash, bool withPrevious, bool withFormat)
    {
        var act = () => Register(hash, version: null, previous: withPrevious ? "v1" : null, defaultFormat: withFormat);

        act.Should().Throw<ArgumentException>().WithMessage("*no Version*");
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public void A_well_formed_versioned_registration_is_accepted(bool hash)
    {
        var act = () => Register(hash, version: () => "v2", previous: "v1");

        act.Should().NotThrow();
    }

    [Fact]
    public void The_key_move_cache_maps_another_version_to_its_standard_key_and_pattern_and_keeps_the_previous_version()
    {
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib:n", "items", "version");
        var setup = KeyMoveSetupOf(format);

        var cache = setup.Caches.Single();

        cache.Version.Should().Be("v2");
        cache.PreviousVersion.Should().Be("v1");
        cache.FormatStandardOf!("k", "v1").Should().Be(format.Format("k", new StandardKeyParts(format.Parts, "v1")));
        cache.FormatStandardOf("k", "v2").Should().Be(cache.FormatStandard("k"));
        cache.StandardPatternOf!("v1").Should().Be(format.Pattern(new StandardKeyParts(format.Parts, "v1")));
    }

    [Fact]
    public void A_compat_set_names_the_standard_key_of_the_own_version_and_of_every_member_by_the_first_member()
    {
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib:n", "items", "version");
        var setup = KeyMoveSetupOf(format, compatibleWith: ["v1", "v0"]);
        var cache = setup.Caches.Single();
        var anchor = format.Format("k", new StandardKeyParts(format.Parts, "v1"));

        cache.FormatStandard("k").Should().Be(anchor);
        cache.FormatStandardOf!("k", "v2").Should().Be(anchor);
        cache.FormatStandardOf("k", "v0").Should().Be(anchor);
        cache.FormatStandardOf("k", "v9").Should().Be(format.Format("k", new StandardKeyParts(format.Parts, "v9")), "a version outside the set keeps its own name");
        cache.StandardPatternOf!("v0").Should().Be(format.Pattern(new StandardKeyParts(format.Parts, "v1")));
        cache.InPlacePatternOf!("v1").Should().Be(LFormat.Pattern(SegmentVersionFormat.Of("v1")), "the in-place keys stay per version");
        cache.InPlaceKeyOf!("k", "v1").Should().Be(Versioned("k", "v1"));
        setup.KeySpace.OwnersOf("g1", MoveSide.Standard, anchor).Should().Equal("items");
    }

    [Theory]
    [InlineData("")]
    [InlineData("v1,v1")]
    [InlineData("v1,v2")]
    [InlineData("v 1")]
    public void A_compat_set_that_is_empty_repeats_a_version_names_the_own_version_or_breaks_the_part_rule_is_refused(string members)
    {
        var act = () => KeyMoveSetupOf(new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib:n", "items", "version"), compatibleWith: members.Split(',', StringSplitOptions.RemoveEmptyEntries));

        act.Should().Throw<InvalidOperationException>().WithMessage("*CompatibleWith*'items'*");
    }

    [Fact]
    public void A_compat_set_on_a_cache_whose_standard_keys_carry_no_version_is_refused()
    {
        var act = () => new RouterBuilder()
            .Add(Unversioned())
            .UseKeyMove(new FixedStage(), km => km
                .UseLibraryKeyPrefix("lib:")
                .AddGroup("g1")
                .AddCache(new KeyMoveCacheRegistration
                {
                    Name = "plain",
                    Group = "g1",
                    InPlacePattern = "plain:*",
                    ParseInPlaceKey = key => key,
                    StandardKeyFormat = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib:n", "plain"),
                    CompatibleWith = ["v1"],
                }))
            .BuildKeyMove();

        act.Should().Throw<InvalidOperationException>().WithMessage("*CompatibleWith*'plain'*version*");
    }

    [Fact]
    public void The_key_move_cache_scans_the_router_keys_of_a_version_in_place()
    {
        var setup = KeyMoveSetupOf(new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib:n", "items", "version"));

        setup.Caches.Single().InPlacePatternOf!("v1").Should().Be(LFormat.Pattern(SegmentVersionFormat.Of("v1")));
    }

    [Fact]
    public void A_key_move_cache_takes_its_version_from_the_router_only()
    {
        var standard = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib:n", "items", "version");
        var setup = new RouterBuilder()
            .Add(new RouterCacheRegistration<Item>
            {
                Name = "items",
                Group = "g1",
                Source = new FakeBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch)),
                RedisKey = key => "l:" + key,
            })
            .UseKeyMove(new FixedStage(), km => km
                .UseLibraryKeyPrefix("lib:")
                .AddGroup("g1")
                .AddCache(new KeyMoveCacheRegistration
                {
                    Name = "items",
                    Group = "g1",
                    InPlacePattern = "l:*",
                    ParseInPlaceKey = key => key.StartsWith("l:", StringComparison.Ordinal) ? key[2..] : null,
                    StandardKeyFormat = standard,
                    Version = () => "v7",
                    InPlaceKeysHaveNoVersion = true,
                }))
            .BuildKeyMove()!;

        var cache = setup.Caches.Single();

        cache.Version.Should().BeNull("an unversioned router cache keeps no version set");
        cache.FormatStandard("k").Should().Be(standard.Format("k", new StandardKeyParts(standard.Parts, "v7")));
    }

    [Fact]
    public void A_router_key_that_throws_on_the_probe_is_refused_with_the_cache_and_the_cause()
    {
        var act = () => VersionedRedisKeys.Create(LFormat, StandardKeyParts.None, "v2", _ => throw new FormatException("no such tenant"), "items", "registration");

        act.Should().Throw<ArgumentException>().WithMessage("*'items'*no such tenant*").WithInnerException<FormatException>();
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public void A_bound_versioned_cache_whose_versions_have_no_standard_key_of_their_own_is_refused_when_its_client_is_built(bool hash)
    {
        var plane = new KeyMove.StubPlane("g1", new EpochGate());
        var core = new RouterCore(Clock, TestSettings.Of(_ => true), NullLogger.Instance);
        Func<IRouterParticipant.IAttachment> prepare;
        if (hash)
        {
            var registration = HashRegistration();
            var bound = new RouterHashCacheRegistration<Item>
            {
                Name = registration.Name,
                Group = registration.Group,
                Source = registration.Source,
                RedisKey = registration.RedisKey,
                Version = registration.Version,
                PreviousVersion = registration.PreviousVersion,
                StandardKeyFormat = registration.StandardKeyFormat,
                KeyMove = new KeyMoveHashBinding<Item>(new KeyMove.ItemHashCodec(), new KeyMove.ItemHashCodec(), registration.RedisKey, key => "lib:n:" + key, false, 4096),
            };
            var routed = new RoutedHashCache<Item>(core, bound, "v2");
            prepare = () => routed.Prepare(Parts(new FakeMigrationCache()) with { HashStore = new FakeMigrationHashCache(), KeyMove = plane });
        }
        else
        {
            var registration = Registration();
            var bound = new RouterCacheRegistration<Item>
            {
                Name = registration.Name,
                Group = registration.Group,
                Source = registration.Source,
                RedisKey = registration.RedisKey,
                Version = registration.Version,
                PreviousVersion = registration.PreviousVersion,
                StandardKeyFormat = registration.StandardKeyFormat,
                KeyMove = new KeyMoveBinding<Item>(KeyMove.ItemCodec.Instance, KeyMove.ItemCodec.Instance, registration.RedisKey, key => "lib:n:" + key, false),
            };
            var routed = new RoutedCache<Item>(core, bound, "v2");
            prepare = () => routed.Prepare(Parts(new FakeMigrationCache()) with { KeyMove = plane });
        }

        prepare.Should().Throw<InvalidOperationException>().WithMessage("*'items'*'version' part*");
    }

    [Fact]
    public void A_versioned_cache_in_no_key_move_group_warns_that_the_version_set_is_unavailable()
    {
        var logger = new RecordingLogger();
        var core = new RouterCore(Clock, TestSettings.Of(_ => true), logger);
        var routed = new RoutedCache<Item>(core, Registration(), "v2");
        var hash = new RoutedHashCache<Item>(core, HashRegistration(), "v2");
        var plain = new RoutedCache<Item>(core, Unversioned());

        routed.Prepare(Parts(new FakeMigrationCache())).Commit();
        hash.Prepare(Parts(new FakeMigrationCache()) with { HashStore = new FakeMigrationHashCache() }).Commit();
        plain.Prepare(Parts(new FakeMigrationCache())).Commit();

        logger.Entries.Where(e => e.Level == Microsoft.Extensions.Logging.LogLevel.Warning && e.Message.Contains("durable version set is unavailable", StringComparison.Ordinal)).Should().HaveCount(2);
    }

    [Fact]
    public void A_library_start_tried_again_warns_of_the_missing_version_set_once_per_cache()
    {
        var logger = new RecordingLogger();
        var core = new RouterCore(Clock, TestSettings.Of(_ => true), logger);
        var routed = new RoutedCache<Item>(core, Registration(), "v2");
        var hash = new RoutedHashCache<Item>(core, HashRegistration(), "v2");

        for (var attempt = 0; attempt < 3; attempt++)
        {
            routed.Prepare(Parts(new FakeMigrationCache())).Dispose();
            hash.Prepare(Parts(new FakeMigrationCache()) with { HashStore = new FakeMigrationHashCache() }).Dispose();
        }

        logger.Entries.Where(e => e.Level == Microsoft.Extensions.Logging.LogLevel.Warning && e.Message.Contains("durable version set is unavailable", StringComparison.Ordinal)).Should().HaveCount(2);
    }

    [Fact]
    public void Retain_drops_and_disposes_the_client_of_every_version_left_out()
    {
        using var clients = new VersionClients<Tracked>(_ => new Tracked());
        var v1 = clients.For("v1");
        var v3 = clients.For("v3");

        clients.Retain(["v3"]);

        v1.Disposed.Should().BeTrue();
        v3.Disposed.Should().BeFalse();
        clients.All.Should().Equal(v3);
    }

    [Fact]
    public async Task A_connector_prefix_that_is_not_utf8_fails_the_sweep_when_it_is_made()
    {
        var database = InterceptingProxy.Wrap<IDatabase>(null!, (method, args) =>
            method.Name == nameof(IDatabase.ExecuteAsync) && args[0] is "ECHO" && args[1] is ICollection<object> echoed
                ? Task.FromResult(RedisResult.Create((RedisValue)(byte[])[0x61, 0xFF, .. ((byte[]?)(RedisKey)echoed.Single())!]))
                : InterceptingProxy.Proceed);
        var connector = InterceptingProxy.Wrap<IRedisConnector>(null!, (method, _) => method.Name switch
        {
            "get_Database" => database,
            nameof(IRedisConnector.ConnectAsync) => ValueTask.CompletedTask,
            _ => InterceptingProxy.Proceed,
        });

        var act = () => VersionKeySweep.CreateAsync(connector, string.Empty, Clock, Ct);

        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("*not UTF-8*");
    }

    [Fact]
    public async Task A_destination_whose_prefix_cannot_be_read_fails_the_router_start_and_does_not_take_an_empty_prefix()
    {
        var database = InterceptingProxy.Wrap<IDatabase>(null!, (method, args) =>
            method.Name == nameof(IDatabase.ExecuteAsync) && args[0] is "ECHO" ? Task.FromException<RedisResult>(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "down")) : InterceptingProxy.Proceed);
        var connector = InterceptingProxy.Wrap<IRedisConnector>(null!, (method, _) => method.Name switch
        {
            "get_Database" => database,
            nameof(IRedisConnector.ConnectAsync) => ValueTask.CompletedTask,
            _ => InterceptingProxy.Proceed,
        });

        var act = () => UiPath.Caching.Migration.KeyMove.MoveViews.VerifiedPrefixAsync(connector, string.Empty, "destination", Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance, Ct);

        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("*could not be verified*");
    }

    [Fact]
    public async Task A_sweep_keeps_the_prefix_it_is_given_when_its_own_probe_of_the_connector_fails()
    {
        var database = InterceptingProxy.Wrap<IDatabase>(null!, (method, args) =>
            method.Name == nameof(IDatabase.ExecuteAsync) && args[0] is "ECHO" ? Task.FromException<RedisResult>(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "down")) : InterceptingProxy.Proceed);
        var connector = InterceptingProxy.Wrap<IRedisConnector>(null!, (method, _) => method.Name switch
        {
            "get_Database" => database,
            nameof(IRedisConnector.ConnectAsync) => ValueTask.CompletedTask,
            _ => InterceptingProxy.Proceed,
        });

        var sweep = await VersionKeySweep.CreateAsync(connector, "{d}:", Clock, Ct);

        sweep.Prefix.Should().Be("{d}:", "the prefix the router verified stands in, so the sweep never reads the unprefixed keyspace");
    }

    [Fact]
    public void A_key_move_format_without_the_router_version_part_is_refused()
    {
        var act = () => KeyMoveSetupOf(new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib:n", "items"), keyMoveVersion: false);

        act.Should().Throw<InvalidOperationException>().WithMessage("*'items'*same parts as its router format*");
    }

    [Theory]
    [InlineData("east", "west", "*'region'*'east'*'west'*")]
    [InlineData(null, "west", "*'region'*")]
    public void A_key_move_registration_whose_parts_differ_from_the_router_is_refused(string? moved, string? routed, string message)
    {
        var router = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "l", "items", "region", "version");
        var routerParts = new StandardKeyParts(router.Parts, routed, null);
        var standard = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib:n", "items", "region", "version");

        var act = () => KeyMoveSetupOf(standard, movedParts: new StandardKeyParts(standard.Parts, moved, null), routerFormat: router, routerParts: routerParts);

        act.Should().Throw<InvalidOperationException>().WithMessage(message);
    }

    [Fact]
    public void A_key_move_registration_whose_parts_name_other_parts_is_refused()
    {
        var router = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "l", "items", "region", "version");
        var standard = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib:n", "items", "region", "version");

        var act = () => KeyMoveSetupOf(standard, movedParts: new StandardKeyParts(["zone", "version"], "west", null), routerFormat: router, routerParts: new StandardKeyParts(router.Parts, "west", null));

        act.Should().Throw<InvalidOperationException>().WithMessage("*'items'*declared order*");
    }

    [Fact]
    public void The_key_of_a_version_already_seen_allocates_only_the_key()
    {
        var format = new SegmentVersionFormat("v:", ":");
        var keys = VersionedRedisKeys.Create(format, StandardKeyParts.None, "v2", k => format.Format(k, SegmentVersionFormat.Of("v2")), "items", "registration");
        var parts = SegmentVersionFormat.Of("v1");
        keys.KeyOf("k", "v1").Should().Be(format.Format("k", parts));

        AllocationSamples.Least(() => Bytes(() => keys.KeyOf("k", "v1"))).Should().BeLessThanOrEqualTo(AllocationSamples.Least(() => Bytes(() => format.Format("k", parts))));
    }

    [Fact]
    public void A_key_move_registration_with_the_router_parts_is_accepted()
    {
        var router = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "l", "items", "region", "version");
        var standard = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib:n", "items", "version", "region");

        var setup = KeyMoveSetupOf(standard, movedParts: new StandardKeyParts(standard.Parts, null, "west"), routerFormat: router, routerParts: new StandardKeyParts(router.Parts, "west", null));

        setup.Caches.Single().FormatStandardOf!("k", "v1").Should().Be(standard.Format("k", new StandardKeyParts(standard.Parts, "v1", "west")));
    }

    [Fact]
    public void A_bound_versioned_cache_deletes_another_version_through_a_key_move_client_over_that_version_keys_and_reads_the_durable_set()
    {
        var plane = new KeyMove.StubPlane("g1", new EpochGate());
        plane.Versions["items"] = ["v1", "v2", "v3"];
        var cache = KeyMoveCacheOf(withVersionPart: true);
        var binder = new KeyMoveBinder(new Strings(), new Strings(), [cache]);
        var routed = new RoutedCache<Item>(new RouterCore(Clock, TestSettings.Of(_ => true), NullLogger.Instance), Registration(), "v2");

        routed.Prepare(Parts(new FakeMigrationCache()) with { Binder = binder, KeyMove = plane }).Commit();

        routed.Versions!.Others.Should().Equal("v1", "v3");
        var other = routed.VersionClients!.For("v3").Should().BeOfType<KeyMoveClient<Item>>().Subject;
        other.Parts.InPlaceKey("k").Should().Be("l:v3:k");
        other.Parts.StandardKey("k").Should().Be(cache.FormatStandardOf!("k", "v3"));
        routed.VersionClients.For("v3").Should().BeSameAs(other);
    }

    [Fact]
    public void A_bound_versioned_cache_gives_the_mover_a_target_per_other_version_over_that_version_keys()
    {
        var plane = new KeyMove.StubPlane("g1", new EpochGate());
        plane.Versions["items"] = ["v1", "v2", "v3"];
        var cache = KeyMoveCacheOf(withVersionPart: true);
        var movers = new MoveTargets();
        var routed = new RoutedCache<Item>(new RouterCore(Clock, TestSettings.Of(_ => true), NullLogger.Instance), Registration(), "v2");

        routed.Prepare(Parts(new FakeMigrationCache()) with { Binder = new KeyMoveBinder(new Strings(), new Strings(), [cache]), KeyMove = plane, Movers = movers }).Commit();

        var own = movers.Of("g1")["items"];
        var other = own.ForVersion("v3").Should().BeOfType<KeyMover<Item>>().Subject;
        other.Parts.InPlaceKey("k").Should().Be("l:v3:k");
        other.Parts.StandardKey("k").Should().Be(cache.FormatStandardOf!("k", "v3"));
        own.ForVersion("v3").Should().BeSameAs(other);
    }

    [Fact]
    public void A_bound_versioned_hash_cache_gives_the_mover_a_target_per_other_version_over_that_version_keys()
    {
        var plane = new KeyMove.StubPlane("g1", new EpochGate());
        plane.Versions["items"] = ["v1", "v3"];
        var cache = KeyMoveCacheOf(withVersionPart: true) with { Kind = KeyMoveKind.Hash };
        var movers = new MoveTargets();
        var routed = new RoutedHashCache<Item>(new RouterCore(Clock, TestSettings.Of(_ => true), NullLogger.Instance), HashRegistration(), "v2");

        routed.Prepare(Parts(new FakeMigrationCache()) with { HashStore = new FakeMigrationHashCache(), Binder = new KeyMoveBinder(new Strings(), new Strings(), [cache], inPlaceHash: new Hashes(), standardHash: new Hashes()), KeyMove = plane, Movers = movers }).Commit();

        var other = movers.Of("g1")["items"].ForVersion("v3").Should().BeOfType<HashMover<Item>>().Subject;
        other.Parts.InPlaceKey("k").Should().Be("l:v3:k");
        other.Parts.StandardKey("k").Should().Be(cache.FormatStandardOf!("k", "v3"));
    }

    [Fact]
    public void A_cache_without_key_move_reaches_its_previous_version_only_through_a_plain_client()
    {
        var routed = new RoutedCache<Item>(new RouterCore(Clock, TestSettings.Of(_ => true), NullLogger.Instance), Registration(), "v2");

        routed.Prepare(Parts(new FakeMigrationCache())).Commit();

        routed.Versions!.Others.Should().Equal("v1");
        routed.VersionClients!.For("v1").Should().BeOfType<LibraryPathClient<Item>>();
    }

    [Fact]
    public void A_bound_versioned_hash_cache_deletes_another_version_through_a_key_move_client_over_that_version_keys()
    {
        var plane = new KeyMove.StubPlane("g1", new EpochGate());
        plane.Versions["items"] = ["v1", "v3"];
        var cache = KeyMoveCacheOf(withVersionPart: true) with { Kind = KeyMoveKind.Hash };
        var binder = new KeyMoveBinder(new Strings(), new Strings(), [cache], inPlaceHash: new Hashes(), standardHash: new Hashes());
        var routed = new RoutedHashCache<Item>(new RouterCore(Clock, TestSettings.Of(_ => true), NullLogger.Instance), HashRegistration(), "v2");

        routed.Prepare(Parts(new FakeMigrationCache()) with { HashStore = new FakeMigrationHashCache(), Binder = binder, KeyMove = plane }).Commit();

        routed.Versions!.Others.Should().Equal("v1", "v3");
        var other = routed.VersionClients!.For("v3").Should().BeOfType<KeyMoveHashClient<Item>>().Subject;
        other.Parts.InPlaceKey("k").Should().Be("l:v3:k");
        other.Parts.StandardKey("k").Should().Be(cache.FormatStandardOf!("k", "v3"));
    }

    [Fact]
    public void The_union_returns_the_same_array_while_the_durable_set_does_not_change()
    {
        IReadOnlyList<string> durable = ["v1", "v3"];
        var union = new VersionUnion("v2", "v1");
        union.Others.Should().Equal("v1");
        union.Attach(() => durable);

        var first = union.Others;

        first.Should().Equal("v1", "v3");
        union.Others.Should().BeSameAs(first);
        durable = ["v1", "v2", "v4"];
        union.Others.Should().Equal("v1", "v4");
    }

    [Fact]
    public void The_previous_version_stays_live_until_the_durable_set_read_shows_it_pruned()
    {
        IReadOnlyList<string>? durable = null;
        var union = new VersionUnion("v2", "v1");
        union.Attach(() => durable);

        union.Others.Should().Equal(["v1"], "before the first read the previous version is live");
        durable = ["v1", "v2"];
        union.Others.Should().Equal("v1");
        durable = ["v2"];
        var pruned = union.Others;

        pruned.Should().BeEmpty("the registry pruned it, so a delete sends nothing more");
        union.Others.Should().BeSameAs(pruned);
    }

    [Fact]
    public void A_glob_character_in_the_router_prefix_is_escaped_in_the_sweep_pattern()
    {
        var keys = VersionedRedisKeys.Create(LFormat, StandardKeyParts.None, "v2", k => "p*?[x]\\:" + Versioned(k, "v2"), "items", "registration");

        keys.SweepPattern.Should().Be("p\\*\\?\\[x\\]\\\\:l:*:*");
        keys.VersionOf("p*?[x]\\:l:v1:k").Should().Be("v1");
    }

    [Fact]
    public void A_connector_prefix_that_is_not_utf8_fails_the_sweep_instead_of_matching_nothing()
    {
        VersionKeySweep.PrefixText("{vc}:"u8.ToArray()).Should().Be("{vc}:");

        var act = () => VersionKeySweep.PrefixText([0x61, 0xFF, 0x3A]);

        act.Should().Throw<InvalidOperationException>().WithMessage("*not UTF-8*");
    }

    [Fact]
    public async Task A_union_whose_own_delete_was_not_sent_sends_no_other_version()
    {
        var sent = 0;

        var result = await UnionDelete.RunAsync<object>(WriteOutcome.NotSent, ["v1"], new VersionClients<object>(_ => new object()), _ => { sent++; return ValueTask.FromResult<WriteResult>(WriteOutcome.Committed); }, _ => { }, Ct);

        result.Outcome.Should().Be(WriteOutcome.NotSent);
        sent.Should().Be(0);
    }

    [Fact]
    public async Task A_union_with_no_client_yet_or_a_failing_version_is_unknown_for_the_longest_settle_bound()
    {
        var failed = new List<string>();

        var unattached = await UnionDelete.RunAsync<object>(WriteOutcome.Committed, ["v1"], null, _ => ValueTask.FromResult<WriteResult>(WriteOutcome.Committed), failed.Add, Ct);
        var slow = await UnionDelete.RunAsync<object>(WriteResult.UnknownWithin(TimeSpan.FromSeconds(5)), ["v1", "v3"], new VersionClients<object>(v => v), c => ValueTask.FromResult((string)c == "v1" ? WriteResult.UnknownWithin(TimeSpan.FromSeconds(9)) : throw new InvalidOperationException("down")), failed.Add, Ct);

        unattached.Outcome.Should().Be(WriteOutcome.Unknown);
        slow.Should().Be(new WriteResult(WriteOutcome.Unknown, TimeSpan.FromSeconds(9)));
        failed.Should().Equal("v1", "v1", "v3");
    }

    [Fact]
    public async Task A_union_sends_the_other_versions_together_rather_one_after_another()
    {
        var first = new TaskCompletionSource<WriteResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new List<string>();

        ValueTask<WriteResult> Delete(string client)
        {
            started.Add(client);
            return client == "v1" ? new ValueTask<WriteResult>(first.Task) : ValueTask.FromResult<WriteResult>(WriteOutcome.Committed);
        }

        var run = UnionDelete.RunAsync<string>(WriteOutcome.Committed, ["v1", "v3"], new VersionClients<string>(v => v), Delete, _ => { }, Ct).AsTask();

        started.Should().Equal("v1", "v3");
        run.IsCompleted.Should().BeFalse();
        first.SetResult(WriteOutcome.Committed);
        (await run).Outcome.Should().Be(WriteOutcome.Committed);
    }

    [Fact]
    public async Task A_union_whose_other_version_is_cancelled_after_the_own_commit_is_unknown_and_does_not_throw()
    {
        var failed = new List<string>();

        var result = await UnionDelete.RunAsync<string>(WriteOutcome.Committed, ["v1"], new VersionClients<string>(v => v), _ => ValueTask.FromException<WriteResult>(new OperationCanceledException()), failed.Add, Ct);

        result.Outcome.Should().Be(WriteOutcome.Unknown);
        failed.Should().Equal("v1");
    }

    [Fact]
    public void A_key_the_format_reads_but_would_write_otherwise_is_not_owned()
    {
        var format = new CaseFoldingFormat();
        var keys = VersionedRedisKeys.Create(format, StandardKeyParts.None, "v2", k => format.Format(k, SegmentVersionFormat.Of("v2")), "items", "registration");

        keys.VersionOf("l:v1:k").Should().Be("v1");
        keys.VersionOf("l:v1:K").Should().BeNull();
    }

    private static string Versioned(string key, string version) => LFormat.Format(key, SegmentVersionFormat.Of(version));

    private static long Bytes(Func<string> make)
    {
        _ = make();
        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < 256; i++)
        {
            _ = make();
        }

        return GC.GetAllocatedBytesForCurrentThread() - before;
    }

    private static KeyMoveCache KeyMoveCacheOf(bool withVersionPart)
    {
        var format = withVersionPart
            ? new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib:n", "items", "version")
            : new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib:n", "items");
        var own = withVersionPart ? new StandardKeyParts(format.Parts, "v2") : StandardKeyParts.None;
        return new KeyMoveCache("items", "g1", false, false, false, null, "l:*", key => Versioned(key, "v2"), key => key, format.Pattern(StandardKeyParts.None), key => format.Format(key, own), key => key)
        {
            Version = "v2",
            PreviousVersion = "v1",
            FormatStandardOf = withVersionPart ? (key, v) => format.Format(key, new StandardKeyParts(format.Parts, v)) : null,
        };
    }

    private static KeyMoveSetup KeyMoveSetupOf(IStandardKeyFormat format, bool keyMoveVersion = true, StandardKeyParts movedParts = default, IStandardKeyFormat? routerFormat = null, StandardKeyParts routerParts = default, string[]? compatibleWith = null)
    {
        var routed = routerFormat ?? LFormat;
        var routerKey = routerFormat is null ? (Func<string, string>)(key => Versioned(key, "v2")) : key => routed.Format(key, WithVersion(routed, routerParts, "v2"));
        var builder = new RouterBuilder()
            .Add(Registration(redisKey: routerKey, format: routed, parts: routerParts))
            .UseKeyMove(new FixedStage(), km => km
                .UseLibraryKeyPrefix("lib:")
                .AddGroup("g1")
                .AddCache(new KeyMoveCacheRegistration
                {
                    Name = "items",
                    Group = "g1",
                    InPlacePattern = "l:*",
                    ParseInPlaceKey = key => key.StartsWith("l:", StringComparison.Ordinal) ? key[(key.LastIndexOf(':') + 1)..] : null,
                    StandardKeyFormat = format,
                    Parts = movedParts,
                    Version = keyMoveVersion ? () => "v2" : null,
                    InPlaceKeysHaveNoVersion = routerFormat is not null,
                    CompatibleWith = compatibleWith,
                }));
        return builder.BuildKeyMove()!;
    }

    private static StandardKeyParts WithVersion(IStandardKeyFormat format, StandardKeyParts parts, string version)
    {
        var values = new string?[format.Parts.Count];
        for (var i = 0; i < values.Length; i++)
        {
            values[i] = format.Parts[i] == "version" ? version : parts[i];
        }

        return new StandardKeyParts(format.Parts, values);
    }

    private static RouterCacheRegistration<Item> Registration(Func<string, string>? redisKey = null, IStandardKeyFormat? format = null, StandardKeyParts parts = default) => new()
    {
        Name = "items",
        Group = "g1",
        Source = new FakeBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch)),
        RedisKey = redisKey ?? (key => Versioned(key, "v2")),
        Version = () => "v2",
        PreviousVersion = "v1",
        StandardKeyFormat = format ?? LFormat,
        Parts = parts,
    };

    private static RouterCacheRegistration<Item> Unversioned() => new()
    {
        Name = "plain",
        Group = "g1",
        Source = new FakeBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch)),
        RedisKey = key => key,
    };

    private static RouterHashCacheRegistration<Item> HashRegistration() => new()
    {
        Name = "items",
        Group = "g1",
        Source = new FakeHashBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch)),
        RedisKey = key => Versioned(key, "v2"),
        Version = () => "v2",
        PreviousVersion = "v1",
        StandardKeyFormat = LFormat,
    };

    private static RouterBuilder Register(bool hash, Func<string>? version, string? previous = null, IStandardKeyFormat? format = null, bool defaultFormat = true, StandardKeyParts parts = default, Func<string, string>? redisKey = null)
    {
        var chosen = format ?? (defaultFormat ? LFormat : null);
        var key = redisKey ?? (k => Versioned(k, "v2"));
        return hash
            ? new RouterBuilder().AddHash(new RouterHashCacheRegistration<Item>
            {
                Name = "items",
                Group = "g1",
                Source = new FakeHashBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch)),
                RedisKey = key,
                Version = version,
                PreviousVersion = previous,
                StandardKeyFormat = chosen,
                Parts = parts,
            })
            : new RouterBuilder().Add(new RouterCacheRegistration<Item>
            {
                Name = "items",
                Group = "g1",
                Source = new FakeBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch)),
                RedisKey = key,
                Version = version,
                PreviousVersion = previous,
                StandardKeyFormat = chosen,
                Parts = parts,
            });
    }

    private sealed class Tracked : IDisposable
    {
        public bool Disposed { get; private set; }

        public void Dispose() => Disposed = true;
    }

    private sealed class FixedStage : IMigrationStageSource
    {
        public ValueTask<int?> GetStageAsync(string group, CancellationToken cancellationToken) => ValueTask.FromResult<int?>(0);
    }

    private sealed class Strings : IByteCodecCache
    {
        public bool CachesNulls => false;

        public byte[] Encode<T>(T value, CachePolicy? policy) => throw new NotSupportedException();

        public (SnapshotOutcome Outcome, T? Value) Decode<T>(byte[] stored, CachePolicy? policy, bool quiet = false) => throw new NotSupportedException();

        public bool TryUnframe(byte[] stored, out FrameInfo info) => throw new NotSupportedException();
    }

    private sealed class Hashes : IByteHashCodecCache
    {
        public bool CachesNulls => false;

        public IReadOnlyList<KeyValuePair<string, byte[]>> EncodeFields<T>(IDictionary<string, T?> values, IDictionary<string, string?>? metadata, CachePolicy? policy) => throw new NotSupportedException();

        public IReadOnlyList<KeyValuePair<string, byte[]>> EncodeUserFields<T>(IDictionary<string, T?> values, CachePolicy? policy) => throw new NotSupportedException();

        public HashDecode<T> DecodeFields<T>(IReadOnlyCollection<KeyValuePair<string, byte[]>> stored, CachePolicy? policy, bool quiet = false) => throw new NotSupportedException();
    }

    // Reads a caller key case-insensitively, so a key with capitals parses but does not format back to itself.
    private sealed class CaseFoldingFormat : IStandardKeyFormat
    {
        private readonly SegmentVersionFormat _inner = new("l:", ":");

        public IReadOnlyList<string> Parts => _inner.Parts;

        public string Format(string key, StandardKeyParts parts) => _inner.Format(key, parts);

        public bool TryParse(string standardKey, out string key, out StandardKeyParts parts)
        {
            var read = _inner.TryParse(standardKey, out key, out parts);
            key = key.ToLowerInvariant();
            return read;
        }

        public string Pattern(StandardKeyParts parts) => _inner.Pattern(parts);
    }
}
