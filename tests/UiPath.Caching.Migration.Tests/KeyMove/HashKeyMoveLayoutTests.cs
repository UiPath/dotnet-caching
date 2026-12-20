using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// A hash cache resolves its key strategy by its own type, so the router must read the layout the same way. These tests register a routed hash cache in an
// instance move and let the router's own placement step choose the layout from the application's options.
public sealed class HashKeyMoveLayoutTests
{
    private const string Group = "g1";
    private const string Tail = ".app.h";

    [Fact]
    public void A_hash_only_move_is_checked_against_the_hash_layout_and_never_reads_the_string_strategy()
    {
        using var provider = Build(new KindFactory(new OpaqueStrategy(), new SuffixStrategy()));
        var builder = Move(SuffixHash());

        builder.BuildKeyMove(deferPlacement: true).Should().NotBeNull("the placement checks wait for the layout");
        RouterServiceCollectionExtensions.PlaceKeyMove(provider, builder);

        var setup = builder.KeyMove!;
        setup.Composer.Should().NotBeNull().And.Match<KeyComposer>(composer => composer.Placement == KeyPlacement.Suffix);
        setup.DataAffix.Should().Be(Tail);
        setup.LibraryPrefix.Should().Be("lib:");
        setup.Caches.Should().ContainSingle().Which.Kind.Should().Be(KeyMoveKind.Hash);
    }

    [Fact]
    public void A_hash_only_move_refuses_a_standard_pattern_that_does_not_end_with_the_hash_layout_affix()
    {
        using var provider = Build(new KindFactory(new OpaqueStrategy(), new SuffixStrategy()));
        var builder = Move(SuffixHash(standardTail: string.Empty));

        builder.BuildKeyMove(deferPlacement: true);
        var act = () => RouterServiceCollectionExtensions.PlaceKeyMove(provider, builder);

        act.Should().Throw<InvalidOperationException>().WithMessage("*outside the application's namespace*");
    }

    [Fact]
    public void An_opaque_hash_layout_refuses_the_router_and_names_the_strategy()
    {
        using var provider = Build(new KindFactory(new PrefixRedisKeyStrategy("app:s", ':'), new OpaqueStrategy()));
        var builder = Move(PrefixHash());

        builder.BuildKeyMove(deferPlacement: true);
        var act = () => RouterServiceCollectionExtensions.PlaceKeyMove(provider, builder);

        act.Should().Throw<InvalidOperationException>().WithMessage("*OpaqueStrategy*opaque key layout*");
    }

    [Fact]
    public void A_move_of_string_and_hash_caches_that_place_their_keys_differently_is_refused()
    {
        using var provider = Build(new KindFactory(new PrefixRedisKeyStrategy("app:s", ':'), new SuffixStrategy()));
        var builder = Move(PrefixHash(), strings: true);

        builder.BuildKeyMove(deferPlacement: true);
        var act = () => RouterServiceCollectionExtensions.PlaceKeyMove(provider, builder);

        act.Should().Throw<InvalidOperationException>().WithMessage("*one key layout*the string caches use*the hash caches use*");
    }

    [Fact]
    public void A_default_prefix_hash_move_checks_the_library_prefix_as_it_always_did()
    {
        using var provider = Build(factory: null);
        var builder = Move(PrefixHash());

        builder.BuildKeyMove(deferPlacement: true);
        RouterServiceCollectionExtensions.PlaceKeyMove(provider, builder);

        var setup = builder.KeyMove!;
        setup.Composer.Should().NotBeNull().And.Match<KeyComposer>(composer => composer.Placement == KeyPlacement.Prefix);
        setup.DataAffix.Should().Be("lib:", "a prefix layout reads the library prefix");
        setup.Caches.Should().ContainSingle().Which.StandardPattern.Should().Be("lib:n:fields:*");
    }

    [Fact]
    public void The_hash_strategy_is_asked_for_by_the_type_the_hash_cache_resolves_itself_with()
    {
        var factory = new KindFactory(new PrefixRedisKeyStrategy("app:s", ':'), new PrefixRedisKeyStrategy("app:h", ':'));
        using var provider = Build(factory);

        RouterServiceCollectionExtensions.ApplicationKeyComposer(provider, [KeyMoveKind.Hash]).Should().NotBeNull();

        // RedisHashCache asks RedisKeyStrategies.Resolve(options, cacheOptions, GetType()), and the class is sealed, so its type is this one.
        typeof(RedisHashCache).IsSealed.Should().BeTrue();
        factory.AskedTypes.Should().Equal(typeof(RedisHashCache));
    }

    private static RouterBuilder Move(KeyMoveCacheRegistration hash, bool strings = false)
    {
        var builder = new RouterBuilder();
        if (strings)
        {
            builder.Add(new RouterCacheRegistration<Item> { Name = "items", Group = Group, Source = new FakeBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch)), RedisKey = key => key });
        }

        builder.AddHash(new RouterHashCacheRegistration<Item>
        {
            Name = "fields",
            Group = Group,
            Source = new FakeHashBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch)),
            RedisKey = key => "fields:" + key + (hash.InPlacePattern.EndsWith(Tail, StringComparison.Ordinal) ? Tail : string.Empty),
            PendingWindow = TimeSpan.FromSeconds(30),
        });
        var options = new InstanceMoveOptions { Source = Connector(), StageSource = new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)), Groups = [Group], ClockRegressionBound = TimeSpan.Zero };
        return builder.UseInstanceMove(options, moves =>
        {
            moves.UseLibraryKeyPrefix("lib:");
            moves.AddGroup(Group);
            if (strings)
            {
                moves.AddCache(new KeyMoveCacheRegistration
                {
                    Name = "items",
                    Group = Group,
                    InPlacePattern = "items:*",
                    ParseInPlaceKey = key => key,
                    StandardKeyFormat = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib:n", "items"),
                });
            }

            moves.AddCache(hash);
        });
    }

    private static KeyMoveCacheRegistration PrefixHash() => new()
    {
        Name = "fields",
        Group = Group,
        InPlacePattern = "fields:*",
        ParseInPlaceKey = key => key,
        StandardKeyFormat = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib:n", "fields"),
    };

    private static KeyMoveCacheRegistration SuffixHash(string standardTail = Tail) => new()
    {
        Name = "fields",
        Group = Group,
        InPlacePattern = "fields:*" + Tail,
        ParseInPlaceKey = key => key.StartsWith("fields:", StringComparison.Ordinal) && key.EndsWith(Tail, StringComparison.Ordinal) ? key["fields:".Length..^Tail.Length] : null,
        StandardKeyFormat = new DelegateStandardKeyFormat(
            "n:fields:*" + standardTail,
            key => "n:fields:" + key + standardTail,
            key => key.StartsWith("n:fields:", StringComparison.Ordinal) && key.EndsWith(standardTail, StringComparison.Ordinal) ? key["n:fields:".Length..^standardTail.Length] : null),
    };

    private static IRedisConnector Connector() => InterceptingProxy.Wrap<IRedisConnector>(null!, (_, _) => null);

    private static ServiceProvider Build(IRedisKeyStrategyFactory? factory)
    {
        var services = new ServiceCollection().AddLogging();
        services.AddCaching(
            builder => builder.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddRedis(o => o.RedisKeyStrategyFactory = factory),
            o => o.KeyNamespace = "app");
        return services.BuildServiceProvider();
    }

    private sealed class KindFactory(IRedisKeyStrategy forStrings, IRedisKeyStrategy forHashes) : IRedisKeyStrategyFactory
    {
        public List<Type> AskedTypes { get; } = [];

        public IRedisKeyStrategy Create(CacheOptions options, Type cacheType)
        {
            AskedTypes.Add(cacheType);
            return typeof(IHashCache).IsAssignableFrom(cacheType) ? forHashes : forStrings;
        }

        public IRedisKeyStrategy Create(CacheOptions options, string differentiator) => forStrings;
    }

    private sealed class SuffixStrategy : IRedisKeyStrategy
    {
        public KeyLayout Layout => new('.', KeyPlacement.Suffix, "app.h");

        public RedisKey GetRedisKey(CacheKey key) => key.Name + Tail;
    }

    private sealed class OpaqueStrategy : IRedisKeyStrategy
    {
        public KeyLayout Layout => KeyLayout.Opaque;

        public RedisKey GetRedisKey(CacheKey key) => key.Name;
    }
}
