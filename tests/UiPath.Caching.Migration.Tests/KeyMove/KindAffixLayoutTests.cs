using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Policies;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The default strategies give each kind an affix of its own (app:s:, app:h:, app:se:), so a move compares the placement and the separator of its kinds and lets the affixes differ.
public sealed class KindAffixLayoutTests
{
    private const string Group = "g1";

    private static readonly Shape Prefix = new(string.Empty, string.Empty, string.Empty, false);
    private static readonly Shape Suffix = new(".app.s", ".app.h", ".app.se", true);

    [Fact]
    public void A_default_prefix_move_of_strings_hashes_and_sets_registers_and_places()
    {
        using var provider = Build(factory: null);
        var builder = Move(Prefix);

        builder.BuildKeyMove(deferPlacement: true);
        RouterServiceCollectionExtensions.PlaceKeyMove(provider, builder);

        var setup = builder.KeyMove!;
        setup.Composer.Should().NotBeNull().And.Match<KeyComposer>(composer => composer.Placement == KeyPlacement.Prefix);
        setup.Caches.Select(cache => cache.Kind).Should().BeEquivalentTo([KeyMoveKind.String, KeyMoveKind.Hash, KeyMoveKind.Set]);
        setup.DataAffixes().Should().Equal(["lib:"], "a prefix layout reads the library prefix");
    }

    [Fact]
    public void A_suffix_move_whose_strategy_emits_a_suffix_per_kind_is_accepted_and_each_kind_is_held_to_its_own_affix()
    {
        var factory = new KindFactory(new SuffixStrategy("app.s"), new SuffixStrategy("app.h"), new SuffixStrategy("app.se"));
        using var provider = Build(factory);
        var builder = Move(Suffix, factory);

        builder.BuildKeyMove(deferPlacement: true);
        RouterServiceCollectionExtensions.PlaceKeyMove(provider, builder);

        var setup = builder.KeyMove!;
        setup.Composer.Should().NotBeNull().And.Match<KeyComposer>(composer => composer.Placement == KeyPlacement.Suffix);
        setup.DataAffixes().Should().BeEquivalentTo([".app.s", ".app.h", ".app.se"]);
        var space = (RegisteredKeySpace)setup.KeySpace;
        space.OwnersOf(Group, MoveSide.InPlace, "items:1.app.s").Should().Equal(["items"]);
        space.OwnersOf(Group, MoveSide.InPlace, "fields:1.app.h").Should().Equal(["fields"]);
    }

    [Fact]
    public void A_suffix_cache_whose_pattern_ends_with_another_kinds_affix_is_refused()
    {
        var factory = new KindFactory(new SuffixStrategy("app.s"), new SuffixStrategy("app.h"), new SuffixStrategy("app.se"));
        using var provider = Build(factory);
        var builder = Move(Suffix with { HashTail = ".app.s" }, factory);

        builder.BuildKeyMove(deferPlacement: true);
        var act = () => RouterServiceCollectionExtensions.PlaceKeyMove(provider, builder);

        act.Should().Throw<InvalidOperationException>().WithMessage("*outside the application's namespace*");
    }

    [Fact]
    public void Kinds_that_differ_in_placement_are_refused()
    {
        var factory = new KindFactory(new PrefixRedisKeyStrategy("app:s", ':'), new SuffixStrategy("app.h"), new PrefixRedisKeyStrategy("app:se", ':'));
        using var provider = Build(factory);
        var builder = Move(Prefix, factory);

        builder.BuildKeyMove(deferPlacement: true);
        var act = () => RouterServiceCollectionExtensions.PlaceKeyMove(provider, builder);

        act.Should().Throw<InvalidOperationException>().WithMessage("*one key layout*the string caches use prefix*the hash caches use suffix*");
    }

    [Fact]
    public void Kinds_that_differ_in_separator_are_refused()
    {
        var factory = new KindFactory(new PrefixRedisKeyStrategy("app:s", ':'), new PrefixRedisKeyStrategy("app.h", '.'), new PrefixRedisKeyStrategy("app:se", ':'));
        using var provider = Build(factory);
        var builder = Move(Prefix, factory);

        builder.BuildKeyMove(deferPlacement: true);
        var act = () => RouterServiceCollectionExtensions.PlaceKeyMove(provider, builder);

        act.Should().Throw<InvalidOperationException>().WithMessage("*one key layout*separator '.'*");
    }

    [Fact]
    public void An_opaque_kind_is_refused_and_names_the_strategy()
    {
        var factory = new KindFactory(new PrefixRedisKeyStrategy("app:s", ':'), new PrefixRedisKeyStrategy("app:h", ':'), new OpaqueStrategy());
        using var provider = Build(factory);
        var builder = Move(Prefix, factory);

        builder.BuildKeyMove(deferPlacement: true);
        var act = () => RouterServiceCollectionExtensions.PlaceKeyMove(provider, builder);

        act.Should().Throw<InvalidOperationException>().WithMessage("*OpaqueStrategy*opaque key layout*");
    }

    private static RouterBuilder Move(Shape shape, IRedisKeyStrategyFactory? setStrategies = null)
    {
        var builder = new RouterBuilder()
            .Add(new RouterCacheRegistration<Item> { Name = "items", Group = Group, Source = new FakeBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch)), RedisKey = key => key })
            .AddHash(new RouterHashCacheRegistration<Item>
            {
                Name = "fields",
                Group = Group,
                Source = new FakeHashBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch)),
                RedisKey = key => "fields:" + key + shape.HashTail,
                PendingWindow = TimeSpan.FromSeconds(30),
            })
            .AddSet(new RouterSetCacheRegistration { Name = "queue", Group = Group, Cache = SetCache(setStrategies), RedisKey = key => key });
        var options = new InstanceMoveOptions { Source = InterceptingProxy.Wrap<IRedisConnector>(null!, (_, _) => null), StageSource = new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)), Groups = [Group], ClockRegressionBound = TimeSpan.Zero };
        return builder.UseInstanceMove(options, moves =>
        {
            moves.UseLibraryKeyPrefix("lib:");
            moves.AddGroup(Group);
            moves.AddCache(Registration("items", shape.StringTail, shape.Suffix));
            moves.AddCache(Registration("fields", shape.HashTail, shape.Suffix));
            moves.AddCache(Registration("queue", shape.SetTail, shape.Suffix));
        });
    }

    private static KeyMoveCacheRegistration Registration(string name, string tail, bool suffix) => new()
    {
        Name = name,
        Group = Group,
        InPlacePattern = name + ":*" + tail,
        ParseInPlaceKey = key => key.StartsWith(name + ":", StringComparison.Ordinal) && key.EndsWith(tail, StringComparison.Ordinal) ? key[(name.Length + 1)..^tail.Length] : null,
        StandardKeyFormat = suffix
            ? new DelegateStandardKeyFormat(
                "n:" + name + ":*" + tail,
                key => "n:" + name + ":" + key + tail,
                key => key.StartsWith("n:" + name + ":", StringComparison.Ordinal) && key.EndsWith(tail, StringComparison.Ordinal) ? key[("n:" + name + ":").Length..^tail.Length] : null)
            : new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib:n", name),
    };

    private static RedisSetCache SetCache(IRedisKeyStrategyFactory? strategies) => new(
        Substitute.For<IRedisConnector>(),
        Substitute.For<ISerializerProxy<byte[]>>(),
        Substitute.For<IResiliencePipelineProvider>(),
        Substitute.For<ICachingTelemetryProvider>(),
        new RedisCacheOptions { RedisKeyStrategyFactory = strategies },
        new CacheOptions { KeyNamespace = "app" },
        new RedisSetCacheOptions(),
        Substitute.For<ICachePolicyFactory>(),
        new ManualTimeProvider(DateTimeOffset.UnixEpoch),
        NullLogger<RedisSetCache>.Instance);

    private static ServiceProvider Build(IRedisKeyStrategyFactory? factory)
    {
        var services = new ServiceCollection().AddLogging();
        services.AddCaching(
            builder => builder.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddRedis(o => o.RedisKeyStrategyFactory = factory),
            o => o.KeyNamespace = "app");
        return services.BuildServiceProvider();
    }

    private sealed record Shape(string StringTail, string HashTail, string SetTail, bool Suffix);

    private sealed class KindFactory(IRedisKeyStrategy forStrings, IRedisKeyStrategy forHashes, IRedisKeyStrategy forSets) : IRedisKeyStrategyFactory
    {
        public IRedisKeyStrategy Create(CacheOptions options, Type cacheType) => typeof(IHashCache).IsAssignableFrom(cacheType) ? forHashes : forStrings;

        public IRedisKeyStrategy Create(CacheOptions options, string differentiator) => differentiator == RedisSetCache.RedisSetKeyspace ? forSets : forStrings;
    }

    private sealed class SuffixStrategy(string cachePart) : IRedisKeyStrategy
    {
        public KeyLayout Layout => new('.', KeyPlacement.Suffix, cachePart);

        public RedisKey GetRedisKey(CacheKey key) => key.Name + "." + cachePart;
    }

    private sealed class OpaqueStrategy : IRedisKeyStrategy
    {
        public KeyLayout Layout => KeyLayout.Opaque;

        public RedisKey GetRedisKey(CacheKey key) => key.Name;
    }
}
