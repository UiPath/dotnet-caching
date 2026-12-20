using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Policies;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// A set cache resolves its key strategy with a keyspace of its own and is never copied, so a move places its keys by that layout and keeps every scan away from them.
public sealed class SetKeyMoveLayoutTests
{
    private const string Group = "g1";
    private const string Tail = ".app.s";

    [Fact]
    public void A_set_key_is_never_claimed_or_swept_by_a_string_cache_whose_parser_reads_it()
    {
        using var provider = Build(new SetFactory(new LayoutStrategy(Suffix()), new LayoutStrategy(Suffix())));
        var builder = Move(StringCache("old:", "new:"), SetRegistration("q:", "old:queue:"));

        builder.BuildKeyMove(deferPlacement: true);
        RouterServiceCollectionExtensions.PlaceKeyMove(provider, builder);
        var space = (RegisteredKeySpace)builder.KeyMove!.KeySpace;

        space.OwnersOf(Group, MoveSide.InPlace, "old:orders:1" + Tail).Should().Equal(["items"], "an ordinary key of the cache is still its own");
        space.OwnersOf(Group, MoveSide.InPlace, "old:queue:1" + Tail).Should().BeEmpty("the key is the set's standard key, which no scan may claim");
        space.InspectForSweep(Group, "old:queue:1" + Tail).Owners.Should().BeEmpty("a sweep would delete the set");
    }

    [Fact]
    public void Suffix_hashes_beside_prefix_sets_are_each_placed_by_their_own_layout()
    {
        var sets = new PrefixRedisKeyStrategy("app:se", ':');
        using var provider = Build(new SetFactory(new LayoutStrategy(Suffix()), sets));
        var builder = Move(StringCache("old:", "new:"), SetRegistration("queue:", "lib:n:queue:"));

        builder.BuildKeyMove(deferPlacement: true);
        RouterServiceCollectionExtensions.PlaceKeyMove(provider, builder);

        var setup = builder.KeyMove!;
        setup.Composer.Should().NotBeNull().And.Match<KeyComposer>(composer => composer.Placement == KeyPlacement.Suffix);
        setup.Caches.Should().HaveCount(2).And.Contain(cache => cache.Name == "queue" && cache.Kind == KeyMoveKind.Set);
    }

    [Fact]
    public void A_set_registration_is_held_to_the_set_layout_and_not_to_the_string_layout()
    {
        using var provider = Build(new SetFactory(new LayoutStrategy(Suffix()), new PrefixRedisKeyStrategy("app:se", ':')));
        var builder = Move(StringCache("old:", "new:"), SetRegistration("queue:", "old:queue:"));

        builder.BuildKeyMove(deferPlacement: true);
        var act = () => RouterServiceCollectionExtensions.PlaceKeyMove(provider, builder);

        act.Should().Throw<InvalidOperationException>().WithMessage("*outside the application's namespace*");
    }

    [Fact]
    public void An_opaque_set_layout_refuses_a_move_that_holds_a_set_and_names_the_strategy()
    {
        using var provider = Build(new SetFactory(new LayoutStrategy(Suffix()), new LayoutStrategy(KeyLayout.Opaque)));
        var builder = Move(StringCache("old:", "new:"), SetRegistration("queue:", "lib:n:queue:"));

        builder.BuildKeyMove(deferPlacement: true);
        var act = () => RouterServiceCollectionExtensions.PlaceKeyMove(provider, builder);

        act.Should().Throw<InvalidOperationException>().WithMessage("*LayoutStrategy*opaque key layout*");
    }

    [Fact]
    public void An_opaque_set_layout_is_ignored_by_a_move_with_no_set()
    {
        using var provider = Build(new SetFactory(new LayoutStrategy(Suffix()), new LayoutStrategy(KeyLayout.Opaque)));
        var builder = Move(StringCache("old:", "new:"));

        builder.BuildKeyMove(deferPlacement: true);
        RouterServiceCollectionExtensions.PlaceKeyMove(provider, builder);

        builder.KeyMove!.Composer.Should().NotBeNull();
    }

    private static KeyLayout Suffix() => new('.', KeyPlacement.Suffix, "app.s");

    private static KeyMoveCacheRegistration StringCache(string inPlaceHead, string standardHead) => new()
    {
        Name = "items",
        Group = Group,
        InPlacePattern = inPlaceHead + "*" + Tail,
        ParseInPlaceKey = key => Strip(key, inPlaceHead),
        StandardKeyFormat = new DelegateStandardKeyFormat(standardHead + "*" + Tail, key => standardHead + key + Tail, key => Strip(key, standardHead)),
    };

    private static KeyMoveCacheRegistration SetRegistration(string inPlaceHead, string standardHead) => new()
    {
        Name = "queue",
        Group = Group,
        InPlacePattern = inPlaceHead + "*" + (standardHead.StartsWith("lib:", StringComparison.Ordinal) ? string.Empty : Tail),
        ParseInPlaceKey = key => key,
        StandardKeyFormat = new DelegateStandardKeyFormat(
            standardHead + "*" + (standardHead.StartsWith("lib:", StringComparison.Ordinal) ? string.Empty : Tail),
            key => standardHead + key + (standardHead.StartsWith("lib:", StringComparison.Ordinal) ? string.Empty : Tail),
            key => key.StartsWith(standardHead, StringComparison.Ordinal) ? key[standardHead.Length..].Replace(Tail, string.Empty, StringComparison.Ordinal) : null),
    };

    private static string? Strip(string key, string head) => key.StartsWith(head, StringComparison.Ordinal) && key.EndsWith(Tail, StringComparison.Ordinal) ? key[head.Length..^Tail.Length] : null;

    private static RouterBuilder Move(KeyMoveCacheRegistration items, KeyMoveCacheRegistration? set = null)
    {
        var builder = new RouterBuilder().Add(new RouterCacheRegistration<Item> { Name = "items", Group = Group, Source = new FakeBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch)), RedisKey = key => key });
        if (set is not null)
        {
            builder.AddSet(new RouterSetCacheRegistration { Name = "queue", Group = Group, Cache = SetCache(), RedisKey = key => key });
        }

        var options = new InstanceMoveOptions { Source = InterceptingProxy.Wrap<IRedisConnector>(null!, (_, _) => null), StageSource = new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)), Groups = [Group], ClockRegressionBound = TimeSpan.Zero };
        return builder.UseInstanceMove(options, moves =>
        {
            moves.UseLibraryKeyPrefix("lib:");
            moves.AddGroup(Group);
            moves.AddCache(items);
            if (set is not null)
            {
                moves.AddCache(set);
            }
        });
    }

    private static RedisSetCache SetCache() => new(
        Substitute.For<IRedisConnector>(),
        Substitute.For<ISerializerProxy<byte[]>>(),
        Substitute.For<IResiliencePipelineProvider>(),
        Substitute.For<ICachingTelemetryProvider>(),
        new RedisCacheOptions(),
        new CacheOptions { KeyNamespace = "app" },
        new RedisSetCacheOptions(),
        Substitute.For<ICachePolicyFactory>(),
        new ManualTimeProvider(DateTimeOffset.UnixEpoch),
        NullLogger<RedisSetCache>.Instance);

    private static ServiceProvider Build(IRedisKeyStrategyFactory factory)
    {
        var services = new ServiceCollection().AddLogging();
        services.AddCaching(
            builder => builder.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddRedis(o => o.RedisKeyStrategyFactory = factory),
            o => o.KeyNamespace = "app");
        return services.BuildServiceProvider();
    }

    private sealed class SetFactory(IRedisKeyStrategy forStrings, IRedisKeyStrategy forSets) : IRedisKeyStrategyFactory
    {
        public IRedisKeyStrategy Create(CacheOptions options, Type cacheType) => forStrings;

        public IRedisKeyStrategy Create(CacheOptions options, string differentiator) => differentiator == RedisSetCache.RedisSetKeyspace ? forSets : forStrings;
    }

    private sealed class LayoutStrategy(KeyLayout layout) : IRedisKeyStrategy
    {
        public KeyLayout Layout => layout;

        public RedisKey GetRedisKey(CacheKey key) => key.Name;
    }
}
