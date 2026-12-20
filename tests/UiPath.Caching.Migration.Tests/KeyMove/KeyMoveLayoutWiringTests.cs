using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The key move is registered before the application's options resolve, so the checks that depend on where the library prefix sits wait until the router is created.
public sealed class KeyMoveLayoutWiringTests
{
    private const string Affix = ".app.s";

    [Fact]
    public void A_default_prefix_layout_checks_the_move_as_it_always_did()
    {
        using var provider = Build();
        var builder = PrefixRegistration("lib:");

        builder.BuildKeyMove(deferPlacement: true).Should().NotBeNull();
        builder.PlaceKeyMove(RouterServiceCollectionExtensions.ApplicationKeyComposer(provider));

        builder.KeyMove!.Composer.Should().NotBeNull().And.Match<KeyComposer>(composer => composer.Placement == KeyPlacement.Prefix);
        builder.KeyMove.Caches.Should().ContainSingle().Which.StandardPattern.Should().Be("lib:n:a:*");
    }

    [Fact]
    public void A_prefix_layout_still_refuses_a_standard_pattern_outside_the_library_prefix()
    {
        using var provider = Build();
        var builder = PrefixRegistration("lib:", head: "n:a:");

        builder.BuildKeyMove(deferPlacement: true);
        var act = () => builder.PlaceKeyMove(RouterServiceCollectionExtensions.ApplicationKeyComposer(provider));

        act.Should().Throw<InvalidOperationException>().WithMessage("*outside the application's namespace 'lib:'*");
    }

    [Fact]
    public void A_suffix_layout_registers_a_move_whose_keys_end_with_the_library_text()
    {
        using var provider = Build(o => o.RedisKeyStrategyFactory = new Factory(new SuffixStrategy()));
        var builder = SuffixRegistration();

        builder.BuildKeyMove(deferPlacement: true).Should().NotBeNull("the placement checks wait for the layout");
        builder.PlaceKeyMove(RouterServiceCollectionExtensions.ApplicationKeyComposer(provider));

        builder.KeyMove!.Composer.Should().NotBeNull().And.Match<KeyComposer>(composer => composer.Placement == KeyPlacement.Suffix);
        builder.KeyMove.Caches.Should().ContainSingle().Which.StandardPattern.Should().Be("n:a:*" + Affix);
    }

    [Fact]
    public void A_suffix_layout_refuses_a_pattern_that_can_match_keys_without_the_suffix()
    {
        using var provider = Build(o => o.RedisKeyStrategyFactory = new Factory(new SuffixStrategy()));
        var builder = SuffixRegistration(inPlacePattern: "l:a:*");

        builder.BuildKeyMove(deferPlacement: true);
        var act = () => builder.PlaceKeyMove(RouterServiceCollectionExtensions.ApplicationKeyComposer(provider));

        act.Should().Throw<InvalidOperationException>().WithMessage("*do not end with the application's own key text*");
    }

    [Fact]
    public void A_suffix_layout_refuses_a_standard_pattern_that_does_not_end_with_the_suffix()
    {
        using var provider = Build(o => o.RedisKeyStrategyFactory = new Factory(new SuffixStrategy()));
        var builder = SuffixRegistration(standardTail: string.Empty);

        builder.BuildKeyMove(deferPlacement: true);
        var act = () => builder.PlaceKeyMove(RouterServiceCollectionExtensions.ApplicationKeyComposer(provider));

        act.Should().Throw<InvalidOperationException>().WithMessage("*outside the application's namespace*");
    }

    [Fact]
    public void An_opaque_layout_refuses_the_move_and_names_the_strategy()
    {
        using var provider = Build(o => o.RedisKeyStrategyFactory = new Factory(new OpaqueStrategy()));

        var act = () => RouterServiceCollectionExtensions.ApplicationKeyComposer(provider);

        act.Should().Throw<InvalidOperationException>().WithMessage("*OpaqueStrategy*opaque key layout*");
    }

    [Fact]
    public void Without_redis_options_the_library_prefix_stays_leading()
    {
        using var provider = new ServiceCollection().BuildServiceProvider();

        RouterServiceCollectionExtensions.ApplicationKeyComposer(provider).Should().BeNull();
    }

    private static RouterBuilder PrefixRegistration(string library, string head = "lib:n:a:") =>
        Register(library, "l:a:*", head + "*", key => head + key, key => key.StartsWith(head, StringComparison.Ordinal) ? key[head.Length..] : null);

    private static RouterBuilder SuffixRegistration(string? inPlacePattern = null, string standardTail = Affix) =>
        Register(Affix, inPlacePattern ?? "l:a:*" + Affix, "n:a:*" + standardTail, key => "n:a:" + key + standardTail, key => key.StartsWith("n:a:", StringComparison.Ordinal) && key.EndsWith(standardTail, StringComparison.Ordinal) ? key["n:a:".Length..^standardTail.Length] : null);

    private static RouterBuilder Register(string library, string inPlacePattern, string standardPattern, Func<string, string> format, Func<string, string?> parse)
    {
        var registration = new KeyMoveCacheRegistration
        {
            Name = "a",
            Group = "g1",
            InPlacePattern = inPlacePattern,
            ParseInPlaceKey = _ => null,
            StandardKeyFormat = new DelegateStandardKeyFormat(standardPattern, format, parse),
        };
        var builder = new RouterBuilder().Add(new RouterCacheRegistration<string> { Name = "a", Group = "g1", Source = new Source(), RedisKey = key => $"l:a:{key}" });
        return builder.UseKeyMove(new Stage(), p => p.UseLibraryKeyPrefix(library).AddGroup("g1").AddCache(registration));
    }

    private static ServiceProvider Build(Action<RedisCacheOptions>? redis = null)
    {
        var services = new ServiceCollection().AddLogging();
        services.AddCaching(
            builder => builder.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddRedis(o => redis?.Invoke(o)),
            o => o.KeyNamespace = "app");
        return services.BuildServiceProvider();
    }

    private sealed class Factory(IRedisKeyStrategy strategy) : IRedisKeyStrategyFactory
    {
        public IRedisKeyStrategy Create(CacheOptions options, Type cacheType) => strategy;

        public IRedisKeyStrategy Create(CacheOptions options, string differentiator) => strategy;
    }

    private sealed class SuffixStrategy : IRedisKeyStrategy
    {
        public KeyLayout Layout => new('.', KeyPlacement.Suffix, "app.s");

        public RedisKey GetRedisKey(CacheKey key) => key.Name + Affix;
    }

    private sealed class OpaqueStrategy : IRedisKeyStrategy
    {
        public KeyLayout Layout => KeyLayout.Opaque;

        public RedisKey GetRedisKey(CacheKey key) => key.Name;
    }

    private sealed class Stage : IMigrationStageSource
    {
        public ValueTask<int?> GetStageAsync(string group, CancellationToken cancellationToken) => ValueTask.FromResult<int?>(2);
    }

    private sealed class Source : ISourceCache<string>
    {
        public ValueTask<SourceRead<string>> GetAsync(string key, CancellationToken cancellationToken) => throw new NotSupportedException();

        public ValueTask<WriteResult> SetAsync(string key, string value, CacheExpiry expiry, CancellationToken cancellationToken) => throw new NotSupportedException();

        public ValueTask<AddResult> TryAddAsync(string key, string value, CacheExpiry expiry, CancellationToken cancellationToken) => throw new NotSupportedException();

        public ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken) => throw new NotSupportedException();

        public ValueTask ClearAsync(CancellationToken cancellationToken) => throw new NotSupportedException();
    }
}
