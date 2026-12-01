using System.Linq.Expressions;
using Microsoft.Extensions.Configuration;

namespace UiPath.Caching.Tests;

public class CacheFactoryProviderByNameTests
{
    private const string Custom = "Custom";
    private const string Throws = "throws";
    private const string? Off = null;
    private const string Fallback = KnownCacheProviderNames.InMemory;

    private static readonly string[] Setups = ["all on", "Redis off", "Redis gone", "Custom off", "InMemoryRedis off", "Redis and InMemoryRedis off", "Redis and InMemory off"];

    private readonly CacheOptions _options = new() { DefaultCache = KnownCacheProviderNames.InMemoryRedis };
    private readonly Dictionary<string, ICacheProvider> _providers = Providers("all on");

    // Fallback, setup, name called, the provider the caches come from (or Throws).
    public static TheoryData<string?, string, string, string> Rows() => new()
    {
        { Off, "all on", KnownCacheProviderNames.Redis, KnownCacheProviderNames.Redis },
        { Off, "Redis off", KnownCacheProviderNames.Redis, KnownCacheProviderNames.InMemoryRedis },
        { Off, "Redis gone", KnownCacheProviderNames.Redis, KnownCacheProviderNames.InMemoryRedis },
        { Off, "Custom off", Custom, KnownCacheProviderNames.InMemoryRedis },
        { Off, "all on", "Redsi", KnownCacheProviderNames.InMemoryRedis },
        { Off, "Redis and InMemoryRedis off", KnownCacheProviderNames.Redis, NullCache.Instance.Name },
        { Off, "Redis and InMemoryRedis off", "Redsi", NullCache.Instance.Name },
        { Fallback, "all on", KnownCacheProviderNames.Redis, KnownCacheProviderNames.Redis },
        { Fallback, "all on", "redis", KnownCacheProviderNames.Redis },
        { Fallback, "Redis off", KnownCacheProviderNames.Redis, KnownCacheProviderNames.InMemory },
        { Fallback, "Redis gone", KnownCacheProviderNames.Redis, KnownCacheProviderNames.InMemory },
        { Fallback, "Custom off", Custom, KnownCacheProviderNames.InMemory },
        { Fallback, "Redis and InMemoryRedis off", KnownCacheProviderNames.Redis, KnownCacheProviderNames.InMemory },
        { Fallback, "all on", "Redsi", Throws },
        { Fallback, "Redis and InMemory off", KnownCacheProviderNames.Redis, NullCache.Instance.Name },
        { Custom, "Redis off", "REDIS", Custom },
        { "custom", "Redis off", KnownCacheProviderNames.Redis, Custom },
        { "", "Redis off", KnownCacheProviderNames.Redis, KnownCacheProviderNames.InMemoryRedis },
        { " ", "all on", "Redsi", KnownCacheProviderNames.InMemoryRedis },
    };

    public static TheoryData<string?, string?> BlankNames() => new()
    {
        { Off, null }, { Off, "" }, { Off, " " },
        { Fallback, null }, { Fallback, "" }, { Fallback, " " },
    };

    [Theory]
    [MemberData(nameof(Rows))]
    public void A_named_provider_resolves_by_the_fallback_mode(string? fallback, string setup, string providerName, string expected)
    {
        var factory = Factory(fallback, setup);

        if (expected == Throws)
        {
            factory.Invoking(f => f.CreateCache(providerName)).Should().Throw<ArgumentException>().WithMessage($"*'{providerName}'*").Which.ParamName.Should().Be("providerName");
            factory.Invoking(f => f.CreateHashCache(providerName)).Should().Throw<ArgumentException>().WithMessage($"*'{providerName}'*");
            factory.Invoking(f => f.CreateCache<string>(providerName)).Should().Throw<ArgumentException>();
            factory.Invoking(f => f.CreateHashCache<string>(providerName, keyStrategy: null)).Should().Throw<ArgumentException>();
            return;
        }

        var hash = expected == NullCache.Instance.Name ? NullHashCache.Instance.Name : expected;
        factory.CreateCache(providerName).Name.Should().Be(expected);
        factory.CreateHashCache(providerName).Name.Should().Be(hash);
        factory.CreateCache<string>(providerName).Name.Should().Be(expected);
        factory.CreateHashCache<string>(providerName).Name.Should().Be(hash);
        factory.CreateCache<string>(providerName, keyStrategy: null).Name.Should().Be(expected);
        factory.CreateHashCache<string>(providerName, keyStrategy: null).Name.Should().Be(hash);
    }

    [Theory]
    [MemberData(nameof(BlankNames))]
    public void A_null_or_blank_name_gives_the_default_cache_in_both_modes(string? fallback, string? providerName)
    {
        var factory = Factory(fallback, "Redis off");

        factory.CreateCache(providerName).Name.Should().Be(KnownCacheProviderNames.InMemoryRedis);
        factory.CreateHashCache(providerName).Name.Should().Be(KnownCacheProviderNames.InMemoryRedis);
    }

    [Fact]
    public void With_the_fallback_unset_the_factory_matches_main_for_every_setup_and_name()
    {
        string?[] names = [null, "", " ", KnownCacheProviderNames.Redis, "redis", KnownCacheProviderNames.InMemory, KnownCacheProviderNames.InMemoryRedis, Custom, "Redsi"];
        string[] defaults = [KnownCacheProviderNames.InMemoryRedis, KnownCacheProviderNames.Redis, "Nope"];

        new CacheOptions().DisabledProviderFallback.Should().BeNull();
        foreach (var setup in Setups)
        {
            foreach (var defaultCache in defaults)
            {
                var providers = Providers(setup);
                var factory = new CacheFactory(Options.Create(new CacheOptions { DefaultCache = defaultCache }), providers.Values);
                foreach (var name in names)
                {
                    var main = MainResolves(providers, defaultCache, name);
                    factory.CreateCache(name).Name.Should().Be(main ?? NullCache.Instance.Name, "setup '{0}', default '{1}', name '{2}'", setup, defaultCache, name);
                    factory.CreateHashCache(name).Name.Should().Be(main ?? NullHashCache.Instance.Name, "setup '{0}', default '{1}', name '{2}'", setup, defaultCache, name);
                }
            }
        }
    }

    [Theory]
    [InlineData("Redsi")]
    [InlineData("Memroy")]
    public void An_unknown_fallback_fails_when_the_factory_is_built(string fallback)
    {
        _options.DisabledProviderFallback = fallback;

        var act = () => new CacheFactory(Options.Create(_options), _providers.Values);

        act.Should().Throw<OptionsValidationException>().WithMessage($"*DisabledProviderFallback*'{fallback}'*");
    }

    [Fact]
    public void A_fallback_may_name_a_registered_custom_provider_that_is_disabled()
    {
        _providers[Custom].Enabled.Returns(false);
        _providers[KnownCacheProviderNames.Redis].Enabled.Returns(false);
        _options.DisabledProviderFallback = Custom;
        var factory = new CacheFactory(Options.Create(_options), _providers.Values);

        factory.CreateCache(KnownCacheProviderNames.Redis).Should().BeSameAs(NullCache.Instance);
        factory.CreateHashCache(KnownCacheProviderNames.Redis).Should().BeSameAs(NullHashCache.Instance);
    }

    [Fact]
    public void With_the_fallback_set_a_provider_added_after_the_factory_is_built_can_be_named()
    {
        _options.DisabledProviderFallback = Fallback;
        var factory = new CacheFactory(Options.Create(_options), _providers.Values);
        factory.Invoking(f => f.CreateCache("Late")).Should().Throw<ArgumentException>();

        factory.AddProvider(Provider("Late"));

        factory.CreateCache("Late").Name.Should().Be("Late");
        factory.CreateHashCache("Late").Name.Should().Be("Late");
    }

    [Fact]
    public void The_fallback_binds_from_configuration()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Caching:DisabledProviderFallback"] = Custom,
        }).Build();
        var options = new CacheOptions();
        configuration.GetSection("Caching").Bind(options);
        _providers[KnownCacheProviderNames.Redis].Enabled.Returns(false);

        options.DisabledProviderFallback.Should().Be(Custom);
        new CacheFactory(Options.Create(options), _providers.Values).CreateCache(KnownCacheProviderNames.Redis).Name.Should().Be(Custom);
    }

    [Fact]
    public async Task The_typed_cache_takes_the_key_strategy_and_the_policy_passed()
    {
        var policy = new CachePolicy { LocalExpiration = TimeSpan.FromMinutes(1) };
        var cache = Factory(Off, "all on").CreateCache<string>(KnownCacheProviderNames.Redis, new PrefixCacheKeyStrategy("orders"), policy);

        cache.Name.Should().Be(KnownCacheProviderNames.Redis);
        ((Cache<string>)cache).Policy.Should().BeSameAs(policy);
        await cache.GetAsync("key", TestContext.Current.CancellationToken);
        await _providers[KnownCacheProviderNames.Redis].CreateCache().Received().GetAsync<string>(
            Arg.Is<CacheKey>(k => k.Name == "orders:key"), policy, Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task The_typed_hash_cache_takes_the_key_strategy_passed()
    {
        var cache = Factory(Off, "all on").CreateHashCache<string>(KnownCacheProviderNames.Redis, new PrefixCacheKeyStrategy("orders"));

        cache.Name.Should().Be(KnownCacheProviderNames.Redis);
        await cache.GetAsync("key", TestContext.Current.CancellationToken);
        await _providers[KnownCacheProviderNames.Redis].CreateHashCache().Received().GetAsync<string>(
            Arg.Is<CacheKey>(k => k.Name == "orders:key"), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task A_null_key_strategy_keeps_the_default_one()
    {
        var factory = Factory(Off, "all on");
        var cache = factory.CreateCache<string>(KnownCacheProviderNames.Redis, keyStrategy: null, policy: null);
        var hash = factory.CreateHashCache<string>(KnownCacheProviderNames.Redis, keyStrategy: null);

        ((Cache<string>)cache).Policy.Should().BeNull();
        await cache.GetAsync("key", TestContext.Current.CancellationToken);
        await hash.GetAsync("key", TestContext.Current.CancellationToken);
        await _providers[KnownCacheProviderNames.Redis].CreateCache().Received().GetAsync<string>(
            Arg.Is<CacheKey>(k => k.Name == "key"), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>());
        await _providers[KnownCacheProviderNames.Redis].CreateHashCache().Received().GetAsync<string>(
            Arg.Is<CacheKey>(k => k.Name == "key"), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>());
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData(" ")]
    public void The_new_overloads_refuse_a_missing_provider(string? providerName)
    {
        var factory = Factory(Off, "all on");
        var keys = new PrefixCacheKeyStrategy("orders");

        factory.Invoking(f => f.CreateCache<string>(providerName!, keys)).Should().Throw<ArgumentException>();
        factory.Invoking(f => f.CreateHashCache<string>(providerName!, keys)).Should().Throw<ArgumentException>();
    }

    [Fact]
    public void A_one_argument_call_binds_to_the_existing_overload()
    {
        // An expression tree may not omit optional arguments (CS0854), so a bind to the new overloads would not compile.
        Expression<Func<ICacheFactory, ICache<string>>> cache = f => f.CreateCache<string>("x");
        Expression<Func<ICacheFactory, IHashCache<string>>> hash = f => f.CreateHashCache<string>("x");

        Bound(cache).Should().Equal(typeof(ICacheFactory), typeof(string));
        Bound(hash).Should().Equal(typeof(ICacheFactory), typeof(string));
    }

    [Fact]
    public void Any_factory_gets_the_provider_as_passed()
    {
        var factory = Substitute.For<ICacheFactory>();
        var keys = new PrefixCacheKeyStrategy("orders");

        factory.CreateCache<string>(KnownCacheProviderNames.Redis, keys);
        factory.CreateHashCache<string>(KnownCacheProviderNames.Redis, keys);

        factory.Received(1).CreateCache(KnownCacheProviderNames.Redis);
        factory.Received(1).CreateHashCache(KnownCacheProviderNames.Redis);
    }

    // CacheFactory.CreateCache(string?) on main: GetProvider(providerName ?? DefaultCache) ?? GetProvider(DefaultCache) ?? the null cache.
    private static string? MainResolves(Dictionary<string, ICacheProvider> providers, string defaultCache, string? providerName)
    {
        string? Enabled(string name) => providers.TryGetValue(name, out var provider) && provider.Enabled ? provider.Name : null;
        return Enabled(providerName ?? defaultCache) ?? Enabled(defaultCache);
    }

    private static Type[] Bound(LambdaExpression call) =>
        [.. ((MethodCallExpression)call.Body).Method.GetParameters().Select(p => p.ParameterType)];

    private static Dictionary<string, ICacheProvider> Providers(string setup)
    {
        var providers = new Dictionary<string, ICacheProvider>(StringComparer.OrdinalIgnoreCase);
        foreach (var name in new[] { KnownCacheProviderNames.InMemory, KnownCacheProviderNames.Redis, KnownCacheProviderNames.InMemoryRedis, Custom })
        {
            providers[name] = Provider(name);
        }

        foreach (var part in setup.Replace(" off", string.Empty, StringComparison.Ordinal).Replace(" gone", string.Empty, StringComparison.Ordinal).Split(" and "))
        {
            if (setup.EndsWith(" gone", StringComparison.Ordinal))
            {
                providers.Remove(part);
            }
            else if (setup.EndsWith(" off", StringComparison.Ordinal))
            {
                providers[part].Enabled.Returns(false);
            }
        }

        return providers;
    }

    private static ICacheProvider Provider(string name)
    {
        var provider = Substitute.For<ICacheProvider>();
        provider.Name.Returns(name);
        provider.Enabled.Returns(true);
        var cache = Substitute.For<ICache>();
        cache.Name.Returns(name);
        provider.CreateCache().Returns(cache);
        var hashCache = Substitute.For<IHashCache>();
        hashCache.Name.Returns(name);
        provider.CreateHashCache().Returns(hashCache);
        return provider;
    }

    private CacheFactory Factory(string? fallback, string setup)
    {
        _providers.Clear();
        foreach (var (name, provider) in Providers(setup))
        {
            _providers[name] = provider;
        }

        _options.DisabledProviderFallback = fallback;
        return new CacheFactory(Options.Create(_options), _providers.Values);
    }
}
