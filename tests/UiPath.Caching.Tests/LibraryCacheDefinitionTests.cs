namespace UiPath.Caching.Tests;

public class LibraryCacheDefinitionTests
{
    private const string Provider = KnownCacheProviderNames.InMemoryRedis;

    [Fact]
    public void A_definition_holds_its_name_provider_key_strategy_and_policy()
    {
        var keys = new PrefixCacheKeyStrategy("org-unit");
        var policy = new CachePolicy { LocalExpiration = TimeSpan.FromSeconds(5) };

        var definition = LibraryCacheDefinition.Create<Item>("org-unit", Provider, keys, policy);

        definition.Name.Should().Be("org-unit");
        definition.Provider.Should().Be(Provider);
        definition.KeyStrategy.Should().BeSameAs(keys);
        definition.Policy.Should().BeSameAs(policy);
        definition.ValueType.Should().Be<Item>();
    }

    [Fact]
    public void A_definition_without_a_policy_leaves_the_policy_to_the_factory() =>
        LibraryCacheDefinition.Create<Item>("org-unit", Provider, new PrefixCacheKeyStrategy("org-unit")).Policy.Should().BeNull();

    [Fact]
    public void A_definition_of_a_type_no_cache_can_hold_is_refused_when_it_is_made()
    {
        var act = () => LibraryCacheDefinition.Create<int>("org-unit", Provider, new PrefixCacheKeyStrategy("org-unit"));

        act.Should().Throw<NotCacheableException>();
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData(" ")]
    public void A_definition_needs_a_name_and_a_provider(string? text)
    {
        var keys = new PrefixCacheKeyStrategy("org-unit");

        var noName = () => LibraryCacheDefinition.Create<Item>(text!, Provider, keys);
        var noProvider = () => LibraryCacheDefinition.Create<Item>("org-unit", text!, keys);

        noName.Should().Throw<ArgumentException>().WithParameterName("name");
        noProvider.Should().Throw<ArgumentException>().WithParameterName("provider");
    }

    [Fact]
    public void A_definition_needs_a_key_strategy()
    {
        var act = () => LibraryCacheDefinition.Create<Item>("org-unit", Provider, null!);

        act.Should().Throw<ArgumentNullException>().WithParameterName("keys");
    }

    [Fact]
    public async Task The_factory_creates_the_cache_from_the_definition_with_its_provider_key_strategy_and_policy()
    {
        var inner = Substitute.For<ICache>();
        var factory = Substitute.For<ICacheFactory>();
        factory.CreateCache(Provider).Returns(inner);
        var policy = new CachePolicy { LocalExpiration = TimeSpan.FromSeconds(5) };
        var definition = LibraryCacheDefinition.Create<Item>("org-unit", Provider, new PrefixCacheKeyStrategy("org-unit"), policy);

        var cache = factory.CreateCacheFrom(definition);
        await cache.GetAsync("Key1", TestContext.Current.CancellationToken);

        cache.Should().BeOfType<Cache<Item>>().Which.Policy.Should().BeSameAs(policy);
        await inner.Received(1).GetAsync<Item>(Arg.Is<CacheKey>(key => key.Name == "org-unit:key1"), policy, Arg.Any<CancellationToken>());
    }

    [Fact]
    public void The_factory_refuses_a_missing_definition()
    {
        var act = () => Substitute.For<ICacheFactory>().CreateCacheFrom<Item>(null!);

        act.Should().Throw<ArgumentNullException>().WithParameterName("definition");
    }

    // A compile-time regression: a null argument has to keep binding to the provider-name overloads, as it did before definitions existed.
    [Fact]
    public void A_call_with_a_null_provider_name_still_binds_to_the_provider_name_overloads()
    {
        var inner = Substitute.For<ICache>();
        var factory = Substitute.For<ICacheFactory>();
        factory.CreateCache((string?)null).Returns(inner);

        var cache = factory.CreateCache<Item>(null);

        cache.Should().BeOfType<Cache<Item>>();
    }

    private sealed record Item(string Value);
}
