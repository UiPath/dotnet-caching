namespace UiPath.Caching.Tests;

public class TypedCacheDefinitionTests
{
    private const string Provider = KnownCacheProviderNames.InMemoryRedis;

    private static readonly PrefixCacheKeyStrategy Keys = new("typed");

    public static TheoryData<object, CacheKey> DefaultKeys => new()
    {
        { "Abc", "Abc" },
        { 42, 42 },
        { 42L, 42L },
        { Guid.Parse("0f8fad5b-d9cb-469f-a165-70867728950e"), Guid.Parse("0f8fad5b-d9cb-469f-a165-70867728950e") },
    };

    [Theory]
    [MemberData(nameof(DefaultKeys), DisableDiscoveryEnumeration = true)]
    public void The_default_key_text_is_the_implicit_cache_key<TKey>(TKey key, CacheKey expected) =>
        Definition<TKey, Item>().Format(key).Should().Be(expected);

    [Fact]
    public void A_key_type_with_no_default_needs_a_formatter()
    {
        var act = () => CacheDefinition.Create<DateOnly, Item>("d", Provider, Keys);

        act.Should().Throw<ArgumentException>().WithMessage("*DateOnly*").WithParameterName("keyFormat");
    }

    [Fact]
    public void A_formatter_of_the_application_names_the_key() =>
        CacheDefinition.Create<int?, Item>("d", Provider, Keys, keyFormat: k => CacheKey.Verbatim("T" + k))
            .Format(7).Name.Should().Be("T7");

    [Fact]
    public void A_verbatim_formatter_keeps_two_keys_that_differ_by_case_apart()
    {
        var verbatim = CacheDefinition.Create<string, Item>("d", Provider, Keys, keyFormat: k => CacheKey.Verbatim(k));

        verbatim.Format("Abc").Should().NotBe(verbatim.Format("abc"));
        Definition<string, Item>().Format("Abc").Should().Be(Definition<string, Item>().Format("abc"));
    }

    [Fact]
    public void A_null_key_is_refused_before_the_formatter_runs()
    {
        var definition = CacheDefinition.Create<string, Item>("d", Provider, Keys, keyFormat: _ => throw new InvalidOperationException());

        var act = () => definition.Format(null!);

        act.Should().Throw<ArgumentNullException>();
    }

    [Fact]
    public void A_plain_struct_value_is_stored_as_its_nullable_form()
    {
        var definition = CacheDefinition.Create<string, bool>("flags", Provider, Keys);

        definition.ValueType.Should().Be<bool?>();
        definition.KeyType.Should().Be<string>();
    }

    [Fact]
    public void A_class_or_nullable_struct_value_is_stored_as_it_is()
    {
        Definition<string, Item>().ValueType.Should().Be<Item>();
        Definition<string, int?>().ValueType.Should().Be<int?>();
    }

    [Fact]
    public void A_struct_a_cache_can_hold_is_stored_as_it_is()
    {
        var keys = Substitute.For<ICacheKeyStrategy>();
        var definition = CacheDefinition.Create<string, ReadOnlyMemory<byte>>("blobs", Provider, keys);

        definition.GetCacheKey("k");

        definition.ValueType.Should().Be<ReadOnlyMemory<byte>>();
        keys.ReceivedCalls().Single().GetMethodInfo().GetGenericArguments().Should().Equal(typeof(ReadOnlyMemory<byte>));
    }

    [Fact]
    public void The_key_strategy_sees_the_stored_type()
    {
        var keys = Substitute.For<ICacheKeyStrategy>();

        CacheDefinition.Create<string, bool>("flags", Provider, keys).GetCacheKey("k");

        keys.ReceivedCalls().Single().GetMethodInfo().GetGenericArguments().Should().Equal(typeof(bool?));
    }

    private static CacheDefinition<TKey, TValue> Definition<TKey, TValue>() =>
        CacheDefinition.Create<TKey, TValue>("d", Provider, Keys);

    private sealed record Item(string Value);
}
