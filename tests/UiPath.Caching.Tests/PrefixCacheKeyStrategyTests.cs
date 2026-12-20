namespace UiPath.Caching.Tests;

public class PrefixCacheKeyStrategyTests
{
    public string _prefix = default!;
    public char? _separator = default!;

    private PrefixCacheKeyStrategy Sut { get => field ??= new PrefixCacheKeyStrategy(_prefix, _separator); set; } = null;

    [Theory]
    [InlineData(" App")]
    [InlineData("App ")]
    public void A_prefix_with_edge_whitespace_reports_an_opaque_layout(string prefix) =>
        new PrefixCacheKeyStrategy(prefix).Layout.IsOpaque.Should().BeTrue("the key trims what the layout would describe");

    [Fact]
    public void A_plain_prefix_reports_its_layout() =>
        new PrefixCacheKeyStrategy("App", '.').Layout.Affix.Should().Be("app.");

    [Theory]
    [InlineData("app", ' ')]
    [InlineData("  ", '$')]
    [InlineData("", '$')]
    public void Create_WhenCalled_ThrowsException(string prefix, char? separator)
    {
        _prefix = prefix;
        _separator = separator;

        var act = () => Sut;

        act.Should().Throw<Exception>();
    }

    [Theory]
    [InlineData("app", null, "key", "app:key")]
    [InlineData("xxx", '$', "bla", "xxx$bla")]
    [InlineData("aa", 'B', "ccc", "aabccc")]
    public void WorksAsExpected(string prefix, char? separator, string key, string expected)
    {
        _prefix = prefix;
        _separator = separator;
        CacheKey cacheKey = key;

        var actual = Sut.GetCacheKey<string>(cacheKey);
        actual.Should().Be((CacheKey)expected);
    }

    [Fact]
    public void Preserves_sensitive_casing_through_prefixing()
    {
        var strategy = new PrefixCacheKeyStrategy("MyApp");
        var key = new CacheKey("AbC", CacheKeyCasing.Sensitive);

        var result = strategy.GetCacheKey<string>(key);

        result.Name.Should().Be("myapp:AbC");
        result.Casing.Should().Be(CacheKeyCasing.Sensitive);
    }

    [Fact]
    public void Verbatim_keys_keep_their_name_and_mode_through_prefixing()
    {
        var result = new PrefixCacheKeyStrategy("MyApp").GetCacheKey<string>(CacheKey.Verbatim(" AbC "));

        result.Name.Should().Be("myapp: AbC ");
        result.Casing.Should().Be(CacheKeyCasing.Verbatim);
    }

    [Fact]
    public void Insensitive_keys_behave_exactly_as_before()
    {
        var strategy = new PrefixCacheKeyStrategy("MyApp");
        var result = strategy.GetCacheKey<string>(new CacheKey("AbC"));
        result.Name.Should().Be("myapp:abc");
    }

    [Theory]
    [InlineData("app", null, "key", "app:key")]
    [InlineData("xxx", '$', "bla", "xxx$bla")]
    [InlineData("aa", 'B', "ccc", "aabccc")]
    public void Writes_the_composed_key_into_a_span(string prefix, char? separator, string key, string expected)
    {
        _prefix = prefix;
        _separator = separator;
        Span<char> buffer = stackalloc char[16];

        Sut.TryGetCacheKey<string>(key, buffer, out var written).Should().BeTrue();

        buffer[..written].ToString().Should().Be(expected);
    }

    [Fact]
    public void A_span_too_small_for_the_composed_key_is_refused()
    {
        _prefix = "app";
        Span<char> buffer = stackalloc char[6];

        Sut.TryGetCacheKey<string>("key", buffer, out var written).Should().BeFalse();

        written.Should().Be(0);
    }
}
