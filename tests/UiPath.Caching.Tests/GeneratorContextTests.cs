namespace UiPath.Caching.Tests;

public sealed class GeneratorContextTests
{
    private static readonly ManualTimeProvider Clock = new(DateTimeOffset.UnixEpoch);

    [Fact]
    public void A_default_context_has_no_previous_value()
    {
        var context = default(GeneratorContext<string>);

        context.HasPreviousValue.Should().BeFalse();
        context.PreviousValue.Should().BeNull();
        context.ETag.Should().BeNull();
        context.LastModified.Should().BeNull();
    }

    [Fact]
    public void NotModified_without_a_previous_value_throws()
    {
        var act = () => default(GeneratorContext<string>).NotModified();

        act.Should().Throw<InvalidOperationException>();
    }

    [Fact]
    public void NotModified_returns_the_previous_value_and_its_validators()
    {
        var lastModified = Clock.GetUtcNow();
        var context = GeneratorContext<string>.WithPrevious("v", "e1", lastModified);

        var result = context.NotModified();

        context.HasPreviousValue.Should().BeTrue();
        result.Value.Should().Be("v");
        result.ETag.Should().Be("e1");
        result.LastModified.Should().Be(lastModified);
        result.IsNotModified.Should().BeTrue();
        result.Expiration.Should().BeNull();
    }

    [Fact]
    public void NotModified_takes_an_expiration()
    {
        var expiration = Clock.GetUtcNow().AddMinutes(1);
        var context = GeneratorContext<string>.WithPrevious("v");

        context.NotModified(expiration).Expiration.Should().Be(expiration);
    }

    [Fact]
    public void Modified_carries_the_new_value_validators_and_expiration()
    {
        var lastModified = Clock.GetUtcNow();
        var expiration = lastModified.AddMinutes(1);
        var context = GeneratorContext<string>.WithPrevious("old", "old-tag", lastModified.AddMinutes(-1));

        var result = context.Modified("new", "new-tag", lastModified, expiration);

        result.Value.Should().Be("new");
        result.ETag.Should().Be("new-tag");
        result.LastModified.Should().Be(lastModified);
        result.Expiration.Should().Be(expiration);
        result.IsNotModified.Should().BeFalse();
    }

    [Fact]
    public void A_default_result_is_a_modified_null()
    {
        var result = default(GeneratorResult<string>);

        result.IsNotModified.Should().BeFalse();
        result.Value.Should().BeNull();
    }
}
