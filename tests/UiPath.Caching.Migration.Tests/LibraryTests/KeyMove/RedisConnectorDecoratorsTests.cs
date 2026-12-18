using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed class RedisConnectorDecoratorsTests
{
    [Fact]
    public void A_connector_that_is_no_decorator_and_no_library_connector_has_no_library_connector()
    {
        var connector = new PrefixingConnector(null!, "p:");

        RedisConnectorDecorators.Library(connector).Should().BeNull();
    }

    [Fact]
    public void Wrappers_over_a_connector_that_is_no_library_connector_have_none_either()
    {
        var connector = new DecoratingConnector(new DecoratingConnector(new PrefixingConnector(null!, "p:")));

        RedisConnectorDecorators.Library(connector).Should().BeNull();
    }

    [Fact]
    public void A_chain_past_the_depth_cap_is_refused()
    {
        IRedisConnector connector = new PrefixingConnector(null!, "p:");
        for (var i = 0; i <= RedisConnectorDecorators.MaxDepth; i++)
        {
            connector = new DecoratingConnector(connector);
        }

        var act = () => RedisConnectorDecorators.Library(connector);

        act.Should().Throw<InvalidOperationException>().WithMessage("*wrapped more than 16 levels*");
    }

    [Fact]
    public void A_chain_at_the_depth_cap_is_followed()
    {
        IRedisConnector connector = new PrefixingConnector(null!, "p:");
        for (var i = 0; i < RedisConnectorDecorators.MaxDepth; i++)
        {
            connector = new DecoratingConnector(connector);
        }

        RedisConnectorDecorators.Library(connector).Should().BeNull();
    }

    [Fact]
    public void A_decorator_with_no_inner_connector_is_refused()
    {
        var connector = new DecoratingConnector(new DecoratingConnector(null));

        var act = () => RedisConnectorDecorators.Library(connector);

        act.Should().Throw<InvalidOperationException>().WithMessage("*Inner is null*");
    }
}
