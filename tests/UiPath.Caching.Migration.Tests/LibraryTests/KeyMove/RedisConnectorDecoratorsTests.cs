using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed class RedisConnectorDecoratorsTests
{
    [Fact]
    public void Options_with_no_endpoints_resolve_to_the_live_configuration_with_its_tls()
    {
        var resolved = RedisConnectorDecorators.Resolve(new ConfigurationOptions { User = "u" }, "10.0.0.1:6380,ssl=true,sslHost=live.host");

        resolved.Ssl.Should().BeTrue();
        resolved.SslHost.Should().Be("live.host");
        resolved.EndPoints.Should().ContainSingle();
    }

    [Fact]
    public void Options_with_the_endpoints_of_the_live_configuration_resolve_to_themselves()
    {
        var configured = new ConfigurationOptions { User = "u", EndPoints = { "10.0.0.2:6379", "10.0.0.3:6379" } };

        RedisConnectorDecorators.Resolve(configured, "10.0.0.3:6379,10.0.0.2:6379,ssl=true").Should().BeSameAs(configured);
    }

    [Theory]
    [InlineData("myhost", "myhost:6379")]
    [InlineData("MyHost,ssl=true", "myhost:6380,ssl=true")]
    [InlineData("10.0.0.2", "10.0.0.2:6379")]
    public void An_endpoint_written_with_no_port_equals_the_live_one_with_the_default_port(string configuredString, string live)
    {
        var configured = ConfigurationOptions.Parse(configuredString);

        RedisConnectorDecorators.Resolve(configured, live).Should().BeSameAs(configured);
    }

    [Fact]
    public void An_endpoint_written_with_no_port_differs_from_another_host()
    {
        var configured = ConfigurationOptions.Parse("myhost");

        var act = () => RedisConnectorDecorators.Resolve(configured, "other:6379");

        act.Should().Throw<InvalidOperationException>();
    }

    [Fact]
    public void Options_with_other_endpoints_than_the_live_configuration_are_refused()
    {
        var configured = new ConfigurationOptions { User = "u", EndPoints = { "10.0.0.2:6379" } };

        var act = () => RedisConnectorDecorators.Resolve(configured, "10.0.0.1:6380");

        act.Should().Throw<InvalidOperationException>().WithMessage("*connection factory changed the endpoints*");
    }

    [Fact]
    public void A_connector_that_is_no_library_connector_has_no_configuration_factory()
    {
        RedisConnectorDecorators.ConfigurationFactory(new DecoratingConnector(new PrefixingConnector(null!, "p:"))).Should().BeNull();
    }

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
