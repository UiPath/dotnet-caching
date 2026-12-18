using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed class RedisConnectorDecoratorsTests
{
    [Fact]
    public void Options_with_no_endpoints_take_the_endpoints_and_tls_of_the_live_connection_and_keep_their_credentials()
    {
        var configured = new ConfigurationOptions { User = "u", Password = "p", SslHost = "own.host" };

        var merged = RedisConnectorDecorators.WithLiveConnection(configured, "10.0.0.1:6380,ssl=true,sslHost=live.host,serviceName=svc,defaultDatabase=3,password=live");

        merged.EndPoints.Should().ContainSingle().Which.ToString().Should().Be("10.0.0.1:6380");
        merged.Ssl.Should().BeTrue();
        merged.SslHost.Should().Be("own.host");
        merged.ServiceName.Should().Be("svc");
        merged.DefaultDatabase.Should().Be(3);
        merged.User.Should().Be("u");
        merged.Password.Should().Be("p");
    }

    [Fact]
    public void Options_that_have_endpoints_are_left_as_they_are()
    {
        var configured = new ConfigurationOptions { EndPoints = { "10.0.0.2:6379" } };

        var merged = RedisConnectorDecorators.WithLiveConnection(configured, "10.0.0.1:6380,ssl=true");

        merged.EndPoints.Should().ContainSingle().Which.ToString().Should().Be("10.0.0.2:6379");
        merged.Ssl.Should().BeFalse();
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
