using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using StackExchange.Redis.Configuration;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

[Trait("Category", "Integration")]
[Collection("RedisIntegration")]
public sealed class SideConnectionsAuthenticationTests(RedisContainerFixture fixture)
{
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task Both_dedicated_connections_authenticate_with_the_configured_password_or_provider(bool useProvider, bool decorated)
    {
        Assert.SkipUnless(fixture.Enabled && fixture.SupportsAcl && !fixture.IsCluster, "Requires the standalone Redis integration fixture with ACL support.");
        var endpoint = fixture.ConnectionString;
        await using var admin = await ConnectionMultiplexer.ConnectAsync($"{endpoint},allowAdmin=true");
        var server = admin.GetServer(admin.GetEndPoints()[0]);
        var user = $"side-connection-{Guid.NewGuid():N}";
        const string password = "dedicated-side-test";
        await server.ExecuteAsync("ACL", "SETUSER", user, "on", ">" + password, "~*", "&*", "+@all");
        try
        {
            var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
            var provider = new SideCredentialProvider(user, password);
            var configuration = useProvider ? endpoint : $"{endpoint},user={user},password={password}";
            using var sourceLibrary = Connector(configuration!, useProvider ? [provider] : [], clock);
            using var destinationLibrary = Connector(configuration!, useProvider ? [provider] : [], clock);
            IRedisConnector source = decorated ? new DecoratingConnector(new DecoratingConnector(sourceLibrary)) : sourceLibrary;
            IRedisConnector destination = decorated ? new DecoratingConnector(new DecoratingConnector(destinationLibrary)) : destinationLibrary;
            var ct = TestContext.Current.CancellationToken;
            await source.ConnectAsync(ct);
            await destination.ConnectAsync(ct);
            ((string?)await source.Database.ExecuteAsync("ACL", "WHOAMI")).Should().Be(user);
            ((string?)await destination.Database.ExecuteAsync("ACL", "WHOAMI")).Should().Be(user);

            var options = new KeyMoveStateOptions();
            await using var opened = await SideConnections.OpenAsync(source, destination, options, string.Empty, string.Empty, ct);
            var sourceBarrier = opened.Barrier(RecordSide.Src);
            var destinationBarrier = opened.Barrier(RecordSide.Dst);
            sourceBarrier.Multiplexer.Should().NotBeSameAs(source.Database.Multiplexer);
            destinationBarrier.Multiplexer.Should().NotBeSameAs(destination.Database.Multiplexer);
            ((string?)await sourceBarrier.ExecuteAsync("ACL", "WHOAMI")).Should().Be(user);
            ((string?)await destinationBarrier.ExecuteAsync("ACL", "WHOAMI")).Should().Be(user);
            await using var watchedSource = await opened.WatchControlAsync(RecordSide.Src, sourceBarrier.Multiplexer.GetEndPoints().Single(), ct);
            await using var watchedDestination = await opened.WatchControlAsync(RecordSide.Dst, destinationBarrier.Multiplexer.GetEndPoints().Single(), ct);
            ((string?)await watchedSource.Server.ExecuteAsync("ACL", "WHOAMI")).Should().Be(user);
            ((string?)await watchedDestination.Server.ExecuteAsync("ACL", "WHOAMI")).Should().Be(user);
        }
        finally
        {
            await server.ExecuteAsync("ACL", "DELUSER", user);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_connector_whose_factory_supplies_the_endpoint_gives_the_move_the_live_endpoint(bool decorated)
    {
        Assert.SkipUnless(fixture.Enabled && fixture.SupportsAcl && !fixture.IsCluster, "Requires the standalone Redis integration fixture with ACL support.");
        var endpoint = fixture.ConnectionString;
        await using var admin = await ConnectionMultiplexer.ConnectAsync($"{endpoint},allowAdmin=true");
        var server = admin.GetServer(admin.GetEndPoints()[0]);
        var user = $"side-factory-{Guid.NewGuid():N}";
        const string password = "dedicated-factory-test";
        await server.ExecuteAsync("ACL", "SETUSER", user, "on", ">" + password, "~*", "&*", "+@all");
        try
        {
            var options = Options.Create(new RedisConnectionOptions
            {
                EnableHangDetection = false,
                ConnectionFactory = async (configuration, _) =>
                {
                    var fixtureOptions = ConfigurationOptions.Parse(endpoint!);
                    foreach (var parsed in fixtureOptions.EndPoints)
                    {
                        configuration.EndPoints.Add(parsed);
                    }

                    configuration.Ssl = fixtureOptions.Ssl;
                    configuration.SslHost = fixtureOptions.SslHost;
                    configuration.SslProtocols = fixtureOptions.SslProtocols;
                    configuration.AllowAdmin = true;
                    return await ConnectionMultiplexer.ConnectAsync(configuration);
                },
            });
            var provider = new RedisConfigurationOptionsProvider(NullLoggerFactory.Instance, options);
            var factory = new ConnectionMultiplexerFactory(options, NullRedisProfiler.Instance);
            using var library = new RedisConnector(NullTelemetryProvider.Instance, provider, factory, options, [new SideCredentialProvider(user, password)], new ManualTimeProvider(DateTimeOffset.UnixEpoch));
            IRedisConnector connector = decorated ? new DecoratingConnector(library) : library;
            var ct = TestContext.Current.CancellationToken;
            await connector.ConnectAsync(ct);

            var moved = await SideConnections.ConfigurationOfAsync(connector, ct);

            var live = ConfigurationOptions.Parse(connector.Database.Multiplexer.Configuration);
            moved.EndPoints.Should().BeEquivalentTo(live.EndPoints);
            moved.EndPoints.Should().NotBeEmpty();
            moved.Ssl.Should().Be(live.Ssl);
        }
        finally
        {
            await server.ExecuteAsync("ACL", "DELUSER", user);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_pass_through_connection_factory_keeps_the_configured_credentials_for_the_move(bool decorated)
    {
        Assert.SkipUnless(fixture.Enabled && fixture.SupportsAcl && !fixture.IsCluster, "Requires the standalone Redis integration fixture with ACL support.");
        var endpoint = fixture.ConnectionString;
        await using var admin = await ConnectionMultiplexer.ConnectAsync($"{endpoint},allowAdmin=true");
        var server = admin.GetServer(admin.GetEndPoints()[0]);
        var user = $"side-passthrough-{Guid.NewGuid():N}";
        const string password = "dedicated-passthrough-test";
        await server.ExecuteAsync("ACL", "SETUSER", user, "on", ">" + password, "~*", "&*", "+@all");
        try
        {
            var options = Options.Create(new RedisConnectionOptions
            {
                ConnectionString = endpoint + ",allowAdmin=true",
                EnableHangDetection = false,
                ConnectionFactory = async (configuration, _) => await ConnectionMultiplexer.ConnectAsync(configuration),
            });
            var provider = new RedisConfigurationOptionsProvider(NullLoggerFactory.Instance, options);
            var factory = new ConnectionMultiplexerFactory(options, NullRedisProfiler.Instance);
            using var library = new RedisConnector(NullTelemetryProvider.Instance, provider, factory, options, [new SideCredentialProvider(user, password)], new ManualTimeProvider(DateTimeOffset.UnixEpoch));
            IRedisConnector connector = decorated ? new DecoratingConnector(library) : library;
            var ct = TestContext.Current.CancellationToken;
            await connector.ConnectAsync(ct);

            var moved = await SideConnections.ConfigurationOfAsync(connector, ct);

            await using var side = await ConnectionMultiplexer.ConnectAsync(moved);
            ((string?)await side.GetDatabase().ExecuteAsync("ACL", "WHOAMI")).Should().Be(user);
        }
        finally
        {
            await server.ExecuteAsync("ACL", "DELUSER", user);
        }
    }

    [Fact]
    public async Task Watch_control_without_configuration_refuses_to_open_a_connection()
    {
        Assert.SkipUnless(fixture.Enabled && !fixture.IsCluster, "Requires the standalone Redis integration fixture.");
        await using var multiplexer = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString!);
        var database = multiplexer.GetDatabase();
        await using var connections = new SideConnections(database, database, new KeyMoveStateOptions());

        var open = async () =>
        {
            await using var connection = await connections.WatchControlAsync(RecordSide.Src, multiplexer.GetEndPoints().Single(), TestContext.Current.CancellationToken);
        };

        await open.Should().ThrowAsync<RedisException>().WithMessage("*configuration is unavailable*");
    }

    private static RedisConnector Connector(string configuration, IRedisConnectionConfigurator[] configurators, TimeProvider time)
    {
        var options = Options.Create(new RedisConnectionOptions { ConnectionString = configuration + ",allowAdmin=true", EnableHangDetection = false });
        var provider = new RedisConfigurationOptionsProvider(NullLoggerFactory.Instance, options);
        var factory = new ConnectionMultiplexerFactory(options, NullRedisProfiler.Instance);
        return new RedisConnector(NullTelemetryProvider.Instance, provider, factory, options, configurators, time);
    }

    private sealed class SideCredentialProvider(string user, string password) : DefaultOptionsProvider, IRedisConnectionConfigurator
    {
        public override string User => user;

        public override string Password => password;

        public ValueTask ConfigureAsync(ConfigurationOptions configuration, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            configuration.Defaults = this;
            return ValueTask.CompletedTask;
        }
    }
}
