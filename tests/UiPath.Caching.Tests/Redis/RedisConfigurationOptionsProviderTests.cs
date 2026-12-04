using System.Globalization;
using System.Reflection;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Config;

namespace UiPath.Caching.Tests.Redis;

public class RedisConfigurationOptionsProviderTests
{
    private const string Endpoint = "127.0.0.1:6379";

    [Theory]
    [InlineData(Endpoint, null)]
    [InlineData("", null)]
    [InlineData(Endpoint + ",connectTimeout=1234,syncTimeout=2345", " CoNnEcTtImEoUt = 1234 , syncTimeout=2345,asyncTimeout=3456")]
    [InlineData(Endpoint + ",connectTimeout=1000", "connectTimeout=1234")]
    public void Typed_timeouts_apply_with_or_without_matching_text(string connectionString, string? extraParams)
    {
        var options = new RedisConnectionOptions
        {
            ConnectionString = connectionString,
            ConnectionStringExtraParams = extraParams,
            ConnectionFactory = (_, _) => throw new InvalidOperationException("Configuration should not open a connection."),
        };
        BindTimeouts(options, ("ConnectTimeout", "0:00:01.234"), ("SyncTimeout", "0:00:02.345"), ("AsyncTimeout", "0:00:03.456"));

        var provider = Provider(options);
        var config = provider.GetConfiguration();

        (config.ConnectTimeout, config.SyncTimeout, config.AsyncTimeout).Should().Be((1234, 2345, 3456));
    }

    [Fact]
    public void Text_timeouts_still_apply_without_typed_values()
    {
        var config = Provider(new RedisConnectionOptions
        {
            ConnectionString = Endpoint + ",connectTimeout=1234",
            ConnectionStringExtraParams = "syncTimeout=2345,asyncTimeout=3456",
        }).GetConfiguration();

        (config.ConnectTimeout, config.SyncTimeout, config.AsyncTimeout).Should().Be((1234, 2345, 3456));
    }

    [Theory]
    [InlineData("ConnectTimeout", "connectTimeout", false)]
    [InlineData("SyncTimeout", "syncTimeout", true)]
    [InlineData("AsyncTimeout", "asyncTimeout", false)]
    public void Each_typed_timeout_overrides_its_connection_string_value(string property, string key, bool useExtraParams)
    {
        var timeout = $"{key}=1307";
        var options = new RedisConnectionOptions
        {
            ConnectionString = useExtraParams ? Endpoint : $"{Endpoint},{timeout}",
            ConnectionStringExtraParams = useExtraParams ? timeout : null,
        };
        BindTimeouts(options, (property, "0:00:02.519"));

        var config = Provider(options).GetConfiguration();

        config.ToString(includePassword: false).Split(',').Should().Contain($"{key}=2519");
    }

    [Fact]
    public void Registration_accepts_a_typed_override_even_with_a_lazy_connection()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Caching:KeyNamespace"] = "test",
            ["Caching:Connections:Redis:ConnectionString"] = Endpoint + ",asyncTimeout=1307",
            ["Caching:Connections:Redis:AsyncTimeout"] = "0:00:02.519",
        }).Build();

        var services = new ServiceCollection().AddLogging();
        services.AddCaching(configuration, builder => builder.AddRedisConnection());
        using var root = services.BuildServiceProvider();

        root.GetRequiredService<IRedisConfigurationOptionsProvider>().GetConfiguration().AsyncTimeout.Should().Be(2519);
    }

    [Fact]
    public void Registration_checks_typed_ranges_without_parsing_connection_text()
    {
        var register = () => new ServiceCollection().AddCaching(builder => builder.AddRedisConnection(options =>
        {
            options.ConnectionString = Endpoint + ",asyncTimeout=invalid";
            options.AsyncTimeout = TimeSpan.Zero;
        }));

        register.Should().Throw<InvalidOperationException>().WithMessage("*AsyncTimeout*milliseconds*");
    }

    [Fact]
    public void Registration_can_defer_connection_text_parsing_when_a_typed_timeout_is_set()
    {
        var register = () => new ServiceCollection().AddCaching(builder => builder.AddRedisConnection(options =>
        {
            options.ConnectionString = Endpoint + ",asyncTimeout=invalid";
            options.AsyncTimeout = TimeSpan.FromSeconds(2);
        }));

        register.Should().NotThrow();
    }

    [Fact]
    public void The_client_supplies_timeouts_when_no_settings_name_them()
    {
        var config = Provider(new RedisConnectionOptions { ConnectionString = Endpoint }).GetConfiguration();
        var defaults = ConfigurationOptions.Parse(Endpoint);

        (config.ConnectTimeout, config.SyncTimeout, config.AsyncTimeout)
            .Should().Be((defaults.ConnectTimeout, defaults.SyncTimeout, defaults.AsyncTimeout));
    }

    [Theory]
    [InlineData("0:00:00")]
    [InlineData("-0:00:01")]
    [InlineData("24.20:31:23.648")]
    [InlineData("0:00:00.0015")]
    public void Typed_timeouts_require_positive_whole_milliseconds_in_the_client_range(string value)
    {
        var options = new RedisConnectionOptions();
        BindTimeouts(options, ("SyncTimeout", value));

        var getConfiguration = () => Provider(options).GetConfiguration();

        var error = getConfiguration.Should().Throw<InvalidOperationException>().Which;
        error.Message.Should().Contain("SyncTimeout").And.Contain("milliseconds")
            .And.Contain(TimeSpan.Parse(value, CultureInfo.InvariantCulture).ToString("c", CultureInfo.InvariantCulture));
    }

    [Theory]
    [InlineData("0:00:00.001", 1)]
    [InlineData("24.20:31:23.647", int.MaxValue)]
    public void Typed_timeouts_accept_the_inclusive_client_boundaries(string value, int milliseconds)
    {
        var options = new RedisConnectionOptions();
        BindTimeouts(options, ("ConnectTimeout", value), ("SyncTimeout", value), ("AsyncTimeout", value));

        var config = Provider(options).GetConfiguration();

        (config.ConnectTimeout, config.SyncTimeout, config.AsyncTimeout).Should().Be((milliseconds, milliseconds, milliseconds));
    }

    [Fact]
    public void Typed_async_timeout_drives_the_derived_maintenance_timeout()
    {
        var options = new RedisConnectionOptions();
        BindTimeouts(options, ("AsyncTimeout", "0:00:03"));
        var provider = Provider(options);
        var config = provider.GetConfiguration();

        provider.ReapplyDerivedBounds(config);

        config.ToString().Should().Contain("maintRelaxedTimeout=6");
    }

    [Fact]
    public void A_password_supplied_in_code_cannot_look_like_a_maintenance_timeout()
    {
        var provider = Provider(new RedisConnectionOptions { AsyncTimeout = TimeSpan.FromSeconds(3) });
        var config = provider.GetConfiguration();
        config.Password = "part,maintRelaxedTimeout=1";

        provider.ReapplyDerivedBounds(config);

        config.ToString(includePassword: false).Should().Contain("maintRelaxedTimeout=6");
    }

    [Fact]
    public void Redis_cache_timeout_stays_public_and_is_obsolete()
    {
        var property = typeof(RedisCacheOptions).GetProperty("Timeout")!;
        property.PropertyType.Should().Be<TimeSpan>();
        property.GetMethod!.IsPublic.Should().BeTrue();
        property.SetMethod!.IsPublic.Should().BeTrue();

        var obsolete = property.GetCustomAttribute<ObsoleteAttribute>();
        obsolete.Should().NotBeNull();
        obsolete!.IsError.Should().BeFalse();
        obsolete.Message.Should().Contain("RedisConnectionOptions.ConnectTimeout")
            .And.Contain("SyncTimeout").And.Contain("AsyncTimeout")
            .And.Contain("router").And.Contain("until 4.0");
    }

    private static RedisConfigurationOptionsProvider Provider(RedisConnectionOptions options) =>
        new(NullLoggerFactory.Instance, Options.Create(options));

    private static void BindTimeouts(RedisConnectionOptions options, params (string Key, string Value)[] timeouts) =>
        new ConfigurationBuilder()
            .AddInMemoryCollection(timeouts.Select(timeout => KeyValuePair.Create<string, string?>(timeout.Key, timeout.Value)))
            .Build().Bind(options);
}
