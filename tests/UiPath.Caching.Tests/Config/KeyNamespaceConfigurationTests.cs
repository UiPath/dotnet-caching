using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Tests.Config;

public class KeyNamespaceConfigurationTests
{
    [Fact]
    public void Only_the_old_key_binds_to_KeyNamespace()
    {
        using var provider = Register(("Caching:AppShortName", "legacy"));

        provider.GetRequiredService<IOptions<CacheOptions>>().Value.KeyNamespace.Should().Be("legacy");
    }

    [Fact]
    public void Only_the_new_key_binds_to_KeyNamespace()
    {
        using var provider = Register(("Caching:KeyNamespace", "current"));

        provider.GetRequiredService<IOptions<CacheOptions>>().Value.KeyNamespace.Should().Be("current");
    }

    [Fact]
    public void Both_keys_with_the_same_value_bind()
    {
        using var provider = Register(("Caching:KeyNamespace", "same"), ("Caching:AppShortName", "same"));

        provider.GetRequiredService<IOptions<CacheOptions>>().Value.KeyNamespace.Should().Be("same");
    }

    [Fact]
    public void Both_keys_with_different_values_fail_and_name_both_keys()
    {
        var act = () => Register(("Caching:KeyNamespace", "current"), ("Caching:AppShortName", "legacy"));

        act.Should().Throw<InvalidOperationException>()
            .Which.Message.Should().Contain("KeyNamespace").And.Contain("AppShortName").And.Contain("Caching");
    }

    [Fact]
    public void Neither_key_leaves_the_missing_value_guard_naming_KeyNamespace()
    {
        using var provider = Register(("Caching:Enabled", "true"));
        var options = provider.GetRequiredService<IOptions<CacheOptions>>().Value;

        var act = () => new DefaultRedisKeyStrategyFactory().Create(options, typeof(ICache));

        act.Should().Throw<ArgumentException>().Which.Message.Should().Contain("KeyNamespace");
    }

    private static ServiceProvider Register(params (string Key, string? Value)[] values)
    {
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(values.ToDictionary(v => v.Key, v => v.Value))
            .Build();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddCaching(configuration, _ => { });
        return services.BuildServiceProvider();
    }
}
