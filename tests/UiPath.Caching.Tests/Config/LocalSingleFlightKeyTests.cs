using Microsoft.Extensions.Configuration;

namespace UiPath.Caching.Tests.Config;

public class LocalSingleFlightKeyTests
{
    [Fact]
    public void The_single_flight_keys_bind_and_the_old_lock_keys_are_ignored()
    {
        var options = Bind<InMemoryRedisCacheOptions>(("LocalLockEnabled", "false"), ("LocalLockTimeout", "00:00:09"), ("LocalSingleFlightTimeout", "00:00:02"));

        options.LocalSingleFlightEnabled.Should().BeTrue();
        options.LocalSingleFlightTimeout.Should().Be(TimeSpan.FromSeconds(2));
    }

    private static T Bind<T>(params (string Key, string Value)[] values)
        where T : new() =>
        new ConfigurationBuilder()
            .AddInMemoryCollection(values.Select(v => new KeyValuePair<string, string?>(v.Key, v.Value)))
            .Build()
            .Get<T>()!;
}
