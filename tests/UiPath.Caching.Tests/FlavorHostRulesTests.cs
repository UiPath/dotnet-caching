using System.Reflection;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using UiPath.Caching.Config;
using UiPath.Caching.Logging;

namespace UiPath.Caching.Tests;

public class FlavorHostRulesTests
{
    private const string Redis = KnownCacheProviderNames.InMemoryRedis;
    private const string RedisStreams = KnownCacheProviderNames.InMemoryRedisStreams;
    private const string RedisPubSub = KnownCacheProviderNames.InMemoryRedisPubSub;
    private const string Memory = KnownCacheProviderNames.InMemory;
    private const string PubSubEnabled = "Caching:Broadcast:RedisPubSub:Enabled";
    private const string UncappedWarning = "no lifetime cap";
    private const long CustomSizeLimit = 4242;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void InMemory_with_broadcast_on_but_no_topic_factory_serves_its_plain_instance(bool withDisabledBroadcast)
    {
        using var provider = Host(b =>
        {
            if (withDisabledBroadcast)
            {
                b.AddBroadcast(false);
            }

            b.AddMemory(o => o.BroadcastEnable = true);
        });
        var factory = provider.GetRequiredService<ICacheFactory>();

        factory.ProviderNames.Should().Contain(Memory);
        factory.CreateCache(Memory).Name.Should().Be(Memory);
    }

    [Fact]
    public async Task InMemoryRedis_that_selects_a_disabled_transport_fails_host_start_on_its_own_topic()
    {
        using var provider = Host(b => b.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddRedis().AddInMemoryRedis(), new() { [PubSubEnabled] = "false", ["Caching:InMemoryRedis:Topic"] = KnownTopicNames.RedisPubSub });
        var validator = provider.GetServices<IHostedService>().OfType<TopicSelectionValidator>().Single();

        var start = () => validator.StartAsync(TestContext.Current.CancellationToken);

        var thrown = await start.Should().ThrowAsync<OptionsValidationException>();
        thrown.Which.Failures.Should().ContainSingle().Which.Should().Contain("InMemoryRedis selects");
    }

    [Fact]
    public void InMemory_that_selects_a_disabled_transport_fails_host_start()
    {
        using var provider = Host(
            b => b.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddRedis().AddBroadcast().AddMemory(),
            new() { [PubSubEnabled] = "false", ["Caching:InMemory:BroadcastEnable"] = "true", ["Caching:InMemory:Topic"] = KnownTopicNames.RedisPubSub });
        var validator = provider.GetServices<IHostedService>().OfType<TopicSelectionValidator>().Single();

        validator.Validate().Should().ContainSingle().Which.Should().Contain("InMemory selects");
    }

    [Fact]
    public void The_selected_flavor_warns_once_at_start_and_a_flavor_nobody_selected_stays_silent_until_used()
    {
        var logs = new CapturingLoggerProvider();
        using var provider = Host(b => b.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddRedis().AddInMemoryRedis(), logs: logs);

        var factory = provider.GetRequiredService<ICacheFactory>();

        logs.Lines.Should().ContainSingle(l => l.Contains(UncappedWarning)).Which.Should().Contain("The InMemoryRedisStreams local tier");
        factory.CreateCache(RedisPubSub);
        logs.Lines.Should().Contain(l => l.Contains("The InMemoryRedisPubSub local tier"));
        factory.CreateCache(RedisStreams);
        logs.Lines.Count(l => l.Contains("The InMemoryRedisStreams local tier")).Should().Be(1);
    }

    [Fact]
    public void An_alias_that_serves_a_plain_instance_runs_its_checks_once_at_start_under_its_own_name()
    {
        var logs = new CapturingLoggerProvider();
        using var provider = Host(
            b => b.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddRedis().AddInMemoryRedis(),
            new() { ["Caching:InMemoryRedis:BroadcastEnable"] = "false" },
            logs: logs);

        provider.GetRequiredService<ICacheFactory>();

        logs.Lines.Should().ContainSingle(l => l.Contains(UncappedWarning)).Which.Should().Contain("The InMemoryRedis local tier");
    }

    [Fact]
    public void A_disabled_InMemoryRedis_with_CacheNullValues_set_does_not_fail_host_start()
    {
        using var provider = Host(
            b => b.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddRedis().AddInMemoryRedis().AddBroadcast().AddMemory(),
            new() { ["Caching:InMemoryRedis:Enabled"] = "false", ["Caching:InMemoryRedis:CacheNullValues"] = "true" });
        var validator = provider.GetServices<IHostedService>().OfType<TopicSelectionValidator>().Single();

        validator.Validate().Should().BeEmpty();
    }

    [Fact]
    public void A_host_that_never_added_InMemoryRedis_does_not_fail_on_its_settings()
    {
        using var provider = Host(
            b => b.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddRedis().AddBroadcast().AddMemory(),
            new() { ["Caching:InMemoryRedis:CacheNullValues"] = "true", ["Caching:InMemoryRedisPubSub:CacheNullValues"] = "false" });
        var validator = provider.GetServices<IHostedService>().OfType<TopicSelectionValidator>().Single();

        validator.Validate().Should().BeEmpty();
    }

    [Fact]
    public void A_policy_written_for_InMemoryRedis_masks_the_keys_of_both_flavors()
    {
        using var provider = Host(
            b => b.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddRedis().AddInMemoryRedis(),
            services: s => s.AddSingleton<IKeyMaskingPolicy>(new NamePolicy(Redis)));
        var factory = provider.GetRequiredService<ICacheFactory>();

        foreach (var flavor in new[] { RedisStreams, RedisPubSub })
        {
            var masker = MaskerOf(factory.CreateCache(flavor));
            masker.Render("secretkey", "app:secretkey", typeof(string)).Should().NotContain("secretkey", flavor);
        }
    }

    [Fact]
    public void A_policy_written_for_a_flavor_name_does_not_mask_because_masking_sees_the_base_name()
    {
        using var provider = Host(
            b => b.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddRedis().AddInMemoryRedis(),
            services: s => s.AddSingleton<IKeyMaskingPolicy>(new NamePolicy(RedisStreams)));

        MaskerOf(provider.GetRequiredService<ICacheFactory>().CreateCache(RedisStreams)).Render("secretkey", "app:secretkey", typeof(string)).Should().Contain("secretkey");
    }

    [Fact]
    public void A_distributed_cache_over_InMemoryRedis_with_no_topic_factory_fails_its_prerequisite_check()
    {
        using var provider = Host(b => b.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddMemory().AddDistributedCache(Redis));

        var resolve = () => provider.GetRequiredService<Microsoft.Extensions.Caching.Distributed.IDistributedCache>();

        resolve.Should().Throw<InvalidOperationException>().WithMessage("*requires the broadcast wiring*");
    }

    [Fact]
    public void ConfigureAll_runs_once_for_a_flavor()
    {
        using var provider = Host(
            b => b.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddRedis().AddInMemoryRedis(),
            services: s => s.ConfigureAll<InMemoryRedisCacheOptions>(o => o.SizeLimit = (o.SizeLimit ?? 0) + 1));
        var options = provider.GetRequiredService<IOptionsMonitor<InMemoryRedisCacheOptions>>();

        options.Get(RedisStreams).SizeLimit.Should().Be(options.Get(Options.DefaultName).SizeLimit);
    }

    [Fact]
    public void The_options_of_a_flavor_apply_base_configure_then_base_post_configure_then_the_flavor_then_its_post_configure()
    {
        using var provider = Host(
            b => b.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddRedis().AddInMemoryRedis(),
            new() { ["Caching:InMemoryRedisStreams:Timeout"] = "00:00:07" },
            s =>
            {
                s.PostConfigure<InMemoryRedisCacheOptions>(o => o.Timeout = TimeSpan.FromSeconds(3));
                s.PostConfigure<InMemoryRedisCacheOptions>(RedisPubSub, o => o.Timeout = TimeSpan.FromSeconds(11));
            });
        var options = provider.GetRequiredService<IOptionsMonitor<InMemoryRedisCacheOptions>>();

        options.Get(RedisStreams).Timeout.Should().Be(TimeSpan.FromSeconds(7), "the base post configure must not overwrite what the flavor set");
        options.Get(RedisPubSub).Timeout.Should().Be(TimeSpan.FromSeconds(11), "a post configure named for the flavor runs last");
        options.Get(Options.DefaultName).Timeout.Should().Be(TimeSpan.FromSeconds(3));
    }

    [Fact]
    public void A_flavor_can_narrow_the_base_BroadcastEnable_but_not_widen_it()
    {
        using var narrowed = Host(
            b => b.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddRedis().AddInMemoryRedis(),
            new() { ["Caching:InMemoryRedisPubSub:BroadcastEnable"] = "false" });
        using var widened = Host(
            b => b.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddRedis().AddInMemoryRedis(),
            new() { ["Caching:InMemoryRedis:BroadcastEnable"] = "false", ["Caching:InMemoryRedisPubSub:BroadcastEnable"] = "true" });

        narrowed.GetRequiredService<IOptionsMonitor<InMemoryRedisCacheOptions>>().Get(RedisPubSub).BroadcastEnable.Should().BeFalse();
        var widenedOptions = widened.GetRequiredService<IOptionsMonitor<InMemoryRedisCacheOptions>>().Get(RedisPubSub);
        widenedOptions.BroadcastEnable.Should().BeFalse();
        widened.GetRequiredService<ICacheFactory>().ProviderNames.Should().NotContain([RedisStreams, RedisPubSub]);
    }

    [Fact]
    public void The_Action_overloads_bind_the_flavor_sections()
    {
        using var provider = Host(
            b => b.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddRedis().AddInMemoryRedis(o => o.SizeLimit = 5).AddMemory(o => o.BroadcastEnable = true),
            new() { ["Caching:InMemoryRedisPubSub:Timeout"] = "00:00:09", ["Caching:InMemoryStreams:SizeLimit"] = "41" });

        provider.GetRequiredService<IOptionsMonitor<InMemoryRedisCacheOptions>>().Get(RedisPubSub).Timeout.Should().Be(TimeSpan.FromSeconds(9));
        provider.GetRequiredService<IOptionsMonitor<InMemoryCacheOptions>>().Get(KnownCacheProviderNames.InMemoryStreams).SizeLimit.Should().Be(41);
    }

    [Fact]
    public void A_removed_key_in_a_flavor_section_is_rejected()
    {
        var build = () => Host(
            b => b.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddRedis().AddInMemoryRedis(o => o.SizeLimit = 5),
            new() { ["Caching:InMemoryRedisPubSub:PrimaryMaxExpiration"] = "00:10:00" });

        build.Should().Throw<InvalidOperationException>().WithMessage("*Caching:InMemoryRedisPubSub*PrimaryMaxExpiration*");
    }

    [Fact]
    public void A_provider_that_replaces_a_flavor_in_the_factory_is_what_the_alias_serves()
    {
        using var provider = Host(b => b.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddRedis().AddInMemoryRedis());
        var factory = (CacheFactory)provider.GetRequiredService<ICacheFactory>();
        var replacement = Substitute.For<ICacheProvider>();
        var replacementCache = Substitute.For<ICache>();
        replacement.Name.Returns(RedisStreams);
        replacement.Enabled.Returns(true);
        replacement.CreateCache().Returns(replacementCache);

        factory.AddProvider(replacement);

        factory.CreateCache(Redis).Should().BeSameAs(replacementCache);
        factory.CreateCache(RedisStreams).Should().BeSameAs(replacementCache);
    }

    [Fact]
    public void Disposing_the_alias_twice_disposes_the_plain_instance_once_and_never_a_flavor()
    {
        var plain = Substitute.For<ICacheProvider>();
        var flavor = Substitute.For<ICacheProvider>();
        flavor.Name.Returns(RedisStreams);
        var created = 0;
        var alias = new FlavorAliasProvider(
            Redis,
            BroadcastFlavors.InMemoryRedis,
            () => true,
            () => false,
            () => null,
            Options.Create(new CacheOptions()),
            () => NullTopicFactory.Instance,
            () => [flavor],
            () =>
            {
                created++;
                return plain;
            });
        alias.CreateCache();

        alias.Dispose();
        alias.Dispose();

        created.Should().Be(1);
        plain.Received(1).Dispose();
        flavor.DidNotReceive().Dispose();
    }

    [Fact]
    public void A_custom_named_setup_for_a_flavor_applies_to_that_flavor_only()
    {
        using var provider = Host(
            b => b.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddRedis().AddInMemoryRedis(),
            services: s => s.AddSingleton<IConfigureOptions<InMemoryRedisCacheOptions>>(new NamedSetup(RedisStreams, o => o.SizeLimit = CustomSizeLimit)));
        var options = provider.GetRequiredService<IOptionsMonitor<InMemoryRedisCacheOptions>>();

        options.Get(RedisStreams).SizeLimit.Should().Be(CustomSizeLimit);
        options.Get(RedisPubSub).SizeLimit.Should().NotBe(CustomSizeLimit);
        options.Get(Options.DefaultName).SizeLimit.Should().NotBe(CustomSizeLimit);
    }

    private static KeyMasker MaskerOf(ICache cache)
    {
        var type = cache.GetType();
        while (type is not null)
        {
            if (type.GetField("_masker", BindingFlags.Instance | BindingFlags.NonPublic) is { } field)
            {
                return (KeyMasker)field.GetValue(cache)!;
            }

            type = type.BaseType;
        }

        throw new InvalidOperationException("No masker on the cache.");
    }

    private static ServiceProvider Host(Action<ICachingBuilder> configure, Dictionary<string, string?>? settings = null, Action<IServiceCollection>? services = null, ILoggerProvider? logs = null)
    {
        var all = settings ?? [];
        all["Caching:KeyNamespace"] = "app";
        var collection = new ServiceCollection();
        collection.AddLogging(b =>
        {
            if (logs is not null)
            {
                b.AddProvider(logs).SetMinimumLevel(LogLevel.Trace);
            }
        });
        services?.Invoke(collection);
        collection.AddCaching(new ConfigurationBuilder().AddInMemoryCollection(all).Build(), configure);
        return collection.BuildServiceProvider();
    }

    private sealed class NamedSetup(string target, Action<InMemoryRedisCacheOptions> configure) : IConfigureNamedOptions<InMemoryRedisCacheOptions>
    {
        public void Configure(InMemoryRedisCacheOptions options) => Configure(Options.DefaultName, options);

        public void Configure(string? name, InMemoryRedisCacheOptions options)
        {
            if (name == target)
            {
                configure(options);
            }
        }
    }

    private sealed class NamePolicy(string cacheName) : IKeyMaskingPolicy
    {
        public bool ShouldMask(in MaskingContext context) => context.CacheName == cacheName;
    }

    private sealed class CapturingLoggerProvider : ILoggerProvider
    {
        private readonly List<string> _lines = [];

        public IReadOnlyList<string> Lines
        {
            get
            {
                lock (_lines)
                {
                    return [.. _lines];
                }
            }
        }

        public ILogger CreateLogger(string categoryName) => new Capture(_lines);

        public void Dispose()
        {
        }

        private sealed class Capture(List<string> lines) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                lock (lines)
                {
                    lines.Add(formatter(state, exception));
                }
            }
        }
    }
}
