using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;
using UiPath.Caching.Policies;
using UiPath.Caching.Polly;

namespace UiPath.Caching.Tests.Config;

/// <summary>Which resilience a named stack runs: the application's unless the stack sets its own. Nothing connects.</summary>
public class NamedCachingResilienceTests
{
    private const string Name = "cold";
    private const string OwnSection = "CachingCold";

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void Turned_off_in_the_applications_code_is_off_in_the_stack(bool onPrimaryConnection)
    {
        using var root = Build(s => s.Configure<ResilienceOptions>(o => o.Enabled = false), onPrimaryConnection: onPrimaryConnection);

        Provider(root).Should().BeSameAs(EmptyResiliencePipelineProvider.Instance);
    }

    [Fact]
    public void The_applications_own_provider_is_the_stacks_too_and_stays_the_applications_to_dispose()
    {
        var application = new OwnProvider();
        var root = Build(s => s.AddSingleton<IResiliencePipelineProvider>(application));

        Provider(root).Should().BeSameAs(application);
        root.Dispose();

        application.Disposed.Should().BeFalse();
    }

    [Fact]
    public void The_applications_code_wins_over_the_section_both_read_and_the_stack_has_a_pipeline_of_its_own()
    {
        using var root = Build(s => s.Configure<ResilienceOptions>(o => o.RetryCount = 5), settings: new()
        {
            ["Caching:ResiliencePolicies:RetryCount"] = "2",
            ["Caching:ResiliencePolicies:DurationOfBreak"] = "0:00:33",
        });

        StackOptions(root).RetryCount.Should().Be(5);
        StackOptions(root).DurationOfBreak.Should().Be(TimeSpan.FromSeconds(33));
        var write = Provider(root).Get(ResiliencePipelineNames.Write);
        write.Should().BeOfType<DefaultResiliencePipeline>().And.NotBeSameAs(root.GetRequiredService<IResiliencePipelineProvider>().Get(ResiliencePipelineNames.Write), "a circuit belongs to one connection");
    }

    [Fact]
    public void The_stacks_own_section_wins_and_inherits_what_it_leaves_unset()
    {
        using var root = Build(
            s => s.Configure<ResilienceOptions>(o => { o.RetryCount = 5; o.RequestTimeout = TimeSpan.FromSeconds(3); }),
            sectionName: OwnSection,
            settings: new() { [$"{OwnSection}:ResiliencePolicies:RetryCount"] = "0" });

        StackOptions(root).RetryCount.Should().Be(0);
        StackOptions(root).RequestTimeout.Should().Be(TimeSpan.FromSeconds(3));
    }

    [Fact]
    public void A_stack_with_a_section_of_its_own_does_not_take_the_applications_provider()
    {
        using var root = Build(
            s => s.AddSingleton<IResiliencePipelineProvider>(new OwnProvider()),
            sectionName: OwnSection,
            settings: new() { [$"{OwnSection}:ResiliencePolicies:RetryCount"] = "0" });

        Provider(root).Should().BeOfType<DefaultResiliencePipelineProvider>();
        StackOptions(root).RetryCount.Should().Be(0);
    }

    [Fact]
    public void The_stacks_own_code_wins()
    {
        using var root = Build(
            s => s.Configure<ResilienceOptions>(o => o.Enabled = false),
            chain: b => b.Services.Configure<ResilienceOptions>(o => o.Enabled = true));

        Provider(root).Should().BeOfType<DefaultResiliencePipelineProvider>();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_provider_or_the_Polly_package_in_the_stacks_chain_wins(bool polly)
    {
        var stacks = new OwnProvider();
        using var root = Build(
            s => s.AddSingleton<IResiliencePipelineProvider>(new OwnProvider()),
            chain: b =>
            {
                if (polly)
                {
                    b.AddResilienceStrategies();
                }
                else
                {
                    b.Services.AddSingleton<IResiliencePipelineProvider>(stacks);
                }
            });

        if (polly)
        {
            Provider(root).Get(ResiliencePipelineNames.Read).Should().BeOfType<ResiliencePipelineWrapper>();
        }
        else
        {
            Provider(root).Should().BeSameAs(stacks);
        }
    }

    [Fact]
    public void Every_option_is_forwarded()
    {
        var application = new ResilienceOptions
        {
            Enabled = false,
            DurationOfBreak = TimeSpan.FromSeconds(1),
            ExceptionsAllowedBeforeBreaking = 2,
            RequestTimeout = TimeSpan.FromSeconds(3),
            RetryCount = 4,
            TelemetryEnabled = false,
            RethrowCircuitBreakerExceptions = true,
            DisruptionRequestTimeout = TimeSpan.FromSeconds(5),
        };
        var defaults = new ResilienceOptions();
        typeof(ResilienceOptions).GetProperties().Should().OnlyContain(p => !Equals(p.GetValue(application), p.GetValue(defaults)), "a new option belongs in this test and in CopyTo");
        var copy = new ResilienceOptions();

        application.CopyTo(copy);

        copy.Should().BeEquivalentTo(application);
    }

    private static IResiliencePipelineProvider Provider(IServiceProvider root) =>
        NamedCachingContainer.Of(root, Name).Provider.GetRequiredService<IResiliencePipelineProvider>();

    private static ResilienceOptions StackOptions(IServiceProvider root) =>
        NamedCachingContainer.Of(root, Name).Provider.GetRequiredService<IOptions<ResilienceOptions>>().Value;

    private static ServiceProvider Build(
        Action<IServiceCollection> application,
        Action<ICachingBuilder>? chain = null,
        string sectionName = "Caching",
        Dictionary<string, string?>? settings = null,
        bool onPrimaryConnection = false)
    {
        var values = new Dictionary<string, string?>(settings ?? [])
        {
            ["Caching:KeyNamespace"] = "app",
            ["Caching:Connections:Redis:ConnectionString"] = "primary:6379",
            [$"{OwnSection}:KeyNamespace"] = "app",
        };
        if (!onPrimaryConnection)
        {
            values[$"{sectionName}:Connections:{Name}:ConnectionString"] = "secondary:6380";
        }

        var configuration = new ConfigurationBuilder().AddInMemoryCollection(values).Build();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddCaching(configuration, b => b.AddRedisConnection().AddRedis());
        application(services);
        void Chain(ICachingBuilder b)
        {
            b.AddRedis();
            chain?.Invoke(b);
        }

        if (onPrimaryConnection)
        {
            services.AddNamedCachingOnPrimaryConnection(Name, configuration, Chain, sectionName);
        }
        else
        {
            services.AddNamedCaching(Name, configuration, Chain, sectionName);
        }

        return services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
    }

    private sealed class OwnProvider : IResiliencePipelineProvider, IDisposable
    {
        public bool Disposed { get; private set; }

        public IResiliencePipeline Get(string? name) => EmptyResiliencePipeline.Instance;

        public void Dispose() => Disposed = true;
    }
}
