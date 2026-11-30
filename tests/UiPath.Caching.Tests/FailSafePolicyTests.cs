using Microsoft.Extensions.Configuration;
using UiPath.Caching.Config;

namespace UiPath.Caching.Tests;

public class FailSafePolicyTests
{
    [Fact]
    public void Fail_safe_is_off_and_unset_by_default()
    {
        var policy = new CachePolicy();

        policy.FailSafeEnabled.Should().BeNull();
        policy.FailSafeMaxStaleAge.Should().BeNull();
        policy.FailSafeCooldown.Should().BeNull();
        policy.FailSafeTimeout.Should().BeNull();
        new GeneratedValue<string>("v").SkipFailSafe.Should().BeFalse();
    }

    [Fact]
    public void Named_fail_safe_fields_win_and_unset_ones_inherit()
    {
        var defaults = new CachePolicy
        {
            FailSafeEnabled = true,
            FailSafeMaxStaleAge = TimeSpan.FromHours(2),
            FailSafeCooldown = TimeSpan.FromSeconds(10),
            FailSafeTimeout = TimeSpan.FromSeconds(1),
        };

        var merged = CachePolicyMerger.Merge(new CachePolicy { FailSafeEnabled = false, FailSafeTimeout = TimeSpan.FromSeconds(2) }, defaults);

        merged.FailSafeEnabled.Should().BeFalse();
        merged.FailSafeTimeout.Should().Be(TimeSpan.FromSeconds(2));
        merged.FailSafeMaxStaleAge.Should().Be(TimeSpan.FromHours(2));
        merged.FailSafeCooldown.Should().Be(TimeSpan.FromSeconds(10));
    }

    [Fact]
    public void The_merger_carries_every_policy_field()
    {
        // A value that skips fail-safe is written under a merged twin of its policy; a field the merger forgot would be lost there.
        var empty = new CachePolicy();
        var merged = CachePolicyMerger.Merge(new CachePolicy(), new CachePolicy
        {
            LocalExpiration = TimeSpan.FromSeconds(1), LocalExpirationDisconnected = TimeSpan.FromSeconds(1), DistributedExpiration = TimeSpan.FromSeconds(1),
            FactoryTimeout = TimeSpan.FromSeconds(1), BackgroundDistributedWrite = true, RefreshLocalOnPeerWrite = true, RefreshLocalRetryWindow = TimeSpan.FromSeconds(1),
            JitterMaxDuration = TimeSpan.FromSeconds(1), RehydrateEnabled = true, Rehydrate = new RehydrateOptions(), Lock = new LockProfile(),
            FailSafeEnabled = true, FailSafeMaxStaleAge = TimeSpan.FromSeconds(1), FailSafeCooldown = TimeSpan.FromSeconds(1), FailSafeTimeout = TimeSpan.FromSeconds(1),
            FailSafeDistributedEnabled = true, FailSafeDistributedMaxStaleAge = TimeSpan.FromSeconds(1),
            Serializer = new SerializerPolicy(),
        });

        foreach (var property in typeof(CachePolicy).GetProperties())
        {
            property.GetValue(empty).Should().BeNull($"{property.Name} starts unset");
            property.GetValue(merged).Should().NotBeNull($"the merger carries {property.Name}");
        }
    }

    [Theory]
    [InlineData(nameof(CachePolicy.FailSafeMaxStaleAge))]
    [InlineData(nameof(CachePolicy.FailSafeCooldown))]
    [InlineData(nameof(CachePolicy.FailSafeTimeout))]
    public void A_negative_fail_safe_duration_is_refused(string field)
    {
        var negative = TimeSpan.FromSeconds(-1);
        var policy = field switch
        {
            nameof(CachePolicy.FailSafeMaxStaleAge) => new CachePolicy { FailSafeMaxStaleAge = negative },
            nameof(CachePolicy.FailSafeCooldown) => new CachePolicy { FailSafeCooldown = negative },
            _ => new CachePolicy { FailSafeTimeout = negative },
        };

        var act = () => new DefaultCachePolicyFactory(new Dictionary<string, CachePolicy> { ["p"] = policy }, null);

        act.Should().Throw<OptionsValidationException>().WithMessage($"*Policies['p'].{field}*");
    }

    [Fact]
    public void FailSafeDistributedEnabled_needs_FailSafeEnabled()
    {
        var act = () => new DefaultCachePolicyFactory(new Dictionary<string, CachePolicy> { ["p"] = new() { FailSafeDistributedEnabled = true } }, null);

        act.Should().Throw<OptionsValidationException>().WithMessage("*Policies['p'].FailSafeDistributedEnabled*FailSafeEnabled*");
    }

    [Fact]
    public void A_named_policy_that_turns_fail_safe_off_may_inherit_FailSafeDistributedEnabled()
    {
        var defaults = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true };

        var factory = new DefaultCachePolicyFactory(new Dictionary<string, CachePolicy> { ["off"] = new() { FailSafeEnabled = false } }, defaults);

        FailSafeLifetimeWarning.RedisWindow(factory.Resolve("off")!).Should().Be(TimeSpan.Zero, "a policy without fail-safe keeps no window, whatever it inherits");
    }

    [Theory]
    [InlineData(null)]
    [InlineData(false)]
    public void A_named_policy_that_sets_FailSafeDistributedEnabled_needs_FailSafeEnabled_in_its_chain(bool? defaultFailSafe)
    {
        var defaults = new CachePolicy { FailSafeEnabled = defaultFailSafe };

        var act = () => new DefaultCachePolicyFactory(new Dictionary<string, CachePolicy> { ["p"] = new() { FailSafeDistributedEnabled = true } }, defaults);

        act.Should().Throw<OptionsValidationException>().WithMessage("*Policies['p'].FailSafeDistributedEnabled*FailSafeEnabled*");
    }

    [Fact]
    public void A_default_policy_with_FailSafeDistributedEnabled_needs_FailSafeEnabled()
    {
        var act = () => new DefaultCachePolicyFactory(null, new CachePolicy { FailSafeDistributedEnabled = true });

        act.Should().Throw<OptionsValidationException>().WithMessage("*DefaultCachePolicy.FailSafeDistributedEnabled*FailSafeEnabled*");
    }

    [Fact]
    public void FailSafeDistributedEnabled_needs_EntryMetadataEnabled()
    {
        var policy = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true };
        var factory = new DefaultCachePolicyFactory(new Dictionary<string, CachePolicy> { ["p"] = policy }, null);

        var refused = () => CachePolicyFactoryValidator.ValidateDistributedFailSafe(factory, entryMetadataEnabled: false);
        var accepted = () => CachePolicyFactoryValidator.ValidateDistributedFailSafe(factory, entryMetadataEnabled: true);

        refused.Should().Throw<OptionsValidationException>().WithMessage("*Policies['p'].FailSafeDistributedEnabled*EntryMetadataEnabled*");
        accepted.Should().NotThrow();
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public void FailSafeDistributedEnabled_on_the_InMemoryRedis_provider_needs_broadcast(bool providerBroadcast, bool cachingBroadcast)
    {
        var policy = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true };
        var factory = new DefaultCachePolicyFactory(new Dictionary<string, CachePolicy> { ["p"] = policy }, null);

        var refused = () => CachePolicyFactoryValidator.ValidateDistributedFailSafeBroadcast(factory, () => providerBroadcast && cachingBroadcast);
        var accepted = () => CachePolicyFactoryValidator.ValidateDistributedFailSafeBroadcast(factory, () => true);

        refused.Should().Throw<OptionsValidationException>().WithMessage("*Policies['p'].FailSafeDistributedEnabled*broadcast*");
        accepted.Should().NotThrow();
    }

    [Theory]
    [InlineData(-1000)]
    [InlineData(0)]
    public void A_FailSafeDistributedMaxStaleAge_of_zero_or_less_is_refused(int milliseconds)
    {
        var age = TimeSpan.FromMilliseconds(milliseconds);

        var named = () => new DefaultCachePolicyFactory(new Dictionary<string, CachePolicy> { ["p"] = new() { FailSafeDistributedMaxStaleAge = age } }, null);
        var byDefault = () => new DefaultCachePolicyFactory(null, new CachePolicy { FailSafeDistributedMaxStaleAge = age });

        named.Should().Throw<OptionsValidationException>().WithMessage("*Policies['p'].FailSafeDistributedMaxStaleAge must be greater than zero*");
        byDefault.Should().Throw<OptionsValidationException>().WithMessage("*DefaultCachePolicy.FailSafeDistributedMaxStaleAge must be greater than zero*");
    }

    [Fact]
    public void A_FailSafeDistributedMaxStaleAge_under_one_second_keeps_a_one_second_window()
    {
        var factory = new DefaultCachePolicyFactory(
            new Dictionary<string, CachePolicy> { ["p"] = new() { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeDistributedMaxStaleAge = TimeSpan.FromMilliseconds(1) } },
            null);

        FailSafeLifetimeWarning.RedisWindow(factory.Resolve("p")!).Should().Be(TimeSpan.FromSeconds(1));
    }

    [Fact]
    public void A_named_policy_that_turns_fail_safe_off_and_sets_FailSafeDistributedEnabled_itself_is_refused()
    {
        var defaults = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true };

        var act = () => new DefaultCachePolicyFactory(new Dictionary<string, CachePolicy> { ["p"] = new() { FailSafeEnabled = false, FailSafeDistributedEnabled = true } }, defaults);

        act.Should().Throw<OptionsValidationException>().WithMessage("*Policies['p'].FailSafeDistributedEnabled*FailSafeEnabled*");
    }

    [Fact]
    public void A_named_policy_that_turns_both_switches_off_is_accepted()
    {
        var defaults = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true };

        var act = () => new DefaultCachePolicyFactory(new Dictionary<string, CachePolicy> { ["p"] = new() { FailSafeEnabled = false, FailSafeDistributedEnabled = false } }, defaults);

        act.Should().NotThrow();
    }

    [Fact]
    public void Fail_safe_binds_from_the_policies_section()
    {
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Caching:AppShortName"] = "app",
                ["Caching:Policies:routing:FailSafeEnabled"] = "true",
                ["Caching:Policies:routing:FailSafeMaxStaleAge"] = "1.00:00:00",
                ["Caching:Policies:routing:FailSafeCooldown"] = "00:00:30",
                ["Caching:Policies:routing:FailSafeTimeout"] = "00:00:02",
            })
            .Build();

        var options = configuration.GetSection("Caching").Get<CacheOptions>()!;

        var policy = options.Policies["routing"];
        policy.FailSafeEnabled.Should().BeTrue();
        policy.FailSafeMaxStaleAge.Should().Be(TimeSpan.FromDays(1));
        policy.FailSafeCooldown.Should().Be(TimeSpan.FromSeconds(30));
        policy.FailSafeTimeout.Should().Be(TimeSpan.FromSeconds(2));
    }
}
