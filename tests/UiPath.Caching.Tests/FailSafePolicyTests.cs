using Microsoft.Extensions.Configuration;
using UiPath.Caching.Config;

namespace UiPath.Caching.Tests;

public class FailSafePolicyTests
{
    public enum ZeroWindowAge
    {
        OnTheDefault,
        OnANamedPolicy,
        NamedInheritsTheSwitch,
        NamedInheritsTheAge,
    }

    public enum KeptWindowAge
    {
        DistributedAgeSet,
        DistributedAgeInherited,
        DistributedSwitchOff,
        FailSafeOff,
    }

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
    public void Stale_reads_are_off_and_unset_by_default()
    {
        var policy = new CachePolicy { FailSafeEnabled = true };

        policy.FailSafeAllowStaleReads.Should().BeNull();
        StaleRead.Wanted(policy).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void FailSafeAllowStaleReads_without_FailSafeEnabled_is_refused(bool isDefault)
    {
        var policy = new CachePolicy { FailSafeAllowStaleReads = true };
        var act = () => PolicyFactory(policy, isDefault);
        var scope = isDefault ? "DefaultCachePolicy" : "Policies['p']";

        act.Should().Throw<OptionsValidationException>().WithMessage($"*{scope}.FailSafeAllowStaleReads*FailSafeEnabled*");
    }

    [Theory]
    [InlineData(KnownCacheProviderNames.InMemoryRedis, true)]
    [InlineData(KnownCacheProviderNames.InMemoryRedis, false)]
    [InlineData(KnownCacheProviderNames.Redis, true)]
    [InlineData(KnownCacheProviderNames.Redis, false)]
    public void FailSafeAllowStaleReads_on_a_provider_with_a_Redis_tier_needs_FailSafeDistributedEnabled(string provider, bool isDefault)
    {
        var factory = PolicyFactory(new CachePolicy { FailSafeEnabled = true, FailSafeAllowStaleReads = true }, isDefault);
        var scope = isDefault ? "DefaultCachePolicy" : "Policies['p']";

        var act = () =>
        {
            if (provider == KnownCacheProviderNames.InMemoryRedis)
            {
                CachePolicyFactoryValidator.ValidateDistributedFailSafeBroadcast(factory, broadcastEnabled: () => true);
            }
            else
            {
                CachePolicyFactoryValidator.ValidateDistributedFailSafe(factory, entryMetadataEnabled: true);
            }
        };

        act.Should().Throw<OptionsValidationException>().WithMessage($"*{scope}.FailSafeAllowStaleReads*FailSafeDistributedEnabled*");
    }

    [Fact]
    public void FailSafeAllowStaleReads_on_the_InMemory_provider_needs_no_Redis_option()
    {
        var policy = new CachePolicy { FailSafeEnabled = true, FailSafeAllowStaleReads = true };

        var factory = PolicyFactory(policy, isDefault: true);

        StaleRead.Wanted(factory.Default!).Should().BeTrue();
        factory.Default!.FailSafeDistributedEnabled.Should().BeNull();
    }

    [Fact]
    public void Stale_reads_bind_from_the_policies_section()
    {
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Caching:Policies:routing:FailSafeEnabled"] = "true",
                ["Caching:Policies:routing:FailSafeAllowStaleReads"] = "true",
            })
            .Build();

        var policy = configuration.GetSection("Caching").Get<CacheOptions>()!.Policies["routing"];

        policy.FailSafeAllowStaleReads.Should().BeTrue();
        StaleRead.Wanted(policy).Should().BeTrue();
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
            LocalExpirationOnRead = TimeSpan.FromSeconds(1), LocalJitterMaxDuration = TimeSpan.FromSeconds(1),
            FactoryTimeout = TimeSpan.FromSeconds(1), BackgroundDistributedWrite = true, ProbeEntryMisses = true, RefreshLocalOnPeerWrite = true, RefreshLocalRetryWindow = TimeSpan.FromSeconds(1),
            JitterMaxDuration = TimeSpan.FromSeconds(1), RehydrateEnabled = true, Rehydrate = new RehydrateOptions(), Lock = new LockProfile(),
            FailSafeEnabled = true, FailSafeMaxStaleAge = TimeSpan.FromSeconds(1), FailSafeCooldown = TimeSpan.FromSeconds(1), FailSafeTimeout = TimeSpan.FromSeconds(1),
            FailSafeDistributedReadTimeout = TimeSpan.FromSeconds(1), FailSafeDistributedEnabled = true, FailSafeDistributedMaxStaleAge = TimeSpan.FromSeconds(1),
            FailSafeAllowStaleReads = true, Serializer = new SerializerPolicy(),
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
    [InlineData(nameof(CachePolicy.FailSafeDistributedReadTimeout))]
    public void A_negative_fail_safe_duration_is_refused(string field)
    {
        var negative = TimeSpan.FromSeconds(-1);
        var policy = field switch
        {
            nameof(CachePolicy.FailSafeMaxStaleAge) => new CachePolicy { FailSafeMaxStaleAge = negative },
            nameof(CachePolicy.FailSafeCooldown) => new CachePolicy { FailSafeCooldown = negative },
            nameof(CachePolicy.FailSafeDistributedReadTimeout) => new CachePolicy { FailSafeDistributedReadTimeout = negative },
            _ => new CachePolicy { FailSafeTimeout = negative },
        };

        var act = () => new DefaultCachePolicyFactory(new Dictionary<string, CachePolicy> { ["p"] = policy }, null);

        act.Should().Throw<OptionsValidationException>().WithMessage($"*Policies['p'].{field}*");
    }

    [Fact]
    public void FailSafeDistributedReadTimeout_needs_FailSafeTimeout()
    {
        var policy = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedReadTimeout = TimeSpan.FromMilliseconds(500) };

        var act = () => new DefaultCachePolicyFactory(new Dictionary<string, CachePolicy> { ["p"] = policy }, null);

        act.Should().Throw<OptionsValidationException>().WithMessage("*Policies['p'].FailSafeDistributedReadTimeout needs FailSafeTimeout*");
    }

    [Fact]
    public void FailSafeDistributedReadTimeout_takes_FailSafeTimeout_from_the_default_policy()
    {
        var defaults = new CachePolicy { FailSafeEnabled = true, FailSafeTimeout = TimeSpan.FromSeconds(2) };

        var act = () => new DefaultCachePolicyFactory(new Dictionary<string, CachePolicy> { ["p"] = new() { FailSafeDistributedReadTimeout = TimeSpan.FromMilliseconds(500) } }, defaults);

        act.Should().NotThrow();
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
    public void A_named_policy_that_turns_fail_safe_off_may_inherit_FailSafeAllowStaleReads(bool? distributed)
    {
        var defaults = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeAllowStaleReads = true };

        var factory = new DefaultCachePolicyFactory(new Dictionary<string, CachePolicy> { ["off"] = new() { FailSafeEnabled = false, FailSafeDistributedEnabled = distributed } }, defaults);

        factory.Resolve("off")!.FailSafeAllowStaleReads.Should().BeTrue();
        StaleRead.Wanted(factory.Resolve("off")!).Should().BeFalse("a policy without fail-safe serves no stale value, whatever it inherits");
        FluentActions.Invoking(() => CachePolicyFactoryValidator.ValidateDistributedFailSafe(factory, entryMetadataEnabled: true)).Should().NotThrow();
        FluentActions.Invoking(() => CachePolicyFactoryValidator.ValidateDistributedFailSafeBroadcast(factory, () => true)).Should().NotThrow();
    }

    [Theory]
    [InlineData(ZeroWindowAge.OnTheDefault)]
    [InlineData(ZeroWindowAge.OnANamedPolicy)]
    [InlineData(ZeroWindowAge.NamedInheritsTheSwitch)]
    [InlineData(ZeroWindowAge.NamedInheritsTheAge)]
    public void A_zero_FailSafeMaxStaleAge_that_would_set_the_Redis_window_is_refused(ZeroWindowAge shape)
    {
        var zero = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeMaxStaleAge = TimeSpan.Zero };
        var (defaults, named) = shape switch
        {
            ZeroWindowAge.OnTheDefault => (zero, null),
            ZeroWindowAge.OnANamedPolicy => (null, zero),
            ZeroWindowAge.NamedInheritsTheSwitch => (new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true }, new CachePolicy { FailSafeMaxStaleAge = TimeSpan.Zero }),
            _ => (new CachePolicy { FailSafeEnabled = true, FailSafeMaxStaleAge = TimeSpan.Zero }, new CachePolicy { FailSafeDistributedEnabled = true }),
        };
        var scope = shape == ZeroWindowAge.OnTheDefault ? "DefaultCachePolicy" : "Policies['p']";
        var policies = named is null ? null : new Dictionary<string, CachePolicy> { ["p"] = named };

        var act = () => new DefaultCachePolicyFactory(policies, defaults);

        act.Should().Throw<OptionsValidationException>().WithMessage($"*{scope}.FailSafeMaxStaleAge*FailSafeDistributedMaxStaleAge*");
    }

    [Theory]
    [InlineData(KeptWindowAge.DistributedAgeSet)]
    [InlineData(KeptWindowAge.DistributedAgeInherited)]
    [InlineData(KeptWindowAge.DistributedSwitchOff)]
    [InlineData(KeptWindowAge.FailSafeOff)]
    public void A_zero_FailSafeMaxStaleAge_that_sets_no_Redis_window_is_accepted(KeptWindowAge shape)
    {
        var (defaults, named) = shape switch
        {
            KeptWindowAge.DistributedAgeSet => (null, new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeMaxStaleAge = TimeSpan.Zero, FailSafeDistributedMaxStaleAge = TimeSpan.FromMinutes(1) }),
            KeptWindowAge.DistributedAgeInherited => (new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeDistributedMaxStaleAge = TimeSpan.FromMinutes(1) }, new CachePolicy { FailSafeMaxStaleAge = TimeSpan.Zero }),
            KeptWindowAge.DistributedSwitchOff => (new CachePolicy { FailSafeEnabled = true, FailSafeMaxStaleAge = TimeSpan.Zero }, new CachePolicy { FailSafeDistributedEnabled = false }),
            _ => (new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true }, new CachePolicy { FailSafeEnabled = false, FailSafeMaxStaleAge = TimeSpan.Zero }),
        };

        var act = () => new DefaultCachePolicyFactory(new Dictionary<string, CachePolicy> { ["p"] = named }, defaults);

        act.Should().NotThrow();
    }

    [Fact]
    public void A_named_policy_that_turns_fail_safe_off_and_sets_FailSafeAllowStaleReads_is_refused()
    {
        var defaults = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeAllowStaleReads = true };

        var act = () => new DefaultCachePolicyFactory(new Dictionary<string, CachePolicy> { ["off"] = new() { FailSafeEnabled = false, FailSafeAllowStaleReads = true } }, defaults);

        act.Should().Throw<OptionsValidationException>().WithMessage("*Policies['off'].FailSafeAllowStaleReads*FailSafeEnabled*");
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
                ["Caching:KeyNamespace"] = "app",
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

    private static DefaultCachePolicyFactory PolicyFactory(CachePolicy policy, bool isDefault) =>
        isDefault ? new(null, policy) : new(new Dictionary<string, CachePolicy> { ["p"] = policy }, null);
}
