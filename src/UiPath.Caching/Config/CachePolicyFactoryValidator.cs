namespace UiPath.Caching.Config;

/// <summary>
/// Validates the policies exposed by an <see cref="ICachePolicyFactory"/>. Iterates
/// <see cref="ICachePolicyFactory.Keys"/> + <see cref="ICachePolicyFactory.Resolve"/> for the
/// per-name pass and <see cref="ICachePolicyFactory.Default"/> for the default-policy pass.
/// Throws <see cref="OptionsValidationException"/> on the first invalid combination.
/// </summary>
/// <remarks>
/// Custom <c>ICachePolicyFactory</c> implementations can call <see cref="Validate"/> at the end
/// of their constructor to opt into the same per-policy validation rules that
/// <c>DefaultCachePolicyFactory</c> applies. Each cache implementation calls
/// <see cref="ValidateAgainstEffectiveDefault"/> from its own constructor to cross-validate
/// the factory's named policies against the cache's effective default lock.
/// </remarks>
public static class CachePolicyFactoryValidator
{
    /// <summary>The rule for <see cref="CachePolicy.FailSafeDistributedReadTimeout"/> without <see cref="CachePolicy.FailSafeTimeout"/>, after the field name.</summary>
    internal const string ReadTimeoutNeedsGeneratorTimeout =
        "needs FailSafeTimeout: past the read timeout the generator runs, and without FailSafeTimeout nothing bounds it, so the read timeout saves no time.";

    /// <summary>
    /// Per-policy validation. Validates the factory's default policy (when set) and every named
    /// policy returned by <see cref="ICachePolicyFactory.Resolve"/>.
    /// </summary>
    /// <param name="factory">The factory to validate. Must be functionally complete (Keys / Resolve / Default already return the final values).</param>
    /// <param name="distributedLockPollInterval">Used to cross-check <c>DistributedLockTimeout</c> against the cache-wide poll interval.</param>
    public static void Validate(
        ICachePolicyFactory factory,
        TimeSpan distributedLockPollInterval) =>
        ValidatePolicies(factory, distributedLockPollInterval, configured: null);

    /// <summary>
    /// Validates the full effective default policy of a cache instance (provider-specific defaults
    /// merged with the user-configured default), then cross-validates each named policy's lock
    /// merged against that effective default lock. Called from each cache implementation's ctor.
    /// </summary>
    public static void ValidateAgainstEffectiveDefault(
        ICachePolicyFactory factory,
        TimeSpan distributedLockPollInterval,
        CachePolicy effectiveDefault)
    {
        ArgumentNullException.ThrowIfNull(factory);
        ArgumentNullException.ThrowIfNull(effectiveDefault);

        ValidatePolicy("EffectiveDefaultCachePolicy", effectiveDefault, distributedLockPollInterval);

        if (effectiveDefault.Lock is not { } effectiveDefaultLock)
        {
            return;
        }
        foreach (var name in factory.Keys)
        {
            if (factory.Resolve(name) is not { Lock: { } namedLock })
            {
                continue;
            }
            var mergedLock = CachePolicyMerger.MergeLock(namedLock, effectiveDefaultLock)!;
            var lockScope = $"Policies['{name}'].Lock: ";
            Throw(LockSettingsValidator.Validate(lockScope, mergedLock.LocalSingleFlightEnabled, mergedLock.DistributedLockEnabled, mergedLock.LocalSingleFlightTimeout, mergedLock.DistributedLockTimeout, mergedLock.DistributedLockExpiry));
            Throw(LockSettingsValidator.ValidateCross(lockScope, distributedLockPollInterval, mergedLock.DistributedLockTimeout));
        }
    }

    /// <summary>Per-policy validation that knows which fail-safe switches the named policies set themselves.</summary>
    /// <param name="factory">The factory to validate.</param>
    /// <param name="distributedLockPollInterval">Used to cross-check <c>DistributedLockTimeout</c> against the cache-wide poll interval.</param>
    /// <param name="configured">A named policy as configured, before the default is merged in; <c>null</c> when the factory cannot tell.</param>
    internal static void ValidatePolicies(ICachePolicyFactory factory, TimeSpan distributedLockPollInterval, Func<string, CachePolicy?>? configured)
    {
        ArgumentNullException.ThrowIfNull(factory);

        if (factory.Default is { } defaultPolicy)
        {
            ValidatePolicy("DefaultCachePolicy", defaultPolicy, distributedLockPollInterval);
        }

        // A named policy that turns fail-safe off and leaves a fail-safe switch unset may inherit it: the switch then does nothing, and the default was checked above.
        var defaultDistributed = factory.Default?.FailSafeDistributedEnabled == true;
        var defaultStaleReads = factory.Default?.FailSafeAllowStaleReads == true;
        foreach (var name in factory.Keys)
        {
            if (factory.Resolve(name) is { } merged)
            {
                var own = configured?.Invoke(name);
                var inherits = new InheritedFailSafeSwitches(
                    defaultDistributed && own?.FailSafeDistributedEnabled is null,
                    defaultStaleReads && own?.FailSafeAllowStaleReads is null);
                ValidatePolicy($"Policies['{name}']", merged, distributedLockPollInterval, inherits);
            }
        }
    }

    /// <summary>Requires peer events for layered policies that adopt a Redis copy, so a removal on another node clears it; <paramref name="broadcastEnabled"/> runs only when a policy asks for one.</summary>
    internal static void ValidateDistributedFailSafeBroadcast(ICachePolicyFactory factory, Func<bool> broadcastEnabled)
    {
        ValidateStaleReadsWithRedis(factory);
        if (factory.Default?.FailSafeDistributedEnabled == true && !broadcastEnabled())
        {
            Throw(ValidateOptionsResult.Fail($"DefaultCachePolicy.{nameof(CachePolicy.FailSafeDistributedEnabled)} needs broadcast on the InMemoryRedis provider."));
        }

        foreach (var name in factory.Keys)
        {
            if (factory.Resolve(name)?.FailSafeDistributedEnabled == true && !broadcastEnabled())
            {
                Throw(ValidateOptionsResult.Fail($"Policies['{name}'].{nameof(CachePolicy.FailSafeDistributedEnabled)} needs broadcast on the InMemoryRedis provider."));
            }
        }
    }

    /// <summary>Refuses a default or named policy with <see cref="CachePolicy.FailSafeDistributedEnabled"/> on a Redis tier without entry metadata, which cannot write the window.</summary>
    internal static void ValidateDistributedFailSafe(ICachePolicyFactory factory, bool entryMetadataEnabled)
    {
        ValidateStaleReadsWithRedis(factory);
        if (entryMetadataEnabled)
        {
            return;
        }

        if (factory.Default?.FailSafeDistributedEnabled == true)
        {
            Throw(DistributedNeedsMetadata("DefaultCachePolicy"));
        }

        foreach (var name in factory.Keys)
        {
            if (factory.Resolve(name)?.FailSafeDistributedEnabled == true)
            {
                Throw(DistributedNeedsMetadata($"Policies['{name}']"));
            }
        }
    }

    private static void ValidateStaleReadsWithRedis(ICachePolicyFactory factory)
    {
        // A policy with fail-safe off serves no stale value; the per-policy pass refuses it when it sets the option itself.
        if (StaleReadsWithoutDistributed(factory.Default))
        {
            Throw(StaleReadsNeedDistributedFailSafe("DefaultCachePolicy"));
        }

        foreach (var name in factory.Keys.Where(name => StaleReadsWithoutDistributed(factory.Resolve(name))))
        {
            Throw(StaleReadsNeedDistributedFailSafe($"Policies['{name}']"));
        }
    }

    private static bool StaleReadsWithoutDistributed(CachePolicy? policy) =>
        policy is { FailSafeEnabled: true, FailSafeAllowStaleReads: true, FailSafeDistributedEnabled: not true };

    private static void ValidatePolicy(string scope, CachePolicy policy, TimeSpan pollInterval, InheritedFailSafeSwitches inherits = default)
    {
        if (policy.LocalExpiration is { } local
            && policy.LocalExpirationDisconnected is { } localDisconnected
            && localDisconnected > local)
        {
            Throw(ValidateOptionsResult.Fail($"{scope}.LocalExpirationDisconnected ({localDisconnected}) must be less than or equal to {scope}.LocalExpiration ({local})."));
        }
        if (policy.Lock is { } lockProfile)
        {
            var lockScope = $"{scope}.Lock: ";
            Throw(LockSettingsValidator.Validate(lockScope, lockProfile.LocalSingleFlightEnabled, lockProfile.DistributedLockEnabled, lockProfile.LocalSingleFlightTimeout, lockProfile.DistributedLockTimeout, lockProfile.DistributedLockExpiry));
            Throw(LockSettingsValidator.ValidateCross(lockScope, pollInterval, lockProfile.DistributedLockTimeout));
        }
        if (policy.JitterMaxDuration is { } jitter && jitter < TimeSpan.Zero)
        {
            Throw(ValidateOptionsResult.Fail($"{scope}.JitterMaxDuration must be greater than or equal to zero. Actual: {jitter}."));
        }
        if (policy.RefreshLocalRetryWindow is { } retryWindow && retryWindow < TimeSpan.Zero)
        {
            Throw(ValidateOptionsResult.Fail($"{scope}.RefreshLocalRetryWindow must be greater than or equal to zero. Actual: {retryWindow}."));
        }
        if (policy.Rehydrate is { } rehydrate)
        {
            ValidateRehydrate($"{scope}.Rehydrate: ", rehydrate);
        }
        ValidateNonNegative(scope, nameof(CachePolicy.LocalExpirationOnRead), policy.LocalExpirationOnRead);
        ValidateNonNegative(scope, nameof(CachePolicy.LocalJitterMaxDuration), policy.LocalJitterMaxDuration);
        ValidateNonNegative(scope, nameof(CachePolicy.FailSafeMaxStaleAge), policy.FailSafeMaxStaleAge);
        ValidateNonNegative(scope, nameof(CachePolicy.FailSafeCooldown), policy.FailSafeCooldown);
        ValidateNonNegative(scope, nameof(CachePolicy.FailSafeTimeout), policy.FailSafeTimeout);
        ValidateNonNegative(scope, nameof(CachePolicy.FailSafeDistributedReadTimeout), policy.FailSafeDistributedReadTimeout);
        if (policy.FailSafeDistributedMaxStaleAge is { } distributedAge && distributedAge <= TimeSpan.Zero)
        {
            Throw(ValidateOptionsResult.Fail($"{scope}.{nameof(CachePolicy.FailSafeDistributedMaxStaleAge)} must be greater than zero. Actual: {distributedAge}."));
        }
        ValidateFailSafeSwitches(scope, policy, inherits);
    }

    private static void ValidateFailSafeSwitches(string scope, CachePolicy policy, InheritedFailSafeSwitches inherits)
    {
        if (policy is { FailSafeDistributedReadTimeout.Ticks: > 0 } && policy.FailSafeTimeout is not { Ticks: > 0 })
        {
            Throw(ValidateOptionsResult.Fail($"{scope}.{nameof(CachePolicy.FailSafeDistributedReadTimeout)} {ReadTimeoutNeedsGeneratorTimeout}"));
        }

        if (policy is { FailSafeAllowStaleReads: true, FailSafeEnabled: not true } && !inherits.StaleReads)
        {
            Throw(ValidateOptionsResult.Fail($"{scope}.{nameof(CachePolicy.FailSafeAllowStaleReads)} needs {nameof(CachePolicy.FailSafeEnabled)}."));
        }

        if (policy.FailSafeDistributedEnabled == true && policy.FailSafeEnabled != true && !inherits.Distributed)
        {
            Throw(ValidateOptionsResult.Fail($"{scope}.{nameof(CachePolicy.FailSafeDistributedEnabled)} needs {nameof(CachePolicy.FailSafeEnabled)}."));
        }

        // Checked on the merged chain, as the window is: an unset distributed age takes this one, which the window would round up to 1 second.
        if (policy is { FailSafeEnabled: true, FailSafeDistributedEnabled: true, FailSafeDistributedMaxStaleAge: null, FailSafeMaxStaleAge: { } staleAge } && staleAge <= TimeSpan.Zero)
        {
            Throw(ValidateOptionsResult.Fail($"{scope}.{nameof(CachePolicy.FailSafeMaxStaleAge)} must be greater than zero while {nameof(CachePolicy.FailSafeDistributedEnabled)} is on and {nameof(CachePolicy.FailSafeDistributedMaxStaleAge)} is unset, since it sets the stale window in Redis. Actual: {staleAge}."));
        }
    }

    private static void ValidateNonNegative(string scope, string field, TimeSpan? value)
    {
        if (value is { } duration && duration < TimeSpan.Zero)
        {
            Throw(ValidateOptionsResult.Fail($"{scope}.{field} must be greater than or equal to zero. Actual: {duration}."));
        }
    }

    private static void ValidateRehydrate(string scope, RehydrateOptions opts)
    {
        if (opts.Threshold <= 0 || opts.Threshold > 1)
        {
            Throw(ValidateOptionsResult.Fail($"{scope}Threshold must be in (0, 1]. Actual: {opts.Threshold}."));
        }
        if (opts.TimeoutFraction <= 0 || opts.TimeoutFraction > 1)
        {
            Throw(ValidateOptionsResult.Fail($"{scope}TimeoutFraction must be in (0, 1]. Actual: {opts.TimeoutFraction}."));
        }
        if (opts.BaseCooldown <= TimeSpan.Zero)
        {
            Throw(ValidateOptionsResult.Fail($"{scope}BaseCooldown must be greater than zero. Actual: {opts.BaseCooldown}."));
        }
        if (opts.MaxCooldown <= TimeSpan.Zero)
        {
            Throw(ValidateOptionsResult.Fail($"{scope}MaxCooldown must be greater than zero. Actual: {opts.MaxCooldown}."));
        }
        if (opts.MaxCooldown < opts.BaseCooldown)
        {
            Throw(ValidateOptionsResult.Fail($"{scope}MaxCooldown ({opts.MaxCooldown}) must be greater than or equal to BaseCooldown ({opts.BaseCooldown})."));
        }
    }

    private static void Throw(ValidateOptionsResult result)
    {
        if (result.Failed)
        {
            throw new OptionsValidationException(nameof(CacheOptions), typeof(CacheOptions), result.Failures);
        }
    }

    private static ValidateOptionsResult StaleReadsNeedDistributedFailSafe(string scope) =>
        ValidateOptionsResult.Fail($"{scope}.{nameof(CachePolicy.FailSafeAllowStaleReads)} needs {nameof(CachePolicy.FailSafeDistributedEnabled)} on a provider with a Redis tier.");

    private static ValidateOptionsResult DistributedNeedsMetadata(string scope) =>
        ValidateOptionsResult.Fail($"{scope}.{nameof(CachePolicy.FailSafeDistributedEnabled)} needs RedisCacheOptions.EntryMetadataEnabled.");

    /// <summary>The fail-safe switches a named policy takes from the default without setting them itself.</summary>
    private readonly record struct InheritedFailSafeSwitches(bool Distributed, bool StaleReads);
}
