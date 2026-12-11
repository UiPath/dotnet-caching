namespace UiPath.Caching;

/// <summary>Resolves the <see cref="CachePolicy"/> for a named cache instance; the default implementation is an O(1) lookup over pre-merged named policies and can be replaced through DI.</summary>
/// <remarks>Implementations must be fast (single-digit microseconds) and must not throw; both members return null when no policy is configured.</remarks>
public interface ICachePolicyFactory
{

    /// <summary>The user-configured default policy, or null when none is configured (each cache then builds its own default from its provider options).</summary>
    CachePolicy? Default { get; }

    /// <summary>Names of all registered policies; a custom factory that cannot enumerate may return an empty sequence and opt out of validation.</summary>
    IEnumerable<string> Keys { get; }
    /// <summary>Resolves the named cache policy, or null when none is registered for <paramref name="policyName"/>.</summary>
    CachePolicy? Resolve(string policyName);
}
