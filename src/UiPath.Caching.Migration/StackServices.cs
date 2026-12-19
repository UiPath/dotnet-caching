using Microsoft.Extensions.Hosting;

namespace UiPath.Caching.Migration;

/// <summary>The hosted services of the router's named stack, which the router starts and stops itself.</summary>
internal sealed record StackServices(IReadOnlyList<IHostedService> HostedServices)
{
    /// <summary>The stack's configured stream maintainer search pattern; null when it derives one.</summary>
    public string? MaintainerSearchPattern { get; init; }

    /// <summary>The entries the stack's stream options keep, whether or not its streams are on; null when the stack registers no stream options or they never trim.</summary>
    public long? StreamMaxLength { get; init; }

    /// <summary>Whether the stack's own caches clear their local tier on a gap; null when it was not asked, which is the case without a named destination.</summary>
    public bool? ClearsOnGap { get; init; }
}
