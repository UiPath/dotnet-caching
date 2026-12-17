using Microsoft.Extensions.Hosting;

namespace UiPath.Caching.Migration;

/// <summary>The hosted services of the router's named stack, which the router starts and stops itself.</summary>
internal sealed record StackServices(IReadOnlyList<IHostedService> HostedServices)
{
    /// <summary>The stack's configured stream maintainer search pattern; null when it derives one.</summary>
    public string? MaintainerSearchPattern { get; init; }

    /// <summary>The entries the stack's streams keep; null without a streams transport.</summary>
    public long? StreamMaxLength { get; init; }
}
