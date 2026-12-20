using Microsoft.Extensions.Hosting;

namespace UiPath.Caching.Migration;

/// <summary>What the destination's restartable maintainer runs for a stack that publishes over Pub/Sub: nothing.</summary>
internal sealed class NoMaintainer : IHostedService
{
    internal static readonly NoMaintainer Instance = new();

    private NoMaintainer()
    {
    }

    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
