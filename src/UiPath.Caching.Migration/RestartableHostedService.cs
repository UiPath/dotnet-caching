using Microsoft.Extensions.Hosting;

namespace UiPath.Caching.Migration;

/// <summary>Builds the service anew at every start, for one that cannot start again after a stop.</summary>
internal sealed class RestartableHostedService(Func<CancellationToken, Task<IHostedService>> create) : IHostedService
{
    private readonly Lock _gate = new();
    private IHostedService? _current;

    /// <summary>The service of the running start; null before the first and after a stop.</summary>
    internal IHostedService? Current
    {
        get
        {
            lock (_gate)
            {
                return _current;
            }
        }
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        var service = await create(cancellationToken).ConfigureAwait(false);
        lock (_gate)
        {
            _current = service;
        }

        try
        {
            await service.StartAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            await StopAsync(CancellationToken.None).ConfigureAwait(false);
            throw;
        }
    }

    public Task StopAsync(CancellationToken cancellationToken)
    {
        IHostedService? service;
        lock (_gate)
        {
            service = _current;
            _current = null;
        }

        return service is null ? Task.CompletedTask : service.StopAsync(cancellationToken);
    }
}
