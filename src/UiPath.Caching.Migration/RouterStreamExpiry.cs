using Microsoft.Extensions.Hosting;

namespace UiPath.Caching.Migration;

/// <summary>Keeps an expiry on the router's own streams while the library runs, so that they go away once no router does.</summary>
internal sealed partial class RouterStreamExpiry(IRedisConnector connector, Func<IEnumerable<RedisKey>> streams, Func<bool> writesStreams, TimeProvider time, ILogger logger) : BackgroundService
{
    private static readonly TimeSpan Lifetime = TimeSpan.FromDays(30);
    private static readonly TimeSpan RenewInterval = TimeSpan.FromMinutes(30);

    // The start token bounds the start alone: linked to the loop, its later cancellation would end the renewal.
    public override Task StartAsync(CancellationToken cancellationToken) =>
        writesStreams() ? base.StartAsync(CancellationToken.None) : Task.CompletedTask;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(RenewInterval, time);
        do
        {
            await RenewAsync(stoppingToken).ConfigureAwait(false);
        }
        while (await timer.WaitForNextTickAsync(stoppingToken).ConfigureAwait(false));
    }

    // The name can hold another writer's key, which must not be given an expiry. No script: some servers deny them.
    private static async Task ExpireAsync(IDatabase database, RedisKey stream)
    {
        if (await database.KeyTypeAsync(stream, CommandFlags.DemandMaster).ConfigureAwait(false) == RedisType.Stream)
        {
            await database.KeyExpireAsync(stream, Lifetime, CommandFlags.DemandMaster).ConfigureAwait(false);
        }
    }

    private async Task RenewAsync(CancellationToken cancellationToken)
    {
        try
        {
            await connector.ConnectAsync(cancellationToken).ConfigureAwait(false);
            var database = connector.Database;
            await Task.WhenAll(streams().Select(stream => ExpireAsync(database, stream))).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && !cancellationToken.IsCancellationRequested)
        {
            LogRenewalFailed(ex);
        }
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "The expiry of the router's streams could not be renewed; the next pass tries again.")]
    private partial void LogRenewalFailed(Exception exception);
}
