using StackExchange.Redis;

namespace UiPath.Caching.Tests.KeyMove;

internal static class RedisSignals
{
    public static async Task ReplaceConnectionAsync(IConnectionMultiplexer connection, IConnectionMultiplexer admin, IServer server)
    {
        var restored = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        void OnRestored(object? sender, ConnectionFailedEventArgs args)
        {
            if (args.ConnectionType == ConnectionType.Interactive && Equals(args.EndPoint, server.EndPoint))
            {
                restored.TrySetResult();
            }
        }

        connection.ConnectionRestored += OnRestored;
        try
        {
            var id = (long)await server.ExecuteAsync("CLIENT", "ID");
            await admin.GetServer(server.EndPoint).ExecuteAsync("CLIENT", "KILL", "ID", id);
            await restored.Task.WaitAsync(TestContext.Current.CancellationToken);
            ((long)await server.ExecuteAsync("CLIENT", "ID")).Should().NotBe(id);
        }
        finally
        {
            connection.ConnectionRestored -= OnRestored;
        }
    }
}
