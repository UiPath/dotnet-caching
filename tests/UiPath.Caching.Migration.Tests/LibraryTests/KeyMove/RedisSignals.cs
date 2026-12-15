using StackExchange.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

internal static class RedisSignals
{
    public static async Task ReplaceConnectionAsync(IConnectionMultiplexer connection, IConnectionMultiplexer admin, IServer server)
    {
        var id = (long)await server.ExecuteAsync("CLIENT", "ID");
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
            ((long)await admin.GetServer(server.EndPoint).ExecuteAsync("CLIENT", "KILL", "ID", id)).Should().Be(1);
            await restored.Task.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
            ((long)await server.ExecuteAsync("CLIENT", "ID")).Should().NotBe(id);
        }
        finally
        {
            connection.ConnectionRestored -= OnRestored;
        }
    }
}
