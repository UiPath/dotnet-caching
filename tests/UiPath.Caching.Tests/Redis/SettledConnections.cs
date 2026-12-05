using StackExchange.Redis;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Tests.Redis;

// A fresh multiplexer that has left its handshake, as the connector hands one out, so a first conditional transaction cannot stall in the gap.
internal static class SettledConnections
{
    public static async Task<ConnectionMultiplexer> ConnectAsync(string configuration)
    {
        var multiplexer = await ConnectionMultiplexer.ConnectAsync(configuration);
        await ConnectionHandshake.WaitAsync(multiplexer, null, TestContext.Current.CancellationToken);
        return multiplexer;
    }
}
