using StackExchange.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>A connection to the test server as a user that may run every command but scripts, without admin mode: the client refuses its INFO, and the server refuses its scripts.</summary>
internal sealed class NoScriptConnection : IAsyncDisposable
{
    private const string Password = "no-script";

    private readonly ConnectionMultiplexer _admin;
    private readonly IServer _server;
    private readonly string _user;

    private NoScriptConnection(ConnectionMultiplexer admin, IServer server, string user, ConnectionMultiplexer connection)
    {
        (_admin, _server, _user, Connection) = (admin, server, user, connection);
    }

    public ConnectionMultiplexer Connection { get; }

    public static async Task<NoScriptConnection> CreateAsync(string connectionString)
    {
        var admin = await ConnectionMultiplexer.ConnectAsync($"{connectionString},allowAdmin=true");
        var server = admin.GetServers().First(s => !s.IsReplica);
        var user = "no-script-" + Guid.NewGuid().ToString("N")[..8];
        await server.ExecuteAsync("ACL", "SETUSER", user, "on", ">" + Password, "~*", "&*", "+@all", "-@scripting");
        var options = ConfigurationOptions.Parse(connectionString);
        (options.User, options.Password, options.AllowAdmin) = (user, Password, false);
        return new NoScriptConnection(admin, server, user, await ConnectionMultiplexer.ConnectAsync(options));
    }

    public async ValueTask DisposeAsync()
    {
        await Connection.DisposeAsync();
        await _server.ExecuteAsync("ACL", "DELUSER", _user);
        await _admin.DisposeAsync();
    }
}
