using StackExchange.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>A connection to the test server without admin mode as a user the server restricts: the client refuses its INFO, and the server refuses the script that reads INFO instead (by default every script, or only the INFO command inside scripts).</summary>
internal sealed class NoScriptConnection : IAsyncDisposable
{
    private readonly ConnectionMultiplexer _admin;
    private readonly IServer _server;
    private readonly string _user;

    private NoScriptConnection(ConnectionMultiplexer admin, IServer server, string user, string password, ConnectionMultiplexer connection)
    {
        (_admin, _server, _user, Password, Connection) = (admin, server, user, password, connection);
    }

    public ConnectionMultiplexer Connection { get; }

    /// <summary>Gets the generated password of the restricted user.</summary>
    public string Password { get; }

    public static async Task<NoScriptConnection> CreateAsync(string connectionString, string denied = "-@scripting")
    {
        var admin = await ConnectionMultiplexer.ConnectAsync($"{connectionString},allowAdmin=true");
        var server = admin.GetServers().First(s => !s.IsReplica);
        var user = "no-script-" + Guid.NewGuid().ToString("N")[..8];
        var password = Guid.NewGuid().ToString("N");
        try
        {
            await server.ExecuteAsync("ACL", "SETUSER", user, "on", ">" + password, "~*", "&*", "+@all", denied);
            var options = ConfigurationOptions.Parse(connectionString);
            (options.User, options.Password, options.AllowAdmin) = (user, password, false);
            return new NoScriptConnection(admin, server, user, password, await ConnectionMultiplexer.ConnectAsync(options));
        }
        catch
        {
            try
            {
                await server.ExecuteAsync("ACL", "DELUSER", user);
            }
            finally
            {
                await admin.DisposeAsync();
            }

            throw;
        }
    }

    /// <summary>Makes the options connect as the restricted user without admin mode.</summary>
    public void Restrict(ConfigurationOptions options) => (options.User, options.Password, options.AllowAdmin) = (_user, Password, false);

    public async ValueTask DisposeAsync()
    {
        await Connection.DisposeAsync();
        await _server.ExecuteAsync("ACL", "DELUSER", _user);
        await _admin.DisposeAsync();
    }
}
