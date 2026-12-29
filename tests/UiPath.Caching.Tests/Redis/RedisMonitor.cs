using System.Net;
using System.Net.Sockets;
using StackExchange.Redis;

namespace UiPath.Caching.Tests.Redis;

/// <summary>A MONITOR connection of its own: the server shows each command with the name of its client, which is lua for the ones a script runs.</summary>
internal sealed class RedisMonitor : IAsyncDisposable
{
    private readonly TcpClient _tcp = new();
    private readonly List<string> _lines = [];
    private readonly TaskCompletionSource _ready = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _seen = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private Task _reading = Task.CompletedTask;
    private volatile string? _marker;

    public static async Task<RedisMonitor> StartAsync(string connectionString, CancellationToken token)
    {
        var options = ConfigurationOptions.Parse(connectionString);
        var (host, port) = options.EndPoints[0] switch
        {
            DnsEndPoint dns => (dns.Host, dns.Port),
            IPEndPoint ip => (ip.Address.ToString(), ip.Port),
            var other => throw new NotSupportedException(other.ToString()),
        };
        var monitor = new RedisMonitor();
        await monitor._tcp.ConnectAsync(host, port, token);
        var stream = monitor._tcp.GetStream();
        var expected = 1;
        var greeting = string.Empty;
        if (!string.IsNullOrEmpty(options.Password))
        {
            greeting = options.User is { Length: > 0 } user ? $"AUTH {user} {options.Password}\r\n" : $"AUTH {options.Password}\r\n";
            expected++;
        }

        await stream.WriteAsync(System.Text.Encoding.ASCII.GetBytes(greeting + "MONITOR\r\n"), token);
        monitor._reading = Task.Run(() => monitor.ReadAsync(new StreamReader(stream), expected), CancellationToken.None);
        await monitor._ready.Task.WaitAsync(TimeSpan.FromSeconds(30), token);
        return monitor;
    }

    /// <summary>Sends a command of <paramref name="db"/> that names nothing of the key and waits until the server shows it, then answers what it showed for <paramref name="key"/>.</summary>
    public async Task<List<(string Source, string Command)>> SettleAsync(IDatabase db, string key, CancellationToken token) =>
        [.. (await SettleLinesAsync(db, token)).Where(line => line.Contains(key, StringComparison.Ordinal)).Select(Parse)];

    /// <summary>The same wait, and every line the server showed so far as it wrote it.</summary>
    public async Task<List<string>> SettleLinesAsync(IDatabase db, CancellationToken token)
    {
        var marker = "settled-" + Guid.NewGuid().ToString("N");
        _marker = marker;
        await db.StringSetAsync(marker, "1", TimeSpan.FromSeconds(30), flags: CommandFlags.DemandMaster);
        await _seen.Task.WaitAsync(TimeSpan.FromSeconds(30), token);

        // The next test may need a server with no key on it.
        await db.KeyDeleteAsync(marker, CommandFlags.DemandMaster);
        lock (_lines)
        {
            return [.. _lines.Where(line => !line.Contains(marker, StringComparison.Ordinal))];
        }
    }

    public async ValueTask DisposeAsync()
    {
        _tcp.Dispose();
        try
        {
            await _reading;
        }
        catch (Exception ex) when (ex is IOException or ObjectDisposedException or SocketException)
        {
            // Expected: the connection is closed under the reader.
        }
    }

    private static (string Source, string Command) Parse(string line)
    {
        var open = line.IndexOf('[', StringComparison.Ordinal);
        var close = line.IndexOf(']', StringComparison.Ordinal);
        var source = line[(open + 1)..close].Contains("lua", StringComparison.Ordinal) ? "lua" : "client";
        var first = line.IndexOf('"', close);
        var end = line.IndexOf('"', first + 1);
        return (source, line[(first + 1)..end].ToLowerInvariant());
    }

    private async Task ReadAsync(StreamReader reader, int expected)
    {
        try
        {
            while (await reader.ReadLineAsync() is { } line)
            {
                if (expected > 0)
                {
                    if (--expected == 0)
                    {
                        _ready.TrySetResult();
                    }

                    continue;
                }

                lock (_lines)
                {
                    _lines.Add(line);
                }

                if (_marker is { } marker && line.Contains(marker, StringComparison.Ordinal))
                {
                    _seen.TrySetResult();
                }
            }
        }
        catch (Exception ex) when (ex is IOException or ObjectDisposedException or SocketException)
        {
            _ready.TrySetException(ex);
            _seen.TrySetException(ex);
        }
    }
}
