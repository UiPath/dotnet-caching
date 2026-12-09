using System.Net;
using System.Net.Sockets;

namespace UiPath.Caching.Migration.Tests.Support;

/// <summary>A TCP relay to a Redis server that a test cuts and restores on the same port, so a client sees the server go away and come back while the server and its data stay as they are.</summary>
internal sealed class ToggleProxy : IDisposable
{
    private readonly string _host;
    private readonly int _targetPort;
    private readonly List<TcpClient> _open = [];
    private readonly object _gate = new();
    private TcpListener _listener;

    public ToggleProxy(string target)
    {
        var colon = target.LastIndexOf(':');
        _host = target[..colon];
        _targetPort = int.Parse(target[(colon + 1)..].Split(',')[0], System.Globalization.CultureInfo.InvariantCulture);
        _listener = new TcpListener(IPAddress.Loopback, 0);
        Listen();
        Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
    }

    public int Port { get; }

    public string Endpoint => $"127.0.0.1:{Port}";

    /// <summary>Closes the port and every relayed connection.</summary>
    public void Cut()
    {
        TcpListener listener;
        TcpClient[] open;
        lock (_gate)
        {
            listener = _listener;
            open = [.. _open];
            _open.Clear();
        }

        listener.Stop();
        foreach (var client in open)
        {
            client.Dispose();
        }
    }

    /// <summary>Opens the same port again.</summary>
    public void Restore()
    {
        lock (_gate)
        {
            _listener = new TcpListener(IPAddress.Loopback, Port);
            Listen();
        }
    }

    public void Dispose() => Cut();

    private void Listen()
    {
        var listener = _listener;
        listener.Start();
        _ = Task.Run(async () =>
        {
            try
            {
                while (true)
                {
                    var client = await listener.AcceptTcpClientAsync().ConfigureAwait(false);
                    _ = Task.Run(() => RelayAsync(client));
                }
            }
            catch (Exception ex) when (ex is SocketException or ObjectDisposedException or InvalidOperationException)
            {
                // The listener was stopped by Cut.
            }
        });
    }

    private async Task RelayAsync(TcpClient client)
    {
        var upstream = new TcpClient();
        try
        {
            await upstream.ConnectAsync(_host, _targetPort).ConfigureAwait(false);
            lock (_gate)
            {
                _open.Add(client);
                _open.Add(upstream);
            }

            var inbound = client.GetStream().CopyToAsync(upstream.GetStream());
            var outbound = upstream.GetStream().CopyToAsync(client.GetStream());
            await Task.WhenAny(inbound, outbound).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is IOException or SocketException or ObjectDisposedException or InvalidOperationException)
        {
            // A cut closes both ends.
        }
        finally
        {
            client.Dispose();
            upstream.Dispose();
        }
    }
}
