using System.Net;
using System.Net.Sockets;

namespace UiPath.Caching.Tests.Fakes;

/// <summary>A TCP hop in front of Redis that can hold the replies back or cut the connections, so a command runs while its client never hears of it.</summary>
internal sealed class ReplyHoldingProxy : IAsyncDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly CancellationTokenSource _stop = new();
    private readonly Lock _gate = new();
    private readonly List<TcpClient> _open = [];
    private readonly DnsEndPoint _redis;
    private readonly Task _accepting;
    private TaskCompletionSource _flowing = Opened();

    public ReplyHoldingProxy(DnsEndPoint redis)
    {
        _redis = redis;
        _listener.Start();
        _accepting = AcceptAsync();
    }

    public int Port => ((IPEndPoint)_listener.LocalEndpoint).Port;

    /// <summary>Commands still reach Redis; their replies wait.</summary>
    public void HoldReplies() => Volatile.Write(ref _flowing, new(TaskCreationOptions.RunContinuationsAsynchronously));

    /// <summary>Drops every connection with the replies it held; a new one works.</summary>
    public void Cut()
    {
        lock (_gate)
        {
            foreach (var client in _open)
            {
                client.Dispose();
            }

            _open.Clear();
        }

        Interlocked.Exchange(ref _flowing, Opened()).TrySetResult();
    }

    public async ValueTask DisposeAsync()
    {
        await _stop.CancelAsync();
        _listener.Stop();
        Cut();
        await _accepting;
        _stop.Dispose();
    }

    private static TaskCompletionSource Opened()
    {
        var opened = new TaskCompletionSource();
        opened.SetResult();
        return opened;
    }

    private async Task AcceptAsync()
    {
        try
        {
            while (true)
            {
                var client = await _listener.AcceptTcpClientAsync(_stop.Token);
                var redis = new TcpClient();
                await redis.ConnectAsync(_redis.Host, _redis.Port, _stop.Token);
                client.NoDelay = redis.NoDelay = true;

                // Taken before a cut can close the two: it then ends their pumps, and not this loop.
                var (near, far) = (client.GetStream(), redis.GetStream());
                lock (_gate)
                {
                    _open.AddRange([client, redis]);
                }

                _ = PumpAsync(near, far, replies: false);
                _ = PumpAsync(far, near, replies: true);
            }
        }
        catch (Exception ex) when (ex is OperationCanceledException or SocketException or ObjectDisposedException
            || (ex is InvalidOperationException && _stop.IsCancellationRequested))
        {
            // Stopped. A listener stopped between two accepts refuses the next one with InvalidOperationException.
        }
    }

    private async Task PumpAsync(NetworkStream from, NetworkStream to, bool replies)
    {
        var buffer = new byte[64 * 1024];
        try
        {
            while (await from.ReadAsync(buffer, _stop.Token) is var read and > 0)
            {
                if (replies)
                {
                    await Volatile.Read(ref _flowing).Task;
                }

                await to.WriteAsync(buffer.AsMemory(0, read), _stop.Token);
            }
        }
        catch (Exception ex) when (ex is OperationCanceledException or IOException or ObjectDisposedException)
        {
            // Cut or stopped.
        }
    }
}
