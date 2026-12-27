using System.Net;
using StackExchange.Redis;

namespace UiPath.Caching.Tests.Fakes;

/// <summary>A connector whose every command fails or hangs in its connect, counting the attempts; the topics, which skip the connect, meet the same failure on the database.</summary>
internal sealed class DownRedisConnector(Func<CancellationToken, ValueTask> connect, CommandStatus status = CommandStatus.Sent) : IRedisConnector
{
    private int _attempts;

    public event EventHandler? OnConnectionFailed { add => _ = value; remove => _ = value; }

    public event EventHandler? OnConnectionRestored { add => _ = value; remove => _ = value; }

    public event EventHandler? OnReconnected { add => _ = value; remove => _ = value; }

    public int Attempts => Volatile.Read(ref _attempts);

    public bool IsConnected => true;

    public Version Version { get; } = new(7, 0);

    public IDatabase Database
    {
        get
        {
            Interlocked.Increment(ref _attempts);
            throw Unanswered(status);
        }
    }

    public ISubscriber Subscriber { get; } = Substitute.For<ISubscriber>();

    /// <summary>The client reports each command as timed out.</summary>
    public static DownRedisConnector TimingOut() => new(static _ => ValueTask.FromException(Unanswered(CommandStatus.Sent)));

    /// <summary>The client reports each command as timed out before it was sent, so a write may be repeated too.</summary>
    public static DownRedisConnector NeverSending() => new(static _ => ValueTask.FromException(Unanswered(CommandStatus.WaitingToBeSent)), CommandStatus.WaitingToBeSent);

    /// <summary>No command ever ends.</summary>
    public static DownRedisConnector Hanging() => new(static _ => new ValueTask(new TaskCompletionSource().Task));

    public ValueTask ConnectAsync(CancellationToken cancellationToken = default)
    {
        Interlocked.Increment(ref _attempts);
        return connect(cancellationToken);
    }

    public void ForceReconnect()
    {
        // There is no connection to replace.
    }

    public EndPoint[] GetEndPoints(bool configuredOnly = false) => [];

    public void Dispose()
    {
        // Nothing is held.
    }

    private static RedisTimeoutException Unanswered(CommandStatus status) => new(CommandFlags.None, "client timeout", status);
}
