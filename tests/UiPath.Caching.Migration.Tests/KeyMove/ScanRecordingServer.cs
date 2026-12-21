using System.Net;
using System.Reflection;
using StackExchange.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>A server that records the cursor of every SCAN sent to it, can pose as another endpoint, and can fail its scans.</summary>
public class ScanRecordingServer : DispatchProxy
{
    private readonly Lock _gate = new();
    private readonly List<string> _cursors = [];
    private IServer _inner = default!;
    private EndPoint? _pose;
    private bool _disconnected;

    public bool Fail { get; set; }

    /// <summary>How INFO answers: as the server does, with an error, with no run id, or refused by an ACL.</summary>
    public InfoFault Info { get; set; }

    /// <summary>When set, INFO names this run id instead of the server's own.</summary>
    public string? RunId { get; set; }

    public Exception? ScanFailure { get; set; }

    public bool DisconnectOnFailure { get; set; }

    /// <summary>Runs as every INFO arrives, before it is answered.</summary>
    public Action? OnInfo { get; set; }

    public Func<string, RedisResult>? ScanReply { get; set; }

    public int FailAfter { get; set; } = int.MaxValue;

    public Func<IReadOnlyList<object>, RedisResult>? Reply { get; set; }

    public IReadOnlyList<string> Cursors
    {
        get
        {
            lock (_gate)
            {
                return [.. _cursors];
            }
        }
    }

    public static IServer Over(IServer inner, out ScanRecordingServer recorder, EndPoint? poseAs = null)
    {
        var proxy = Create<IServer, ScanRecordingServer>();
        recorder = (ScanRecordingServer)(object)proxy;
        recorder._inner = inner;
        recorder._pose = poseAs;
        return proxy;
    }

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        if (_pose is not null && targetMethod!.Name == "get_EndPoint")
        {
            return _pose;
        }

        if (_disconnected && targetMethod!.Name == "get_IsConnected")
        {
            return false;
        }

        if (targetMethod!.Name == "ExecuteAsync" && args is ["INFO", ..])
        {
            OnInfo?.Invoke();
        }

        if (targetMethod.Name == "ExecuteAsync" && args is ["INFO", ..] && (Info != InfoFault.None || RunId is not null))
        {
            return Info switch
            {
                InfoFault.Fail => Task.FromException<RedisResult>(new RedisException("INFO failed.")),
                InfoFault.Denied => Task.FromException<RedisResult>(new RedisServerException(RedisErrorKind.UnknownError, CommandFlags.None, "NOPERM User x has no permissions to run the 'info' command")),
                InfoFault.Refused => Task.FromException<RedisResult>(new RedisCommandException("This operation is not available unless admin mode is enabled: INFO")),
                InfoFault.NoRunId => Task.FromResult(RedisResult.Create((RedisValue)"# Server\r\nredis_version:7.0.0\r\n")),
                _ => Task.FromResult(RedisResult.Create((RedisValue)$"# Server\r\nrun_id:{RunId}\r\n")),
            };
        }

        if (Info == InfoFault.Refused && targetMethod.Name == "ExecuteAsync" && args is ["EVAL", ..])
        {
            return Task.FromException<RedisResult>(new RedisServerException(RedisErrorKind.UnknownError, CommandFlags.None, "NOPERM User x has no permissions to run the 'eval' command"));
        }

        if (targetMethod.Name == "ExecuteAsync" && args is [int, "SCAN", ICollection<object> scan, ..] && RecordScan(scan) is { } recorded)
        {
            return Task.FromResult(recorded);
        }

        try
        {
            return targetMethod.Invoke(_inner, args);
        }
        catch (TargetInvocationException ex) when (ex.InnerException is not null)
        {
            throw ex.InnerException;
        }
    }

    private RedisResult? RecordScan(ICollection<object> scan)
    {
        var cursor = (string)scan.First();
        int seen;
        lock (_gate)
        {
            _cursors.Add(cursor);
            seen = _cursors.Count;
        }

        if (Fail || seen > FailAfter)
        {
            _disconnected = DisconnectOnFailure;
            throw ScanFailure ?? new RedisException("The scan failed.");
        }

        return Reply?.Invoke([.. scan]) ?? ScanReply?.Invoke(cursor);
    }
}
