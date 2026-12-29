using System.Net;
using System.Reflection;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>A cluster-like side over fake primaries: slots split evenly between them, every command answered and the keys it touched recorded.</summary>
internal sealed class FakeSide
{
    private readonly FakePrimary[] _primaries;
    private readonly Dictionary<string, int> _slots = Enumerable.Range(0, HashSlot.Count).ToDictionary(static slot => SlotTags.For(slot));
    private readonly IServer[] _servers;
    private readonly IConnectionMultiplexer _multiplexer;

    public FakeSide(params FakePrimary[] primaries)
    {
        _primaries = primaries;
        _servers = [.. primaries.Select(Server)];
        _multiplexer = InterceptingProxy.Wrap<IConnectionMultiplexer>(null!, (method, args) => method.Name switch
        {
            nameof(IConnectionMultiplexer.GetServers) => _servers,
            nameof(IConnectionMultiplexer.GetEndPoints) => _primaries.Select(static p => p.EndPoint).ToArray(),
            nameof(IConnectionMultiplexer.GetServer) when args[0] is EndPoint endpoint => _servers.Single(s => Equals(s.EndPoint, endpoint)),
            nameof(IConnectionMultiplexer.GetSubscriber) => InterceptingProxy.Wrap<ISubscriber>(null!, (called, _) => SubscriberCall(called)),
            _ => throw new NotSupportedException(method.Name),
        });
        Database = InterceptingProxy.Wrap<IDatabase>(null!, Intercept);
    }

    public IDatabase Database { get; }

    public int DatabaseIndex { get; init; }

    /// <summary>Thrown by the first hash write, to stand for a refusal that is not a denial.</summary>
    public Exception? DatabaseFault { get; init; }

    public Exception? DeleteFault { get; init; }

    public Exception? SetFault { get; init; }

    public Exception? ExpireFault { get; init; }

    public Exception? PublishFault { get; init; }

    public int AtomicProbeReply { get; init; }

    public Func<Task<RedisResult>>? AtomicProbe { get; init; }

    public Dictionary<string, Exception> KeyCommandFaults { get; } = [with(StringComparer.Ordinal)];

    public List<string> KeyCommands { get; } = [];

    public EndPoint? InterleavingEndpoint { get; init; }

    /// <summary>Every key a command touched, in order.</summary>
    public List<string> WrittenKeys { get; } = [];

    public List<EndPoint> Scanned { get; } = [];

    public List<int> ScannedDatabases { get; } = [];

    public List<EndPoint> Waited { get; } = [];

    public List<string> Sets { get; } = [];

    public List<long> WaitTimeouts { get; } = [];

    public List<string[]> Deletions { get; } = [];

    public EndPoint Owner(string key)
    {
        var tag = key[(key.IndexOf('{', StringComparison.Ordinal) + 1)..key.IndexOf('}', StringComparison.Ordinal)];
        return _primaries[_slots[tag] * _primaries.Length / HashSlot.Count].EndPoint;
    }

    private static object? Default(MethodInfo method)
    {
        var type = method.ReturnType;
        if (type == typeof(Task))
        {
            return Task.CompletedTask;
        }

        if (type.IsGenericType && type.GetGenericTypeDefinition() == typeof(Task<>))
        {
            var result = type.GetGenericArguments()[0];
            return typeof(Task).GetMethod(nameof(Task.FromResult))!.MakeGenericMethod(result).Invoke(null, [result.IsValueType ? Activator.CreateInstance(result) : null]);
        }

        return type.IsValueType && type != typeof(void) ? Activator.CreateInstance(type) : null;
    }

    private static Task<RedisResult> Number(long value) => Task.FromResult(RedisResult.Create((RedisValue)value, ResultType.Integer));

    private object? Intercept(MethodInfo method, object?[] args)
    {
        if (method.Name == nameof(IDatabase.IdentifyEndpointAsync))
        {
            return Task.FromResult<EndPoint?>(Owner(((RedisKey)args[0]!).ToString()));
        }

        Record(args);
        if (method.Name == nameof(IDatabase.StringSetAsync))
        {
            Sets.Add(((RedisKey)args[0]!).ToString());
        }

        return method.Name switch
        {
            "get_Multiplexer" => _multiplexer,
            "get_Database" => DatabaseIndex,
            nameof(IDatabase.CreateTransaction) => InterceptingProxy.Wrap<ITransaction>(null!, InterceptTransaction),
            nameof(IDatabase.HashSetAsync) when DatabaseFault is not null => Task.FromException<bool>(DatabaseFault),
            nameof(IDatabase.ScriptEvaluateAsync) when args[0] is string script && script.StartsWith("-- Key move atomicity probe", StringComparison.Ordinal) =>
                AtomicProbe?.Invoke() ?? Number(Equals(InterleavingEndpoint, Owner(((RedisKey[])args[1]!)[0].ToString())) ? 2 : AtomicProbeReply),
            nameof(IDatabase.StringSetAsync) when SetFault is not null => Task.FromException<bool>(SetFault),
            nameof(IDatabase.KeyDeleteAsync) when args[0] is RedisKey[] keys => Delete(keys),
            nameof(IDatabase.KeyExpireAsync) when ExpireFault is not null => Task.FromException<bool>(ExpireFault),
            nameof(IDatabase.ExecuteAsync) when args[0] is "TYPE" && args[1] is object[] items && items is [RedisKey key] => KeyType(key),
            nameof(IDatabase.ExecuteAsync) when args[0] is string command => KeyCommand(command),
            _ => Default(method),
        };
    }

    private Task<RedisResult> KeyCommand(string command)
    {
        KeyCommands.Add(command);
        return KeyCommandFaults.TryGetValue(command, out var fault) ? Task.FromException<RedisResult>(fault) : Number(0);
    }

    private object? SubscriberCall(MethodInfo method) =>
        method.Name == nameof(ISubscriber.PublishAsync) && PublishFault is { } fault
            ? Task.FromException<long>(fault)
            : Default(method);

    private Task<long> Delete(RedisKey[] keys)
    {
        Deletions.Add([.. keys.Select(static key => key.ToString())]);
        return DeleteFault is { } fault ? Task.FromException<long>(fault) : Task.FromResult(0L);
    }

    private Task<RedisResult> KeyType(RedisKey key) =>
        _primaries.Single(p => Equals(p.EndPoint, Owner(key.ToString()))).Type is { } fault
            ? Task.FromException<RedisResult>(fault)
            : Task.FromResult(RedisResult.Create("none", ResultType.SimpleString));

    private object? InterceptTransaction(MethodInfo method, object?[] args)
    {
        Record(args);
        return method.Name == nameof(ITransaction.ExecuteAsync) && method.GetParameters()[0].ParameterType == typeof(CommandFlags) ? Task.FromResult(true) : Default(method);
    }

    private void Record(object?[] args)
    {
        foreach (var arg in args)
        {
            switch (arg)
            {
                case RedisKey key:
                    WrittenKeys.Add((string)key!);
                    break;
                case RedisKey[] keys:
                    WrittenKeys.AddRange(keys.Select(static k => (string)k!));
                    break;
            }
        }
    }

    private IServer Server(FakePrimary primary) => InterceptingProxy.Wrap<IServer>(null!, (method, args) => method.Name switch
    {
        "get_EndPoint" => primary.EndPoint,
        "get_IsReplica" => primary.Replica,
        "get_IsConnected" => primary.Connected,
        "get_ServerType" => ServerType.Cluster,
        "get_ClusterConfiguration" => null,
        "get_Version" => new Version(7, 4),
        nameof(IServer.RoleAsync) => primary.Role is null ? Task.FromResult(FakeRoles.Master(primary.Replicas)) : Task.FromException<Role>(primary.Role),
        nameof(IServer.ExecuteAsync) when args[0] is int database => Execute(primary, (string)args[1]!, (object[])args[2]!, database),
        nameof(IServer.ExecuteAsync) => Execute(primary, (string)args[0]!, (object[])args[1]!),
        nameof(IServer.ScriptLoadAsync) => Task.FromResult(new byte[20]),
        _ => throw new NotSupportedException(method.Name),
    });

    private Task<RedisResult> Execute(FakePrimary primary, string command, object[] args, int database = -1)
    {
        switch (command)
        {
            case "WAIT":
                WaitTimeouts.Add(Convert.ToInt64(args[1], System.Globalization.CultureInfo.InvariantCulture));
                return Wait(primary);
            case "CONFIG":
                if (primary.Config is not null)
                {
                    return Task.FromException<RedisResult>(primary.Config);
                }

                var name = (string)args[1];
                var value = name switch
                {
                    "appendonly" => primary.AofConfig,
                    "lua-transaction-mode" => primary.LuaTransactionMode,
                    _ => "noeviction",
                };
                return Task.FromResult(RedisResult.Create([RedisResult.Create(name, ResultType.BulkString), RedisResult.Create(value, ResultType.BulkString)]));
            case "CLIENT":
                return primary.Client is not null ? Task.FromException<RedisResult>(primary.Client) : Number(7);
            case "INFO":
                if (args is ["persistence"] && primary.PersistenceFault is { } persistenceFault)
                {
                    return Task.FromException<RedisResult>(persistenceFault);
                }

                return primary.Info is not null
                    ? Task.FromException<RedisResult>(primary.Info)
                    : Task.FromResult(RedisResult.Create($"maxmemory_policy:noeviction\r\nrun_id:fake\r\naof_enabled:{primary.AofInfo}\r\n", ResultType.BulkString));
            case "SCAN":
                ScannedDatabases.Add(database);
                if (args.Contains("TYPE"))
                {
                    return primary.TypedScan is { } typedError
                        ? Task.FromException<RedisResult>(typedError)
                        : Task.FromResult(RedisResult.Create([RedisResult.Create("0", ResultType.BulkString), RedisResult.Create(Array.Empty<RedisResult>())]));
                }

                Scanned.Add(primary.EndPoint);
                primary.OnScan?.Invoke();
                if (primary.Scan is { } scanError)
                {
                    return Task.FromException<RedisResult>(scanError);
                }

                var cursor = primary.ScanEndless ? "1" : "0";
                return Task.FromResult(RedisResult.Create([RedisResult.Create(cursor, ResultType.BulkString), RedisResult.Create(Array.Empty<RedisResult>())]));
            default:
                return Number(0);
        }
    }

    private Task<RedisResult> Wait(FakePrimary primary)
    {
        Waited.Add(primary.EndPoint);
        var response = primary.Wait is Queue<object> replies ? replies.Dequeue() : primary.Wait;
        return response is Exception fault
            ? Task.FromException<RedisResult>(fault)
            : Number(Convert.ToInt64(response ?? Math.Min(1, primary.Replicas), System.Globalization.CultureInfo.InvariantCulture));
    }
}
