using System.Globalization;
using System.Reflection;
using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.Support;

/// <summary>The hashes of one Redis instance in memory: the commands the mode pick sends, recorded, with faults, held replies and a replica that is behind.</summary>
internal sealed class MoveRecordServer
{
    private readonly Lock _gate = new();
    private readonly Dictionary<string, Dictionary<string, string>> _hashes = [with(StringComparer.Ordinal)];
    private readonly Dictionary<string, Dictionary<string, string>> _replica = [with(StringComparer.Ordinal)];
    private readonly List<Command> _commands = [];
    private readonly ManualTimeProvider _clock;
    private readonly IDatabase _database;

    public MoveRecordServer(ManualTimeProvider clock, string prefix = "")
    {
        _clock = clock;
        var raw = InterceptingProxy.Wrap<IDatabase>(null!, Answer);
        _database = prefix.Length == 0 ? raw : raw.WithKeyPrefix(prefix);
        Connector = InterceptingProxy.Wrap<IRedisConnector>(null!, (method, _) => method.Name switch
        {
            "get_Database" => _database,
            nameof(IRedisConnector.ConnectAsync) => ValueTask.CompletedTask,
            _ => null,
        });
    }

    public IRedisConnector Connector { get; }

    /// <summary>Called with each command before it runs; what it throws is the reply, and a command runs only once the task it returns ends.</summary>
    public Func<Command, Task>? Before { get; set; }

    public IReadOnlyList<Command> Commands
    {
        get
        {
            lock (_gate)
            {
                return [.. _commands];
            }
        }
    }

    public void Set(string key, string field, string value) => With(_hashes, key, hash => hash[field] = value);

    /// <summary>What a replica that is behind still shows.</summary>
    public void SetOnReplica(string key, string field, string value) => With(_replica, key, hash => hash[field] = value);

    public void Remove(string key, string field) => With(_hashes, key, hash => hash.Remove(field));

    public string? Get(string key, string field)
    {
        lock (_gate)
        {
            return _hashes.GetValueOrDefault(key)?.GetValueOrDefault(field);
        }
    }

    public IReadOnlyList<string> Fields(string key)
    {
        lock (_gate)
        {
            return _hashes.TryGetValue(key, out var hash) ? [.. hash.Keys] : [];
        }
    }

    private static RedisKey KeyOf(object?[] arguments) => arguments[0] is RedisKey key ? key : ((RedisKey[])arguments[1]!)[0];

    private void With(Dictionary<string, Dictionary<string, string>> hashes, string key, Action<Dictionary<string, string>> change)
    {
        lock (_gate)
        {
            if (!hashes.TryGetValue(key, out var hash))
            {
                hashes[key] = hash = [with(StringComparer.Ordinal)];
            }

            change(hash);
        }
    }

    private object? Answer(MethodInfo method, object?[] arguments)
    {
        var flags = arguments.OfType<CommandFlags>().FirstOrDefault();
        return method.Name switch
        {
            nameof(IDatabase.HashGetAllAsync) => RunAsync(new Command("HGETALL", KeyOf(arguments).ToString(), flags), key => ReadAll(key, flags)),
            nameof(IDatabase.HashExistsAsync) => RunAsync(new Command("HEXISTS", KeyOf(arguments).ToString(), flags), key => Get(key, arguments[1]!.ToString()!) is not null),
            nameof(IDatabase.HashDeleteAsync) => RunAsync(new Command("HDEL", KeyOf(arguments).ToString(), flags), key => Delete(key, arguments[1]!.ToString()!)),
            nameof(IDatabase.ScriptEvaluateAsync) => RunAsync(new Command("EVAL", KeyOf(arguments).ToString(), flags), key => Write(key, (RedisValue[])arguments[2]!)),
            nameof(IDatabase.ExecuteAsync) => RunAsync(new Command(arguments[0]!.ToString()!, string.Empty, flags), _ => Time()),
            _ => throw new NotSupportedException($"The pick sends no {method.Name}."),
        };
    }

    private async Task<T> RunAsync<T>(Command command, Func<string, T> run)
    {
        lock (_gate)
        {
            _commands.Add(command);
        }

        if (Before is { } before)
        {
            await before(command);
        }

        return run(command.Key);
    }

    private HashEntry[] ReadAll(string key, CommandFlags flags)
    {
        lock (_gate)
        {
            var hashes = !flags.HasFlag(CommandFlags.DemandMaster) && _replica.ContainsKey(key) ? _replica : _hashes;
            return [.. hashes.GetValueOrDefault(key, []).Select(field => new HashEntry(field.Key, field.Value))];
        }
    }

    private bool Delete(string key, string field)
    {
        lock (_gate)
        {
            return _hashes.GetValueOrDefault(key)?.Remove(field) == true;
        }
    }

    // The one script the pick runs: the stamped write of a node entry.
    private RedisResult Write(string key, RedisValue[] values)
    {
        var now = _clock.GetUtcNow().ToUnixTimeMilliseconds();
        Set(key, values[0].ToString(), string.Create(CultureInfo.InvariantCulture, $"{now}|{values[1]}"));
        return RedisResult.Create((RedisValue)now);
    }

    private RedisResult Time()
    {
        var now = _clock.GetUtcNow().ToUnixTimeMilliseconds();
        return RedisResult.Create([(RedisValue)(now / 1000), (RedisValue)(now % 1000 * 1000)]);
    }

    internal sealed record Command(string Name, string Key, CommandFlags Flags);
}
