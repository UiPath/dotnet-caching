using System.Collections.Concurrent;
using System.Reflection;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// One server held in memory, for a client that needs only the commands of a one-copy state. It records each command, and refuses one it does not know and a read that may go to a replica.
internal sealed class MemoryServer
{
    public const string EffectCommand = "EFFECT";

    private readonly ConcurrentDictionary<RedisKey, RedisValue> _data = [];
    private readonly ConcurrentQueue<string> _commands = [];

    // Each command as "MGET key key", in the order it was sent.
    public IReadOnlyList<string> Commands => [.. _commands];

    // The identity every control record of the server holds.
    public RedisValue ControlId { get; set; }

    // Runs after a read took its values and before it answers; a read it throws from fails with that error.
    public Func<RedisKey[], Task> Answering { get; set; } = _ => Task.CompletedTask;

    // What a check of a control record fails with; null while it answers.
    public Exception? CheckFails { get; set; }

    // Whether the exit fence stands on the control records: the effect of a write of two copies answers it.
    public bool Fenced { get; set; }

    // Answers the script that samples many keys, from its KEYS; null refuses it, as a control record under another identity does.
    public Func<RedisKey[], RedisResult>? Sampling { get; set; }

    // What the script that samples one key fails with; the server cannot answer it.
    public Exception? SampleFails { get; set; }

    // Whether the client knows that its connection is down.
    public bool Disconnected { get; set; }

    // What every script fails with; null while scripts run.
    public Exception? ScriptsFail { get; set; }

    // What a write fails with; null while writes work.
    public Exception? WriteFails { get; set; }

    // The arguments of the last write under an identity that landed.
    public RedisValue[] Written { get; private set; } = [];

    public RedisValue this[string key]
    {
        get => _data.GetValueOrDefault(key);
        set => _data[key] = value;
    }

    // A database on a connection of its own.
    public IDatabase Connect() => InterceptingProxy.Wrap(InstanceMoveRuntimeStub.Database<InstanceMoveRuntimeStub.Inert>(), Answer);

    public int Count(string command) => _commands.Count(sent => sent.StartsWith(command + " ", StringComparison.Ordinal));

    public void Forget() => _commands.Clear();

    private object? Answer(MethodInfo method, object?[] args) => (method.Name, args.FirstOrDefault()) switch
    {
        (nameof(IDatabase.StringGetAsync), RedisKey key) => GetAsync(key, args),
        (nameof(IDatabase.StringGetAsync), RedisKey[] keys) => GetManyAsync(keys, args),
        (nameof(IDatabase.HashGetAsync), RedisKey) when args[1] is RedisValue[] => Task.FromResult<RedisValue[]>([ControlId, RedisValue.Null]),
        (nameof(IDatabase.HashGetAsync), RedisKey) => CheckFails is { } failure ? Task.FromException<RedisValue>(failure) : Task.FromResult(ControlId),
        (nameof(IDatabase.KeyExistsAsync), RedisKey key) => Task.FromResult(!_data.GetValueOrDefault(key).IsNull),
        (nameof(IDatabase.IsConnected), RedisKey) => !Disconnected,
        (nameof(IDatabase.ScriptEvaluateAsync), string) when ScriptsFail is { } failure => Task.FromException<RedisResult>(failure),
        (nameof(IDatabase.ScriptEvaluateAsync), MoveScripts.SampleWitnessManyScript) => SampleAsync((RedisKey[])args[1]!),
        (nameof(IDatabase.ScriptEvaluateAsync), MoveScripts.SampleWitnessScript) => FailSample((RedisKey[])args[1]!),
        (nameof(IDatabase.ScriptEvaluateAsync), string) when args[1] is RedisKey[] { Length: >= 8 } => EffectAsync(),
        (nameof(IDatabase.ScriptEvaluateAsync), string) when args[2] is RedisValue[] { Length: 3 } => RoomAsync(),
        (nameof(IDatabase.StringSetAsync), RedisKey key) => Changed("SET", key, (RedisValue)args[1]!),
        (nameof(IDatabase.KeyDeleteAsync), RedisKey key) => Changed("DEL", key, RedisValue.Null),
        (nameof(IDatabase.ScriptEvaluateAsync), string) => SourceWriteAsync((RedisKey[])args[1]!, (RedisValue[])args[2]!),
        ($"get_{nameof(IDatabase.Multiplexer)}", _) => InterceptingProxy.Proceed,
        _ => throw new NotSupportedException($"The server in memory has no {method.Name}."),
    };

    private async Task<RedisValue> GetAsync(RedisKey key, object?[] args)
    {
        var values = await ReadAsync("GET", [key], args);
        return values[0];
    }

    private Task<RedisValue[]> GetManyAsync(RedisKey[] keys, object?[] args) => ReadAsync("MGET", keys, args);

    private async Task<RedisValue[]> ReadAsync(string command, RedisKey[] keys, object?[] args)
    {
        args.Should().Contain(CommandFlags.DemandMaster);
        _commands.Enqueue($"{command} {string.Join(' ', keys)}");
        RedisValue[] values = [.. keys.Select(key => _data.GetValueOrDefault(key))];
        await Answering(keys);
        return values;
    }

    private Task<RedisResult> FailSample(RedisKey[] keys)
    {
        _commands.Enqueue($"SINGLE {string.Join(' ', keys)}");
        return Task.FromException<RedisResult>(SampleFails ?? new NotSupportedException("The server in memory samples no single key."));
    }

    private Task<RedisResult> SampleAsync(RedisKey[] keys)
    {
        _commands.Enqueue($"SAMPLE {string.Join(' ', keys)}");
        return Task.FromResult(Sampling?.Invoke(keys) ?? RedisResult.Create(RedisValue.Null));
    }

    // The room of a key's token sets.
    private Task<RedisResult> RoomAsync()
    {
        _commands.Enqueue("ROOM");
        return Task.FromResult(RedisResult.Create([RedisResult.Create((RedisValue)(Fenced ? MoveScripts.ExitFenced : MoveScripts.Written)), RedisResult.Create(Array.Empty<RedisValue>())]));
    }

    // The effect of a write of two copies, which only answers.
    private Task<RedisResult> EffectAsync()
    {
        _commands.Enqueue(EffectCommand);
        return Task.FromResult(RedisResult.Create((RedisValue)(Fenced ? MoveScripts.ExitFenced : MoveScripts.Written)));
    }

    // SDEL, SSET or SHSET: a write of the data key under the identity its first argument names. A hash is stored as its arguments.
    private Task<RedisResult> SourceWriteAsync(RedisKey[] keys, RedisValue[] args)
    {
        var command = args.Length switch { 1 => "SDEL", 4 => "SSET", _ => "SHSET" };
        _commands.Enqueue($"{command} {keys[0]} {args[0]}");
        if (args[0] != ControlId)
        {
            return Task.FromResult(RedisResult.Create((RedisValue)MoveScripts.IdentityMismatch));
        }

        Written = args;
        _data[keys[0]] = command switch { "SDEL" => RedisValue.Null, "SSET" => args[1], _ => string.Join(' ', args[2..]) };
        return Task.FromResult(RedisResult.Create((RedisValue)MoveScripts.Written));
    }

    private Task<bool> Changed(string command, RedisKey key, RedisValue value)
    {
        _commands.Enqueue($"{command} {key}");
        if (WriteFails is { } failure)
        {
            return Task.FromException<bool>(failure);
        }

        _data[key] = value;
        return Task.FromResult(true);
    }
}
