using System.Reflection;
using System.Runtime.ExceptionServices;
using StackExchange.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// Logs the string reads of a key move as their commands, can answer the paired read with a substitute, and can hold or fail a transaction's reply.
public class FrameReadDatabase : DispatchProxy
{
    private readonly object _gate = new();
    private readonly List<string> _log = [];
    private IDatabase? _inner;

    public IReadOnlyList<string> Log
    {
        get
        {
            lock (_gate)
            {
                return [.. _log];
            }
        }
    }

    /// <summary>A substitute answer of the paired read (PTTL then GET) of a key; null sends the real one.</summary>
    public Func<RedisKey, RedisValueWithExpiry?>? PairedRead { get; set; }

    /// <summary>Runs once EXEC has answered and before the reply is handed on.</summary>
    public Action? AtExecReply { get; set; }

    /// <summary>Fails the EXEC of a transaction that reads this key.</summary>
    public Func<RedisKey, bool>? FailExec { get; set; }

    /// <summary>A substitute answer of the PTTL in a transaction; null sends the real one.</summary>
    public TimeSpan? TransactionTtl { get; set; }

    public static IDatabase Over(IDatabase inner, out FrameReadDatabase spy)
    {
        var proxy = Create<IDatabase, FrameReadDatabase>();
        spy = (FrameReadDatabase)(object)proxy;
        spy._inner = inner;
        return proxy;
    }

    public void Clear()
    {
        lock (_gate)
        {
            _log.Clear();
        }
    }

    internal void Add(string command, object?[]? args)
    {
        var flags = args?.OfType<CommandFlags>().FirstOrDefault() ?? CommandFlags.None;
        lock (_gate)
        {
            _log.Add(flags == CommandFlags.None ? command : $"{command} {flags}");
        }
    }

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        ArgumentNullException.ThrowIfNull(targetMethod);
        switch (targetMethod.Name)
        {
            case nameof(IDatabase.StringGetWithExpiryAsync):
                Add("PTTL+GET", args);
                if (PairedRead?.Invoke((RedisKey)args![0]!) is { } answer)
                {
                    return Task.FromResult(answer);
                }

                break;
            case nameof(IDatabase.StringGetAsync) when args is [RedisKey[], ..]:
                Add("MGET", args);
                break;
            case nameof(IDatabase.ExecuteAsync) when args is ["PTTL", ..]:
                Add("PTTL", args);
                break;
            case nameof(IDatabase.CreateTransaction):
                Add("MULTI", null);
                return FrameTransaction.Over((ITransaction)Forward(targetMethod, args)!, this);
        }

        return Forward(targetMethod, args);
    }

    private object? Forward(MethodInfo method, object?[]? args)
    {
        try
        {
            return method.Invoke(_inner, args);
        }
        catch (TargetInvocationException ex) when (ex.InnerException is not null)
        {
            ExceptionDispatchInfo.Throw(ex.InnerException);
            throw;
        }
    }
}

// The transaction of a second read: logs what it queues, and lets the spy hold or fail its EXEC.
public class FrameTransaction : DispatchProxy
{
    private readonly List<RedisKey> _keys = [];
    private ITransaction? _inner;
    private FrameReadDatabase? _spy;

    public static ITransaction Over(ITransaction inner, FrameReadDatabase spy)
    {
        var proxy = Create<ITransaction, FrameTransaction>();
        var transaction = (FrameTransaction)(object)proxy;
        transaction._inner = inner;
        transaction._spy = spy;
        return proxy;
    }

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        ArgumentNullException.ThrowIfNull(targetMethod);
        switch (targetMethod.Name)
        {
            case nameof(ITransaction.StringGetAsync) when args is [RedisKey key, ..]:
                _keys.Add(key);
                _spy!.Add("GET", args);
                break;
            case nameof(ITransaction.KeyTimeToLiveAsync):
                _spy!.Add("PTTL", args);
                if (_spy.TransactionTtl is { } ttl)
                {
                    return SubstituteAsync((Task<TimeSpan?>)Forward(targetMethod, args)!, ttl);
                }

                break;
            case nameof(ITransaction.ExecuteAsync) when args is [CommandFlags]:
                _spy!.Add("EXEC", args);
                if (_spy.FailExec is { } fail && _keys.Any(fail))
                {
                    return Task.FromException<bool>(new RedisException("The test failed the transaction."));
                }

                return HoldAsync((Task<bool>)Forward(targetMethod, args)!);
        }

        return Forward(targetMethod, args);
    }

    private static async Task<TimeSpan?> SubstituteAsync(Task<TimeSpan?> real, TimeSpan ttl)
    {
        await real;
        return ttl;
    }

    private async Task<bool> HoldAsync(Task<bool> exec)
    {
        var done = await exec;
        _spy!.AtExecReply?.Invoke();
        return done;
    }

    private object? Forward(MethodInfo method, object?[]? args)
    {
        try
        {
            return method.Invoke(_inner, args);
        }
        catch (TargetInvocationException ex) when (ex.InnerException is not null)
        {
            ExceptionDispatchInfo.Throw(ex.InnerException);
            throw;
        }
    }
}
