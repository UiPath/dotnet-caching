using System.Collections.Concurrent;
using System.Reflection;
using System.Runtime.ExceptionServices;
using StackExchange.Redis;

namespace UiPath.Caching.Migration.Tests.Support;

/// <summary>A database that counts the calls it passes on, by method name.</summary>
public class CallCountingDatabase : DispatchProxy
{
    private readonly ConcurrentDictionary<string, int> _calls = new(StringComparer.Ordinal);
    private IDatabase? _inner;

    public static IDatabase Over(IDatabase inner, out CallCountingDatabase counter)
    {
        var proxy = Create<IDatabase, CallCountingDatabase>();
        counter = (CallCountingDatabase)(object)proxy;
        counter._inner = inner;
        return proxy;
    }

    public int Of(string method) => _calls.GetValueOrDefault(method);

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        ArgumentNullException.ThrowIfNull(targetMethod);
        _calls.AddOrUpdate(targetMethod.Name, 1, static (_, count) => count + 1);
        try
        {
            return targetMethod.Invoke(_inner, args);
        }
        catch (TargetInvocationException ex) when (ex.InnerException is not null)
        {
            ExceptionDispatchInfo.Throw(ex.InnerException);
            throw;
        }
    }
}
