using System.Reflection;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>A client whose first read lets a test act after its last command, before the caller sees the answer.</summary>
public class BehindRead<TClient, TRead> : DispatchProxy
    where TClient : class
{
    private TClient _inner = null!;
    private Func<Task>? _next;

    internal static TClient Over(TClient inner, Func<Task> next)
    {
        var proxy = Create<TClient, BehindRead<TClient, TRead>>();
        var self = (BehindRead<TClient, TRead>)(object)proxy;
        (self._inner, self._next) = (inner, next);
        return proxy;
    }

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        var result = targetMethod!.Invoke(_inner, args);
        return targetMethod.Name == "ReadAsync" && Interlocked.Exchange(ref _next, null) is { } next
            ? new ValueTask<TRead>(ThenAsync((ValueTask<TRead>)result!, next))
            : result;
    }

    private static async Task<TRead> ThenAsync(ValueTask<TRead> read, Func<Task> next)
    {
        var answer = await read;
        await next();
        return answer;
    }
}
