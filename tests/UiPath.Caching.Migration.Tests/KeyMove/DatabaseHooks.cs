using System.Reflection;
using StackExchange.Redis;
using InterceptingProxy = UiPath.Caching.Tests.KeyMove.InterceptingProxy;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// Wraps a database so a test can stop, fail or count the commands a client sends on it.
internal static class DatabaseHooks
{
    private const BindingFlags Private = BindingFlags.NonPublic | BindingFlags.Static;

    // Runs the work before the first command, and sends that command once the work ends.
    public static IDatabase BeforeFirst(IDatabase database, Func<Task> before)
    {
        var started = 0;
        return Intercept(database, (method, args) =>
            Interlocked.Exchange(ref started, 1) == 0 ? Later(database, method, args, before) : InterceptingProxy.Proceed);
    }

    // Every command throws as a connection that is down does.
    public static IDatabase Failing(IDatabase database, Func<Exception> error) =>
        Intercept(database, (_, _) => throw error());

    public static IDatabase Counting(IDatabase database, Action sent) =>
        Intercept(database, (_, _) =>
        {
            sent();
            return InterceptingProxy.Proceed;
        });

    public static RedisConnectionException Down() => new(ConnectionFailureType.SocketFailure, CommandFlags.DemandMaster, "down");

    private static IDatabase Intercept(IDatabase database, Func<MethodInfo, object?[], object?> sends) =>
        InterceptingProxy.Wrap(database, (method, args) => IsCommand(method) ? sends(method, args) : InterceptingProxy.Proceed);

    private static bool IsCommand(MethodInfo method) => typeof(Task).IsAssignableFrom(method.ReturnType) || method.ReturnType == typeof(ITransaction);

    private static object? Later(IDatabase database, MethodInfo method, object?[] args, Func<Task> before)
    {
        if (!typeof(Task).IsAssignableFrom(method.ReturnType))
        {
            return InterceptingProxy.Proceed;
        }

        if (!method.ReturnType.IsGenericType)
        {
            return LaterAsync(database, method, args, before);
        }

        return typeof(DatabaseHooks).GetMethod(nameof(LaterOf), Private)!.MakeGenericMethod(method.ReturnType.GetGenericArguments()[0]).Invoke(null, [database, method, args, before]);
    }

    private static async Task LaterAsync(IDatabase database, MethodInfo method, object?[] args, Func<Task> before)
    {
        await before();
        await (Task)method.Invoke(database, args)!;
    }

    private static async Task<TResult> LaterOf<TResult>(IDatabase database, MethodInfo method, object?[] args, Func<Task> before)
    {
        await before();
        return await (Task<TResult>)method.Invoke(database, args)!;
    }
}
