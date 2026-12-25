using System.Reflection;
using StackExchange.Redis;
using UiPath.Caching.Tests.Redis;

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

    // Reads that prefer a replica go to the primary, so no result depends on how far a replica is behind. Every database of the connection does the same, and loses each script on the lost key before it runs.
    public static IDatabase OnPrimary(IDatabase database, Func<string?>? lostKey = null)
    {
        var connection = database.Multiplexer;
        IConnectionMultiplexer primaries = null!;
        primaries = InterceptingProxy.Wrap(connection, (method, args) =>
            method.Name == nameof(IConnectionMultiplexer.GetDatabase) ? Of(connection.GetDatabase((int)args[0]!, args[1])) : InterceptingProxy.Proceed);
        return Of(database);

        IDatabase Of(IDatabase inner) => InterceptingProxy.Wrap(inner, (method, args) =>
        {
            if (method.ReturnType == typeof(IConnectionMultiplexer))
            {
                return primaries;
            }

            if (method.ReturnType == typeof(Task<RedisResult>) && lostKey?.Invoke() is { } lost && args.OfType<RedisKey[]>().Any(keys => keys.Contains(lost)))
            {
                return LostConnection.LoseAsync<RedisResult>(null);
            }

            var flags = Array.FindIndex(args, arg => arg is CommandFlags.PreferReplica);
            if (flags >= 0)
            {
                args[flags] = CommandFlags.DemandMaster;
            }

            return InterceptingProxy.Proceed;
        });
    }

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
