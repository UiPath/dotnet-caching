using System.Reflection;
using System.Runtime.ExceptionServices;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>An <see cref="ICache"/> and <see cref="IMigrationCache"/> that forwards every call to another cache and implements no interface of the library's own.</summary>
public interface IForwardingCache : ICache, IMigrationCache
{
    /// <summary>How many times the member of that name was called.</summary>
    int Count(string name);
}

/// <summary>The forwarding proxy; with <see cref="Rebuild"/> each snapshot entry it reads leaves as an entry the plain factory built anew.</summary>
public class ForwardingCache : DispatchProxy
{
    private static readonly MethodInfo RebuildMethod = typeof(ForwardingCache).GetMethod(nameof(RebuildAsync), BindingFlags.Static | BindingFlags.NonPublic)!;
    private readonly List<string> _calls = [];

    private object Target { get; set; } = default!;

    private bool Rebuild { get; set; }

    public static IForwardingCache Over(ICache target, bool rebuild = false)
    {
        var proxy = Create<IForwardingCache, ForwardingCache>();
        var forwarding = (ForwardingCache)(object)proxy;
        forwarding.Target = target;
        forwarding.Rebuild = rebuild;
        return proxy;
    }

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        if (targetMethod!.DeclaringType == typeof(IForwardingCache))
        {
            lock (_calls)
            {
                return _calls.Count(call => call == (string)args![0]!);
            }
        }

        lock (_calls)
        {
            _calls.Add(targetMethod.Name);
        }

        object? answer;
        try
        {
            answer = targetMethod.Invoke(Target, args);
        }
        catch (TargetInvocationException ex)
        {
            ExceptionDispatchInfo.Throw(ex.InnerException!);
            throw;
        }

        return Rebuild && targetMethod.Name == nameof(IMigrationCache.ReadSnapshotAsync)
            ? RebuildMethod.MakeGenericMethod(targetMethod.GetGenericArguments()[0]).Invoke(null, [answer])
            : answer;
    }

    private static async ValueTask<SnapshotRead<T>> RebuildAsync<T>(ValueTask<SnapshotRead<T>> read)
    {
        var snapshot = await read;
        return snapshot.Entry is { } entry
            ? snapshot with { Entry = new CacheEntryFactory().Create(entry.Value, entry.Expiration) }
            : snapshot;
    }
}
