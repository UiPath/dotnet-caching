using UiPath.Caching;

namespace UiPath.Caching.Tests.Redis;

/// <summary>The tiers a layered cache of a test sits over: Redis, a layered cache over Redis, or an application's own cache over Redis.</summary>
public enum TierShape
{
    Layered,
    TwoLevels,
    AppCache,
}


/// <summary>What a Redis tier offers a layered cache, behind a proxy that counts.</summary>
internal interface IWriteTier : ICache, IAnchoredTier, IStampedTier, IFencedFillTier, IFillManyTier, IMigrationCache
{
}

/// <summary>A tier that takes the anchor and has no migration seam of its own.</summary>
internal interface IBareTier : ICache, IAnchoredTier
{
}

/// <summary>A layered cache that a layered cache sits over.</summary>
internal interface ILayeredTier : ICache, IAnchoredTier
{
}

internal interface IUnstampedValidatorWriteTier : IBareTier, IValidatorWriteTier
{
}

internal sealed record Stack(ICache Top, Probe Bottom, Probe Middle);

/// <summary>Counts the <c>TakesAnchor</c> queries that reach a tier and runs a hook once, just before the first write reaches it.</summary>
internal sealed class Probe
{
    private static readonly HashSet<string> Writes = ["SetAsync", "TryAddAsync", "TryFillAsync", "TryFillAfterAsync", "TryFillManyAsync", "SetIfChangedAsync", "WriteIfStampAsync", "WriteAsync"];

    private Action? _onWrite;
    private int _queries;
    private int _writes;

    public int Queries => Volatile.Read(ref _queries);

    public int WritesSeen => Volatile.Read(ref _writes);

    /// <summary>Runs once, before the next write reaches the tier.</summary>
    public Action? OnWrite
    {
        set => Volatile.Write(ref _onWrite, value);
    }

    public (bool Handled, object? Result) Before(System.Reflection.MethodInfo method, object?[] args)
    {
        if (method.Name == "get_TakesAnchor")
        {
            Interlocked.Increment(ref _queries);
        }
        else if (Writes.Contains(method.Name))
        {
            Interlocked.Increment(ref _writes);
            Interlocked.Exchange(ref _onWrite, null)?.Invoke();
        }

        return (false, null);
    }

    public void Reset() => Volatile.Write(ref _queries, 0);
}
