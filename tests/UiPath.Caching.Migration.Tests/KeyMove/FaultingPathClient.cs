namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>A client of a moving group that fails every call the way its fault says, and stores nothing.</summary>
internal sealed class FaultingPathClient(ClientFault fault, bool noOrigin = false) : IPathClient<Item>
{
    private int _reads;
    private int _writes;

    public int Reads => Volatile.Read(ref _reads);

    public int Writes => Volatile.Read(ref _writes);

    public TimeSpan? SettleWithin => null;

    public bool NoFallback => true;

    public bool KeepsStoredOnFill => true;

    public bool Moving => true;

    public bool NoOrigin => noOrigin;

    /// <summary>Sets and removes commit, as where only the fill of a miss is refused.</summary>
    public bool TakesWrites { get; set; }

    /// <summary>A fill finds a value on the key that no codec reads: it lost, and left no winner to keep.</summary>
    public bool LosesFills { get; set; }

    public ValueTask<PathRead<Item>> ReadAsync(string key, CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref _reads);
        return ValueTask.FromResult(PathRead<Item>.Of(fault.Read()));
    }

    public ValueTask<WriteResult> SetAsync(string key, Item value, DateTimeOffset? deadline, CancellationToken cancellationToken) => Write<WriteResult>(TakesWrites ? WriteOutcome.Committed : WriteOutcome.NotSent);

    public ValueTask<AddResult> TryCreateAsync(string key, Item value, DateTimeOffset? deadline, CancellationToken cancellationToken) => Write<AddResult>(AddOutcome.NotSent);

    public ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken) => Write<WriteResult>(TakesWrites ? WriteOutcome.Committed : WriteOutcome.NotSent);

    public ValueTask<WriteResult> FillAsync(string key, Item value, DateTimeOffset? deadline, FillBox<Item>? stored, CancellationToken cancellationToken)
    {
        if (LosesFills && stored is not null)
        {
            stored.Lost = true;
        }

        return Write<WriteResult>(WriteOutcome.NotSent);
    }

    public ValueTask<TryAddResult<Item>> TryAddAsync(string key, Item? value, DateTimeOffset? deadline, CancellationToken cancellationToken) => Write(TryAddResult<Item>.Failed(WriteOutcome.NotSent));

    public ValueTask<SwapResult<Item>> SetIfChangedAsync(string key, Item? value, IEqualityComparer<Item> comparer, DateTimeOffset? deadline, CancellationToken cancellationToken) =>
        Write(new SwapResult<Item>(default, WriteOutcome.NotSent));

    public ValueTask<FillResult<Item>> TryFillAsync(string key, Item? value, DateTimeOffset? deadline, CancellationToken cancellationToken) => Write(default(FillResult<Item>));

    public ValueTask<WriteResult> RefreshAsync(string key, CacheExpiry expiry, CancellationToken cancellationToken) => Write<WriteResult>(WriteOutcome.NotSent);

    public ValueTask<bool?> ContainsAsync(string key, CancellationToken cancellationToken) => Ask<bool>();

    public ValueTask<TimeSpan?> TimeToLiveAsync(string key, CancellationToken cancellationToken) => Ask<TimeSpan>();

    public ValueTask<DateTimeOffset?> ExpireTimeAsync(string key, CancellationToken cancellationToken) => Ask<DateTimeOffset>();

    private ValueTask<TResult> Write<TResult>(TResult notSent)
    {
        Interlocked.Increment(ref _writes);
        return ValueTask.FromResult(fault.Write(notSent));
    }

    private ValueTask<TResult?> Ask<TResult>()
        where TResult : struct
    {
        Interlocked.Increment(ref _reads);
        return ValueTask.FromResult(fault.Ask<TResult>());
    }
}
