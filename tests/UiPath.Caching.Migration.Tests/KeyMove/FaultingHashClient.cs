namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>A hash client of a moving group that fails every call the way its fault says, and stores nothing.</summary>
internal sealed class FaultingHashClient(ClientFault fault) : IHashPathClient<Item>
{
    private int _reads;
    private int _writes;

    public int Reads => Volatile.Read(ref _reads);

    public int Writes => Volatile.Read(ref _writes);

    public TimeSpan? SettleWithin => null;

    public bool NoFallback => true;

    public bool KeepsStoredOnFill => true;

    public bool Moving => true;

    public ValueTask<HashRead<Item>> ReadAsync(string key, string[]? fields, CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref _reads);
        return ValueTask.FromResult(HashRead<Item>.Of(fault.Read()));
    }

    public ValueTask<bool?> ContainsAsync(string key, CancellationToken cancellationToken) => Ask<bool>();

    public ValueTask<DateTimeOffset?> ExpireTimeAsync(string key, CancellationToken cancellationToken) => Ask<DateTimeOffset>();

    public ValueTask<WriteResult> SetAsync(string key, IDictionary<string, Item?> fields, HashWriteOptions options, CancellationToken cancellationToken) => Write();

    public ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken) => Write();

    public ValueTask<WriteResult> SetFieldsIfAsync(string key, string guardField, Item? guardValue, IDictionary<string, Item?> fields, HashWriteOptions options, CancellationToken cancellationToken) => Write();

    public ValueTask<WriteResult> RemoveIfAsync(string key, string guardField, Item? guardValue, CancellationToken cancellationToken) => Write();

    public ValueTask<WriteResult> RemoveFieldsAsync(string key, string[] fields, CancellationToken cancellationToken) => Write();

    public ValueTask<WriteResult> RefreshAsync(string key, CacheExpiry expiry, CancellationToken cancellationToken) => Write();

    public ValueTask<WriteResult> RefreshAsync(string key, CacheExpiry expiry, IDictionary<string, string?>? metadata, CancellationToken cancellationToken) => Write();

    public ValueTask<WriteResult> FillAsync(string key, IDictionary<string, Item?> fields, HashWriteOptions options, HashFillBox<Item>? stored, CancellationToken cancellationToken) => Write();

    private ValueTask<WriteResult> Write()
    {
        Interlocked.Increment(ref _writes);
        return ValueTask.FromResult(fault.Write<WriteResult>(WriteOutcome.NotSent));
    }

    private ValueTask<TResult?> Ask<TResult>()
        where TResult : struct
    {
        Interlocked.Increment(ref _reads);
        return ValueTask.FromResult(fault.Ask<TResult>());
    }
}
