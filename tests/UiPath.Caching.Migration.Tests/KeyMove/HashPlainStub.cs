namespace UiPath.Caching.Migration.Tests.KeyMove;

internal sealed class HashPlainStub : IHashPathClient<Item>
{
    public int Reads { get; private set; }

    public int Sets { get; private set; }

    public int Removes { get; private set; }

    public int FieldRemoves { get; private set; }

    public int ConditionalSets { get; private set; }

    public int ConditionalRemoves { get; private set; }

    public int Refreshes { get; private set; }

    public WriteOutcome Refreshed { get; set; } = WriteOutcome.Committed;

    public int Fills { get; private set; }

    /// <summary>The answer of a set and a remove.</summary>
    public WriteResult NextWrite { get; set; } = WriteOutcome.Committed;

    /// <summary>What a set and a remove throw instead of an answer.</summary>
    public Exception? WriteFault { get; set; }

    /// <summary>Runs before a set and a remove answer.</summary>
    public Action? Entered { get; set; }

    public TimeSpan? SettleWithin => null;

    public ValueTask<HashRead<Item>> ReadAsync(string key, string[]? fields, CancellationToken cancellationToken)
    {
        Reads++;
        return ValueTask.FromResult(HashRead<Item>.Of(ReadOutcome.Absent));
    }

    public ValueTask<bool?> ContainsAsync(string key, CancellationToken cancellationToken) => ValueTask.FromResult<bool?>(null);

    public ValueTask<DateTimeOffset?> ExpireTimeAsync(string key, CancellationToken cancellationToken) => ValueTask.FromResult<DateTimeOffset?>(null);

    public ValueTask<WriteResult> SetAsync(string key, IDictionary<string, Item?> fields, HashWriteOptions options, CancellationToken cancellationToken)
    {
        Sets++;
        return AnswerAsync();
    }

    public ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken)
    {
        Removes++;
        return AnswerAsync();
    }

    public ValueTask<WriteResult> RemoveFieldsAsync(string key, string[] fields, CancellationToken cancellationToken)
    {
        FieldRemoves++;
        return ValueTask.FromResult<WriteResult>(WriteOutcome.Committed);
    }

    public ValueTask<WriteResult> SetFieldsIfAsync(string key, string guardField, Item? guardValue, IDictionary<string, Item?> fields, HashWriteOptions options, CancellationToken cancellationToken)
    {
        ConditionalSets++;
        return ValueTask.FromResult<WriteResult>(WriteOutcome.Committed);
    }

    public ValueTask<WriteResult> RemoveIfAsync(string key, string guardField, Item? guardValue, CancellationToken cancellationToken)
    {
        ConditionalRemoves++;
        return ValueTask.FromResult<WriteResult>(WriteOutcome.Committed);
    }

    public ValueTask<WriteResult> RefreshAsync(string key, CacheExpiry expiry, CancellationToken cancellationToken)
    {
        Refreshes++;
        return ValueTask.FromResult<WriteResult>(Refreshed);
    }

    public ValueTask<WriteResult> RefreshAsync(string key, CacheExpiry expiry, IDictionary<string, string?>? metadata, CancellationToken cancellationToken)
    {
        Refreshes++;
        return ValueTask.FromResult<WriteResult>(Refreshed);
    }

    public ValueTask<WriteResult> FillAsync(string key, IDictionary<string, Item?> fields, HashWriteOptions options, HashFillBox<Item>? stored, CancellationToken cancellationToken)
    {
        Fills++;
        return ValueTask.FromResult<WriteResult>(WriteOutcome.Committed);
    }

    private ValueTask<WriteResult> AnswerAsync()
    {
        Entered?.Invoke();
        return WriteFault is { } fault ? ValueTask.FromException<WriteResult>(fault) : ValueTask.FromResult(NextWrite);
    }
}
