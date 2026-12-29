namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Binds one write to the mark of its side. A receipt is taken before each send and handed out once, so a second send without a new one is refused by the script, as on a changed generation.</summary>
internal sealed class MarkGuard(MarkedGenerationSource source, RedisKey key, RecordSide side, string group, ServerGeneration? expected)
{
    private static readonly RedisValue[] NoReceipt = [RedisValue.EmptyString, RedisValue.EmptyString, RedisValue.EmptyString];

    private MarkReceipt? _receipt;

    public RedisKey Key => key;

    public ServerGeneration? Expected => expected;

    /// <summary>Takes a new receipt for the expected generation. Without an expected generation it only reads one, which leaves a mark for a script that needs no more than that.</summary>
    public async Task TakeAsync(CancellationToken cancellationToken)
    {
        Volatile.Write(ref _receipt, null);
        if (expected is { } generation)
        {
            Volatile.Write(ref _receipt, await source.TakeReceiptAsync(side, group, generation, cancellationToken).ConfigureAwait(false));
        }
        else
        {
            _ = await source.ReadAsync(side, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>The arguments of the receipt, for one send.</summary>
    public RedisValue[] Use() => Interlocked.Exchange(ref _receipt, null) is { } receipt ? [receipt.Id, receipt.Field, receipt.Token] : NoReceipt;
}
