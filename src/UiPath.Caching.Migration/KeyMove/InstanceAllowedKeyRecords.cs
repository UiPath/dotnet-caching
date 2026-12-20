namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The store of the allowed-keys record on the two instances of an instance move.</summary>
internal sealed class InstanceAllowedKeyRecords(MovePlacement placement) : IInstanceAllowedKeyRecords
{
    private const CommandFlags Master = CommandFlags.DemandMaster;

    private static readonly RecordSide[] Sides = [RecordSide.Dst, RecordSide.Src];

    public RedisKey Key(string group) => placement.Names(RecordSide.Dst).AllowedKeys(group);

    public async Task<InstanceAllowedKeys?> ReadAsync(string group, CancellationToken cancellationToken)
    {
        InstanceAllowedKeys? first = null;
        foreach (var side in Sides)
        {
            var entries = await placement.Database(side).HashGetAllAsync(placement.Names(side).AllowedKeys(group), Master).WaitAsync(cancellationToken).ConfigureAwait(false);
            if (InstanceAllowedKeys.FromRecord(entries, Key(group)) is not { } read || (first is not null && (first.Sum != read.Sum || first.Signature != read.Signature)))
            {
                return null;
            }

            first = read;
        }

        return first;
    }

    public async Task<bool> WriteAsync(string group, long moveId, (string Source, string Destination) keys, CancellationToken cancellationToken)
    {
        var entries = InstanceAllowedKeys.ToRecord(moveId, keys);
        foreach (var side in Sides)
        {
            var key = placement.Names(side).AllowedKeys(group);
            var transaction = placement.Database(side).CreateTransaction();
            var deleted = transaction.KeyDeleteAsync(key, Master);
            var written = transaction.HashSetAsync(key, entries, Master);
            if (!await transaction.ExecuteAsync(Master).WaitAsync(cancellationToken).ConfigureAwait(false))
            {
                return false;
            }

            await Task.WhenAll(deleted, written).ConfigureAwait(false);
        }

        return await ReadAsync(group, cancellationToken).ConfigureAwait(false) is { } read && read.Sum == InstanceAllowedKeys.Checksum(moveId, keys.Source, keys.Destination);
    }

    public async Task DeleteAsync(string group, CancellationToken cancellationToken)
    {
        foreach (var side in Sides)
        {
            await placement.Database(side).KeyDeleteAsync(placement.Names(side).AllowedKeys(group), Master).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }
}
