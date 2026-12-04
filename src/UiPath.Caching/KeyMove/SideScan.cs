using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal static class SideScan
{
    private const int TypeBatchSize = 512;

    public static async Task<RedisResult[]> ReadAsync(IServer primary, int database, string cursor, string pattern, int count, string? type)
    {
        object[] args = type is null
            ? [cursor, "MATCH", pattern, "COUNT", count]
            : [cursor, "MATCH", pattern, "COUNT", count, "TYPE", type];
        var response = await primary.ExecuteAsync(database, "SCAN", args, CommandFlags.DemandMaster).ConfigureAwait(false);
        return ((RedisResult[]?)response)!;
    }

    public static async Task<SideScanPage> PageAsync(IServer primary, IDatabase raw, MoveScan scan, string cursor, int count, bool typed, CancellationToken cancellationToken)
    {
        var reply = await ReadAsync(primary, raw.Database, cursor, scan.Pattern, count, typed && scan.Kind.HasValue ? scan.RedisType : null)
            .WaitAsync(cancellationToken).ConfigureAwait(false);
        var keys = ((RedisKey[]?)reply[1])!;
        if (!typed && scan.Kind.HasValue && keys.Length > 0)
        {
            var wanted = scan.Kind == KeyMoveKind.Hash ? RedisType.Hash : RedisType.String;
            keys = await FilterAsync(raw, keys, wanted, cancellationToken).ConfigureAwait(false);
        }

        return new SideScanPage(((string?)reply[0])!, keys);
    }

    private static async Task<RedisKey[]> FilterAsync(IDatabase raw, RedisKey[] keys, RedisType wanted, CancellationToken cancellationToken)
    {
        var matched = new List<RedisKey>();
        foreach (var batch in keys.Chunk(TypeBatchSize))
        {
            cancellationToken.ThrowIfCancellationRequested();
            var types = await Task.WhenAll(batch.Select(key => raw.KeyTypeAsync(key, CommandFlags.DemandMaster)))
                .WaitAsync(cancellationToken).ConfigureAwait(false);
            for (var i = 0; i < batch.Length; i++)
            {
                if (types[i] == wanted)
                {
                    matched.Add(batch[i]);
                }
            }
        }

        return [.. matched];
    }
}
