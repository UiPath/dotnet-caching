using System.Text;

namespace UiPath.Caching.Redis;

internal sealed partial class RedisCache
{
    private static readonly UTF8Encoding StrictKeyText = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    /// <summary>How the cluster configuration is read; null reads the client's own.</summary>
    internal IClusterTopologyReader? TopologyReader { get; set; }

    public async ValueTask ClearAsync<T>(string namePrefix, CancellationToken token)
    {
        ArgumentException.ThrowIfNullOrEmpty(namePrefix);
        var removed = true;
        await foreach (var names in ScanNamesAsync(namePrefix, token).ConfigureAwait(false))
        {
            removed &= await RemoveAsync<T>(names, token).ConfigureAwait(false);
        }

        if (!removed)
        {
            throw new InvalidOperationException($"Not every key that starts with '{namePrefix}' was removed; the failure is in the log.");
        }
    }

    public async IAsyncEnumerable<CacheKey[]> ScanNamesAsync(string namePrefix, [EnumeratorCancellation] CancellationToken token)
    {
        ArgumentException.ThrowIfNullOrEmpty(namePrefix);

        // A connector lists no primary until it has connected.
        await EnsureConnectedAsync(_read, token).ConfigureAwait(false);
        var primaries = ClusterServers.Primaries(BackingConnector, Database.Multiplexer);
        if (primaries.Count == 0)
        {
            throw Unlistable("No Redis primary is connected, so the keys of the cache cannot be listed.");
        }

        var slotMaps = ClusterServers.SlotMaps(primaries, TopologyReader)
            ?? throw Unlistable("A cluster node gave no slot map, so the keys of the cache cannot all be listed.");
        if (!ClusterServers.HoldEverySlot(primaries, slotMaps))
        {
            throw Unlistable("The connected primaries do not hold every slot, so the keys of the cache cannot all be listed.");
        }

        var database = Database.Database;
        var connectorPrefix = await ScanPrefixAsync(token).ConfigureAwait(false);
        var keyspace = KeyspaceOf(namePrefix);
        var patterns = keyspace.ScanPatterns(connectorPrefix);
        foreach (var primary in primaries)
        {
            foreach (var pattern in patterns)
            {
                ulong cursor = 0;
                do
                {
                    (cursor, var keys) = await FormatInventory.ScanPageAsync(primary, database, pattern, "string", cursor, FormatInventory.ScanCount, token).ConfigureAwait(false);

                    // COUNT is a hint, so one reply can hold more than a page.
                    foreach (var page in NamesOf(keys, keyspace, connectorPrefix).Chunk(FormatInventory.ScanCount))
                    {
                        yield return page;
                    }
                }
                while (cursor != 0);
            }
        }

        ThrowIfServersChanged(primaries, slotMaps);
    }

    private static RedisConnectionException Unlistable(string message) =>
        new(ConnectionFailureType.UnableToConnect, CommandFlags.DemandMaster, message);

    private static IEnumerable<CacheKey> NamesOf(RedisKey[] keys, FactoryCacheKeyspace keyspace, string connectorPrefix)
    {
        foreach (var key in keys)
        {
            if (keyspace.TryGetName(key.ToString(), connectorPrefix, out var name))
            {
                yield return CacheKey.Verbatim(name);
            }
        }
    }

    // Asked of the connector itself: a probe that fails must not leave the scan behind a prefix the keys do not have.
    private async Task<string> ScanPrefixAsync(CancellationToken token)
    {
        if (!ConnectorKeyPrefix.TryRead(Database, out var prefix))
        {
            prefix = await ConnectorKeyPrefix.EchoAsync(Database).WaitAsync(token).ConfigureAwait(false)
                ?? throw Unlistable("The connector did not answer which key prefix it adds, so the keys of the cache cannot be listed.");
            if (prefix.Length == 0)
            {
                prefix = Encoding.UTF8.GetBytes(ConfiguredKeyPrefix);
            }
        }

        return StrictKeyText.GetString(prefix);
    }

    // A slot that moved to a server already scanned, or a primary that joined or left, can hold keys that no page listed.
    private void ThrowIfServersChanged(List<IServer> primaries, List<IReadOnlyList<SlotRangeOwner>> slotMaps)
    {
        var after = ClusterServers.Primaries(BackingConnector, Database.Multiplexer);
        if (ClusterServers.SlotMaps(after, TopologyReader) is not { } mapsAfter || !ClusterServers.SameLayout(primaries, slotMaps, after, mapsAfter))
        {
            throw Unlistable("The servers changed during the clear, so some keys may remain.");
        }
    }

    private FactoryCacheKeyspace KeyspaceOf(string namePrefix)
    {
        try
        {
            return FactoryCacheKeyspace.Of(namePrefix, namePrefix, _redisKeyStrategy);
        }
        catch (InvalidOperationException)
        {
            throw new NotSupportedException("The cache cannot be cleared: its Redis key format does not let its keys be found by prefix.");
        }
    }
}
