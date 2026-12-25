using System.Text;

namespace UiPath.Caching.Redis;

internal sealed partial class RedisCache
{
    private const string NoSlotMap = "A cluster node gave no slot map, so the keys of the cache cannot all be listed.";

    private const string SlotsNotHeld = "The connected primaries do not hold every slot, so the keys of the cache cannot all be listed.";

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

        var slotMaps = ClusterServers.SlotMaps(primaries, TopologyReader);
        if (slotMaps is null || !ClusterServers.HoldEverySlot(primaries, slotMaps))
        {
            (primaries, slotMaps) = await RefreshedLayoutAsync(slotMaps, token).ConfigureAwait(false);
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

    private static string Refusal(List<IReadOnlyList<SlotRangeOwner>>? slotMaps) => slotMaps is null ? NoSlotMap : SlotsNotHeld;

    private static RedisConnectionException Unlistable(string message, Exception? cause = null) =>
        new(ConnectionFailureType.UnableToConnect, CommandFlags.DemandMaster, message, cause);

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

    // The client re-reads the configuration of a server outside its connection string only when it reconnects to it, so a cached map can be long out of date.
    private async Task<(List<IServer> Primaries, List<IReadOnlyList<SlotRangeOwner>> SlotMaps)> RefreshedLayoutAsync(List<IReadOnlyList<SlotRangeOwner>>? slotMaps, CancellationToken token)
    {
        if (BackingConnector is RedisConnector connector)
        {
            var multiplexer = Database.Multiplexer;
            var refresh = connector.RefreshClusterConfigurationsAsync(multiplexer);
            // A cancelled clear stops waiting, and the refresh goes on for the others.
            refresh.Forget();
            ClusterRefresh refreshed;
            try
            {
                refreshed = await refresh.WaitAsync(token).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !token.IsCancellationRequested)
            {
                throw Unlistable(Refusal(slotMaps), ex);
            }

            var primaries = ClusterServers.Primaries(connector, multiplexer);
            slotMaps = ClusterServers.SlotMaps(primaries, TopologyReader);
            // Asked after the reads: a reconnect or a newer configuration would leave the refresh judging a layout other than the one scanned.
            if (slotMaps is not null
                && ClusterServers.RefreshedMapsHoldEverySlot(primaries, refreshed.Read, TopologyReader)
                && ReferenceEquals(Database.Multiplexer, multiplexer)
                && ClusterServers.StillAsRefreshed(multiplexer.GetServers(), refreshed, TopologyReader))
            {
                return (primaries, slotMaps);
            }
        }

        throw Unlistable(Refusal(slotMaps));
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
