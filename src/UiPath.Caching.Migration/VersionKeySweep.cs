using System.Text;
using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration;

/// <summary>The sweep a router Clear runs over the keys of a cache's other versions: SCAN in pages on every primary, then UNLINK in batches, one slot per command on a cluster, as the key move Clear deletes.</summary>
/// <param name="prefix">The prefix the connector puts on every key, as text: the scan looks under it and strips it, and the delete puts it back on a bare database.</param>
internal sealed class VersionKeySweep(IRedisConnector connector, string prefix, TimeProvider time, int batchSize = 512) : IVersionSweep
{
    private static readonly TimeSpan RetryDelay = TimeSpan.FromSeconds(1);
    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    /// <summary>Resolves the connector's prefix once, when the library starts, so a prefix no pattern can carry fails the start rather than a later Clear.</summary>
    /// <param name="configuredPrefix">The configured key prefix; the prefix the connector's database prepends wins, as for the format inventory.</param>
    /// <exception cref="InvalidOperationException">The connector's prefix is not UTF-8 text.</exception>
    public static async Task<VersionKeySweep> CreateAsync(IRedisConnector connector, string configuredPrefix, TimeProvider time, CancellationToken cancellationToken)
    {
        await connector.ConnectAsync(cancellationToken).ConfigureAwait(false);
        var prefix = PrefixText(await ConnectorKeyPrefix.ResolveBytesAsync(connector.Database, configuredPrefix).AsTask().WaitAsync(cancellationToken).ConfigureAwait(false));
        return new VersionKeySweep(connector, prefix, time);
    }

    public async Task<long> SweepAsync(string pattern, Func<string, bool> owned, CancellationToken cancellationToken)
    {
        await connector.ConnectAsync(cancellationToken).ConfigureAwait(false);
        var database = connector.Database;
        var mux = database.Multiplexer;
        var cluster = mux.GetServers().Any(s => s.ServerType == ServerType.Cluster);
        var scanner = new MasterScanner(connector.GetPrimaries, new MultiplexerTopology(mux, prefix, true, connector.Version, time: time), database.Database, prefix, time, RetryDelay);
        var bare = mux.GetDatabase(database.Database);
        var data = prefix.Length == 0 ? bare : bare.WithKeyPrefix(prefix);

        async Task<long> Pass(IAsyncEnumerable<string> keys)
        {
            long removed = 0;
            var batch = new List<string>(batchSize);
            await foreach (var key in keys.WithCancellation(cancellationToken).ConfigureAwait(false))
            {
                if (!owned(key))
                {
                    continue;
                }

                batch.Add(key);
                if (batch.Count >= batchSize)
                {
                    removed += await UnlinkAsync(data, prefix, batch, cluster).ConfigureAwait(false);
                    batch.Clear();
                }
            }

            if (batch.Count > 0)
            {
                removed += await UnlinkAsync(data, prefix, batch, cluster).ConfigureAwait(false);
            }

            return removed;
        }

        return await scanner.RunAsync([pattern], Pass, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>The connector's prefix as text for the scan pattern, as the format inventory reads it.</summary>
    /// <exception cref="InvalidOperationException">The prefix is not UTF-8 text, so no pattern can find the keys under it.</exception>
    internal static string PrefixText(byte[] prefix)
    {
        try
        {
            return StrictUtf8.GetString(prefix);
        }
        catch (DecoderFallbackException ex)
        {
            throw new InvalidOperationException("The connector's key prefix is not UTF-8 text, so the keys of the other versions cannot be looked for with a pattern and the Clear cannot remove them.", ex);
        }
    }

    // A cluster takes one slot per command; elsewhere one command carries the whole batch.
    private static async Task<long> UnlinkAsync(IDatabase data, string prefix, List<string> batch, bool cluster)
    {
        var groups = cluster ? batch.GroupBy(key => HashSlot.Of(prefix, key)).Select(g => g.ToArray()).ToArray() : [batch.ToArray()];
        var results = await Task.WhenAll(groups.Select(keys => data.ExecuteAsync("UNLINK", [.. keys.Select(k => (object)(RedisKey)k)], CommandFlags.DemandMaster))).ConfigureAwait(false);
        return results.Sum(r => (long)r);
    }
}
