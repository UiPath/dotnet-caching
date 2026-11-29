using System.Runtime.CompilerServices;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>SCAN on every master through the server API, which does not apply the connector prefix: the pattern starts with it and each result has it stripped.</summary>
/// <remarks>A key that several patterns match is returned once, under the first of them. A scan needs every slot owned by a connected master and no change of ownership while it ran, otherwise it is repeated, and it fails when that never settles.</remarks>
internal sealed class MasterScanner(Func<IEnumerable<IServer>> servers, IStateTopology topology, int database, string connectorPrefix, TimeProvider time, TimeSpan retryDelay, int pageSize = 500, int attempts = 3)
{
    private const CommandFlags Master = CommandFlags.DemandMaster;

    /// <summary>Runs <paramref name="consume"/> over the keys of every master; its result is the one of the attempt in which the slot map did not change.</summary>
    /// <param name="consume">Called afresh for each attempt, so it must start from empty state.</param>
    public async Task<T> RunAsync<T>(IReadOnlyList<string> patterns, Func<IAsyncEnumerable<string>, Task<T>> consume, CancellationToken cancellationToken)
    {
        for (var attempt = 0; attempt < attempts; attempt++)
        {
            if (attempt > 0)
            {
                // A slot map that is still moving needs time; the next read may then come from a node that has caught up.
                await Task.Delay(retryDelay, time, cancellationToken).ConfigureAwait(false);
            }

            var before = await topology.ReadLayoutAsync(cancellationToken).ConfigureAwait(false);
            if (before.Unsettled.Count == 0)
            {
                var owners = OwnersOf(before);
                var result = await consume(KeysAsync(owners, patterns, cancellationToken)).ConfigureAwait(false);
                var after = await topology.ReadLayoutAsync(cancellationToken).ConfigureAwait(false);
                if (after.Unsettled.Count == 0 && after.MovedSince(before, Enumerable.Range(0, HashSlot.Count)).Count == 0)
                {
                    return result;
                }
            }
        }

        throw new RedisException($"The slot map kept changing through {attempts} scans, so no scan of every master could be trusted.");
    }

    internal static string EscapeGlob(string text)
    {
        if (text.AsSpan().IndexOfAny("\\*?[]") < 0)
        {
            return text;
        }

        var escaped = new System.Text.StringBuilder(text.Length + 4);
        foreach (var c in text)
        {
            if (c is '\\' or '*' or '?' or '[' or ']')
            {
                escaped.Append('\\');
            }

            escaped.Append(c);
        }

        return escaped.ToString();
    }

    private static int[][] EarlierOverlaps(IReadOnlyList<string> patterns) =>
        [.. patterns.Select((pattern, i) => Enumerable.Range(0, i).Where(j => GlobPatterns.MayOverlap(patterns[j], pattern)).ToArray())];

    // Every slot must have a master, and each master a connected server: a shard that is down is an unavailable owner, never an empty one.
    private IReadOnlyList<IServer> OwnersOf(ClusterLayout layout)
    {
        var covered = layout.Masters.SelectMany(static (MasterLayout m) => m.Slots).Sum(static (SlotRange r) => r.To - r.From + 1);
        if (covered != HashSlot.Count)
        {
            throw new RedisException($"The masters own {covered} of {HashSlot.Count} slots, so a scan of them would miss keys.");
        }

        var connected = servers().Where(s => s.IsConnected && !s.IsReplica).ToArray();
        return [.. layout.Masters.Select(m => connected.FirstOrDefault(s => EndPointMatch.Same(s.EndPoint, m.Endpoint)) ?? throw new RedisException($"The master {m.Endpoint} is not connected, so its keys cannot be scanned."))];
    }

    private async IAsyncEnumerable<string> KeysAsync(IReadOnlyList<IServer> masters, IReadOnlyList<string> patterns, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        // A key is returned under the first pattern that matches it, so no set of seen keys is held; only patterns that can overlap an earlier one pay for the check.
        var earlier = EarlierOverlaps(patterns);
        foreach (var server in masters)
        {
            for (var i = 0; i < patterns.Count; i++)
            {
                await foreach (var key in server.KeysAsync(database, EscapeGlob(connectorPrefix) + patterns[i], pageSize, 0, 0, Master).WithCancellation(cancellationToken).ConfigureAwait(false))
                {
                    if (AcceptKey(key, patterns, earlier[i]) is { } logical)
                    {
                        yield return logical;
                    }
                }
            }
        }
    }

    private string? AcceptKey(RedisKey key, IReadOnlyList<string> patterns, int[] earlier)
    {
        var text = (string?)key;
        if (text is null || !text.StartsWith(connectorPrefix, StringComparison.Ordinal))
        {
            return null;
        }

        var logical = text[connectorPrefix.Length..];
        return earlier.Any(j => GlobPatterns.Matches(patterns[j], logical)) ? null : logical;
    }
}
