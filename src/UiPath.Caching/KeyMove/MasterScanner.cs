using System.Runtime.CompilerServices;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>SCAN on every master through the server API, which does not apply the connector prefix: the pattern starts with it and each result has it stripped.</summary>
internal sealed class MasterScanner(Func<IEnumerable<IServer>> servers, IStateTopology topology, int database, string connectorPrefix, TimeProvider time, TimeSpan retryDelay, int pageSize = 500, int attempts = 3, IScanPace? pace = null)
{
    private const CommandFlags Master = CommandFlags.DemandMaster;

    /// <summary>Runs <paramref name="consume"/> over the keys of every master; its result is the one of the attempt in which the slot map did not change.</summary>
    public Task<T> RunAsync<T>(IReadOnlyList<string> patterns, Func<IAsyncEnumerable<string>, Task<T>> consume, CancellationToken cancellationToken) =>
        RunCoreAsync((Scanner: this, Patterns: patterns, Consume: consume), static (state, primaries, _, token) => state.Consume(state.Scanner.KeysAsync(primaries, state.Patterns, token)), cancellationToken);

    public Task<T> RunOnPrimariesAsync<T>(Func<IReadOnlyList<IServer>, Task<T>> consume, CancellationToken cancellationToken) =>
        RunCoreAsync(consume, static (callback, primaries, _, _) => callback(primaries), cancellationToken, freshLayout: true);

    public Task<T> RunWithLayoutAsync<T>(Func<IReadOnlyList<IServer>, ClusterLayout, Task<T>> consume, CancellationToken cancellationToken, bool checkReplicaNodeList = false) =>
        RunCoreAsync(consume, static (callback, primaries, layout, _) => callback(primaries, layout), cancellationToken, freshLayout: true, checkReplicaNodeList);

    public async Task VerifyInstanceLayoutAsync(ClusterLayout before, CancellationToken cancellationToken)
    {
        var after = await topology.ReadInstanceLayoutAsync(cancellationToken).ConfigureAwait(false);
        if (!after.IsSettledAndComplete() || !SameLayout(before, after))
        {
            throw new InstanceEvidenceException("inventory_layout_changed");
        }
    }

    public async Task<string?> ReadPrimaryInfoAsync(IServer primary, string section, CancellationToken cancellationToken)
    {
        try
        {
            return await primary.InfoRawAsync(section, Master).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisCommandException || ex is RedisServerException serverError && serverError.Message.StartsWith("NOPERM", StringComparison.OrdinalIgnoreCase))
        {
            await using var channel = await topology.OpenAsync(primary.EndPoint, cancellationToken).ConfigureAwait(false);
            var server = channel.StateDatabase.Multiplexer.GetServer(primary.EndPoint);
            return await server.InfoRawAsync(section, Master).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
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

    /// <summary>The next cursor and the keys of one SCAN reply with the connector prefix taken off; a key without the prefix is not the mover's.</summary>
    internal static List<string> ReadScanReply(RedisResult reply, string connectorPrefix, out string cursor)
    {
        var parts = ((RedisResult[]?)reply)!;
        cursor = ((string?)parts[0])!;
        var keys = new List<string>();
        foreach (var raw in ((RedisResult[]?)parts[1])!)
        {
            if ((string?)raw is { } text && text.StartsWith(connectorPrefix, StringComparison.Ordinal))
            {
                keys.Add(text[connectorPrefix.Length..]);
            }
        }

        return keys;
    }

    /// <summary>Waits the pace before a page that continues <paramref name="cursor"/>; the first page of a cursor does not wait.</summary>
    internal ValueTask PaceAsync(string cursor, CancellationToken cancellationToken) =>
        cursor != "0" && pace is not null ? pace.WaitAsync(cancellationToken) : ValueTask.CompletedTask;

    private static int[][] EarlierOverlaps(IReadOnlyList<string> patterns) =>
        [.. patterns.Select((pattern, i) => Enumerable.Range(0, i).Where(j => GlobPatterns.MayOverlap(patterns[j], pattern)).ToArray())];

    private static bool SameLayout(ClusterLayout before, ClusterLayout after) =>
        after.Unsettled.Count == 0 && after.HasSamePrimaryIdentities(before) && after.SamePrimaries(before);

    private static bool SameReplicaNodeList(ClusterLayout before, ClusterLayout after) =>
        before.ReplicaEndpoints is { } known && after.ReplicaEndpoints is { } observed && known.ToHashSet().SetEquals(observed);

    private async Task<T> RunCoreAsync<TState, T>(TState state, Func<TState, IReadOnlyList<IServer>, ClusterLayout, CancellationToken, Task<T>> consume, CancellationToken cancellationToken, bool freshLayout = false, bool checkReplicaNodeList = false)
    {
        for (var attempt = 0; attempt < attempts; attempt++)
        {
            if (attempt > 0)
            {
                // A slot map that is still moving needs time; the next read may then come from a node that has caught up.
                await Task.Delay(retryDelay, time, cancellationToken).ConfigureAwait(false);
            }

            var before = await ReadLayoutAsync().ConfigureAwait(false);
            if (freshLayout ? !before.IsSettledAndComplete() : before.Unsettled.Count != 0)
            {
                continue;
            }

            var result = await consume(state, OwnersOf(before), before, cancellationToken).ConfigureAwait(false);
            var after = await ReadLayoutAsync().ConfigureAwait(false);
            if ((!freshLayout || after.IsSettledAndComplete()) && SameLayout(before, after) &&
                (!checkReplicaNodeList || SameReplicaNodeList(before, after)))
            {
                return result;
            }
        }

        throw new RedisException($"The slot map kept changing through {attempts} scans, so no scan of every master could be trusted.");

        Task<ClusterLayout> ReadLayoutAsync() => freshLayout
            ? topology.ReadInstanceLayoutAsync(cancellationToken, checkReplicaNodeList)
            : topology.ReadLayoutAsync(cancellationToken);
    }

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
                await foreach (var logical in PatternKeysAsync(server, patterns, i, earlier[i], cancellationToken).ConfigureAwait(false))
                {
                    yield return logical;
                }
            }
        }
    }

    private async IAsyncEnumerable<string> PatternKeysAsync(IServer server, IReadOnlyList<string> patterns, int index, int[] earlier, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var glob = EscapeGlob(connectorPrefix) + patterns[index];
        var cursor = "0";
        do
        {
            var page = await PageAsync(server, cursor, glob, cancellationToken).ConfigureAwait(false);
            cursor = ((string?)page[0])!;
            foreach (var key in ((RedisKey[]?)page[1])!)
            {
                if (AcceptKey(key, patterns, earlier) is { } logical)
                {
                    yield return logical;
                }
            }
        }
        while (cursor != "0");
    }

    private async Task<RedisResult[]> PageAsync(IServer server, string cursor, string glob, CancellationToken cancellationToken)
    {
        await PaceAsync(cursor, cancellationToken).ConfigureAwait(false);
        return await SideScan.ReadAsync(server, database, cursor, glob, pageSize, null).WaitAsync(cancellationToken).ConfigureAwait(false);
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
