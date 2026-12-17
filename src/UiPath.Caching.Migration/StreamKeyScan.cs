using System.Buffers;
using System.Text;

namespace UiPath.Caching.Migration;

/// <summary>Finds the application's stream keys with SCAN on every primary at once, by the pattern its stream maintainer uses, and returns them as they are stored, byte for byte, so <paramref name="database"/> must add no prefix (<see cref="Unprefixed"/>). The pattern is sent byte for byte too; null is no pattern. A primary that is down, a cluster with no primary to ask, or a failed scan, throws, so a partial list never stands for the whole; a scan that fails stops the scans of the other primaries.</summary>
internal sealed class StreamKeyScan(Func<CancellationToken, ValueTask<IDatabase>> database, RedisValue pattern, Func<CancellationToken, ValueTask<string>> storedPrefix)
{
    /// <summary>The stream name the derived pattern is the key of.</summary>
    public const string AnyName = "*";

    /// <summary>A second stream name, which shows where a key carries its name: the keys of the two names differ there and nowhere else.</summary>
    public const string OtherName = "?";

    // Ten times the maintainer's page: a listing is a tenth of the calls, and each is still short.
    private const int PageSize = 1000;
    private const byte Escape = (byte)'\\';
    private const byte Any = (byte)'*';
    private const byte Other = (byte)'?';

    // What SCAN MATCH reads as other than itself.
    private static readonly SearchValues<byte> Glob = SearchValues.Create("*?[]\\"u8);

    /// <summary>True for a pattern that names the keys before the stored prefix, as the maintainer derives it: it goes under the prefix, matched as it is written. A pattern that is given is taken as written.</summary>
    public bool Derived { get; init; }

    /// <summary>True for a key strategy whose keys do not carry the stream name as it is written, so no pattern names its streams: the listing fails, and the gate stays closed, until a pattern is given.</summary>
    public bool Unnamed { get; init; }

    /// <summary>True when the pattern names the application's own streams only, as one derived from its <c>KeyNamespace</c> does; a pattern that is given, or derived from a key strategy of its own, may name anyone's.</summary>
    public bool OwnPattern { get; init; }

    /// <summary>The streams of the topics that have a key strategy of their own, as the application names them. No pattern names them, so each is looked up under the stored prefix.</summary>
    public IReadOnlyList<StreamKey> TopicKeys { get; init; } = [];

    /// <summary>The database without the key prefix a connector's own adds, so a key is read as it is stored, wherever it lies.</summary>
    public static IDatabase Unprefixed(IDatabase database) => database.Multiplexer.GetDatabase(database.Database);

    /// <summary>The pattern for every stream name, from a key strategy's keys for <see cref="AnyName"/> and <see cref="OtherName"/>, byte for byte: the name is where the two differ, and every other byte, before it and after it, is matched as it is written. Keys that do not differ are one stream, matched as it is written. Null when they differ by more than the name: the key does not carry it as it is written, so no pattern names the streams.</summary>
    public static byte[]? NamePattern(RedisKey any, RedisKey other)
    {
        ReadOnlySpan<byte> key = (byte[]?)any ?? [];
        ReadOnlySpan<byte> twin = (byte[]?)other ?? [];
        if (key.Length != twin.Length)
        {
            return null;
        }

        var names = new List<byte>(key.Length + 4);
        for (var index = 0; index < key.Length; index++)
        {
            var named = key[index] != twin[index];
            if (named && (key[index] != Any || twin[index] != Other))
            {
                return null;
            }

            Append(names, key[index], literal: !named);
        }

        return [.. names];
    }

    /// <summary>The bytes as a pattern that matches them and nothing else.</summary>
    public static byte[] Literal(ReadOnlySpan<byte> text)
    {
        if (text.IndexOfAny(Glob) < 0)
        {
            return text.ToArray();
        }

        var literal = new List<byte>(text.Length + 4);
        foreach (var value in text)
        {
            Append(literal, value, literal: true);
        }

        return [.. literal];
    }

    public async Task<IReadOnlyList<StreamKey>> ScanAsync(CancellationToken cancellationToken)
    {
        if (Unnamed)
        {
            throw new InvalidOperationException("The application's stream key strategy does not put the stream name in the key as it is written, so no pattern names the application's stream keys. Set MaintainerSearchPattern to the pattern of the keys as they are stored.");
        }

        var db = await database(cancellationToken).ConfigureAwait(false);
        var prefix = Derived || TopicKeys.Count > 0 ? await storedPrefix(cancellationToken).ConfigureAwait(false) : string.Empty;
        var found = new HashSet<RedisKey>();
        if (!pattern.IsNull)
        {
            await ScanAsync(db, Derived ? Under(prefix) : pattern, found, cancellationToken).ConfigureAwait(false);
        }

        var keys = new Dictionary<RedisKey, bool>(found.Count + TopicKeys.Count);
        foreach (var key in found)
        {
            keys[key] = OwnPattern;
        }

        foreach (var topic in TopicKeys)
        {
            var stored = new RedisKey(prefix).Append(topic.Key);
            if (keys.TryGetValue(stored, out var own))
            {
                // A topic's stream that the pattern named too is the application's own when either says so.
                keys[stored] = own || topic.Own;
            }
            else if (await db.KeyTypeAsync(stored, CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false) == RedisType.Stream)
            {
                keys[stored] = topic.Own;
            }
        }

        return [.. keys.Select(static key => new StreamKey(key.Key, key.Value))];
    }

    private static void Append(List<byte> pattern, byte value, bool literal)
    {
        if (literal && Glob.Contains(value))
        {
            pattern.Add(Escape);
        }

        pattern.Add(value);
    }

    private static async Task ScanAsync(IDatabase db, RedisValue match, HashSet<RedisKey> found, CancellationToken cancellationToken)
    {
        var servers = db.Multiplexer.GetServers();
        var primaries = ClusterServers.Nodes(servers).Where(static server => !server.IsReplica).ToList();
        if (primaries.Exists(static server => !server.IsConnected))
        {
            throw new InvalidOperationException("A primary is not connected, so the application's stream keys cannot be listed.");
        }

        if (primaries.Count == 0)
        {
            // A scan that the client routes is answered by one shard, so on a cluster it lists a part of the keys.
            if (Array.Exists(servers, static server => server.ServerType == ServerType.Cluster))
            {
                throw new InvalidOperationException("No primary of the cluster is known, so the application's stream keys cannot be listed.");
            }

            found.UnionWith(await ScanAsync((command, arguments) => db.ExecuteAsync(command, arguments, CommandFlags.DemandMaster), match, cancellationToken).ConfigureAwait(false));
            return;
        }

        await ScanPrimariesAsync(db, primaries, match, found, cancellationToken).ConfigureAwait(false);
    }

    private static async Task<List<RedisKey>> ScanAsync(Func<string, object[], Task<RedisResult>> execute, RedisValue match, CancellationToken cancellationToken)
    {
        var found = new List<RedisKey>();
        var cursor = "0";
        do
        {
            cancellationToken.ThrowIfCancellationRequested();
            var page = await execute("SCAN", [cursor, "MATCH", match, "COUNT", PageSize, "TYPE", "stream"]).WaitAsync(cancellationToken).ConfigureAwait(false);
            if (page.IsNull || page.Length != 2)
            {
                throw new InvalidOperationException("SCAN answered with a page this reader does not know.");
            }

            cursor = page[0].ToString() ?? "0";
            foreach (var key in (RedisResult[]?)page[1] ?? [])
            {
                // As bytes: a key that is not text is another key once it has been read as text.
                if ((byte[]?)key is { } stored)
                {
                    found.Add(stored);
                }
            }
        }
        while (cursor != "0");

        return found;
    }

    // At once, so a listing takes as long as the slowest shard and not as their sum; one page per primary is in flight. A scan that fails has failed the listing, so the others are stopped and not run to their end, and its failure is the one that is thrown.
    private static async Task ScanPrimariesAsync(IDatabase db, List<IServer> primaries, RedisValue match, HashSet<RedisKey> found, CancellationToken cancellationToken)
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var scans = primaries.ConvertAll(primary => ScanAsync((command, arguments) => primary.ExecuteAsync(db.Database, command, arguments, CommandFlags.DemandMaster), match, stop.Token));
        try
        {
            await foreach (var scan in Task.WhenEach(scans).WithCancellation(cancellationToken).ConfigureAwait(false))
            {
                found.UnionWith(await scan.ConfigureAwait(false));
            }
        }
        catch
        {
            await stop.CancelAsync().ConfigureAwait(false);
            await ((Task)Task.WhenAll(scans)).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            throw;
        }
    }

    // The derived pattern under the stored prefix, which is matched as it is written.
    private RedisValue Under(string prefix) => (byte[])[.. Literal(Encoding.UTF8.GetBytes(prefix)), .. (byte[]?)pattern ?? []];
}
