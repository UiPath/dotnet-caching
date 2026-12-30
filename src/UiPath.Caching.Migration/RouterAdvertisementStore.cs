using System.Globalization;
using UiPath.Caching.Negotiation;

namespace UiPath.Caching.Migration;

/// <summary>Router entries in the node hash, in its <c>{server ms}|{text}</c> layout, stamped and aged by the server's clock.</summary>
internal sealed class RouterAdvertisementStore(Func<CancellationToken, ValueTask<IDatabase>> database, RedisKey key)
{
    private const char StampSeparator = '|';

    private volatile bool _scriptsRefused;
    private Task<IDatabase>? _acquiring;

    public RedisKey Key { get; } = key;

    /// <summary>Every field of the hash with its age; one with no readable stamp is kept with no text and the greatest age, as it still names a node.</summary>
    public static IReadOnlyList<NodeEntry> EveryField(long now, HashEntry[] entries) =>
    [
        .. entries.Select(entry => TryStamped(entry, out var stamp, out var body)
            ? new NodeEntry(((string?)entry.Name)!, body, TimeSpan.FromMilliseconds(Math.Max(0, now - stamp)))
            : new NodeEntry(((string?)entry.Name)!, string.Empty, TimeSpan.MaxValue)),
    ];

    public async Task WriteAsync(string field, RouterAdvertisement advertisement, CancellationToken cancellationToken)
    {
        var db = await AcquireAsync(cancellationToken).ConfigureAwait(false);
        var text = advertisement.Encode();
        if (!_scriptsRefused)
        {
            try
            {
                await db.ScriptEvaluateAsync(NodeListStore.WriteScript, [Key], [field, text], CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (Exception ex) when (NodeListStore.IsScriptRefusal(ex))
            {
                _scriptsRefused = true;
            }
        }

        var now = await ServerMillisecondsAsync(db, cancellationToken).ConfigureAwait(false);
        await db.HashSetAsync(Key, field, string.Create(CultureInfo.InvariantCulture, $"{now}{StampSeparator}{text}"), flags: CommandFlags.DemandMaster)
            .WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Every router entry with its age; library advertisements and entries that do not parse are left out.</summary>
    public async Task<IReadOnlyList<(string Field, RouterAdvertisement Advertisement, TimeSpan Age, long Stamp)>> ReadAsync(CancellationToken cancellationToken)
    {
        var (entries, now) = await ReadEntriesAsync(cancellationToken).ConfigureAwait(false);
        var result = new List<(string, RouterAdvertisement, TimeSpan, long)>();
        foreach (var entry in entries)
        {
            if (TryStamped(entry, out var stamp, out var body) && RouterAdvertisement.TryParse(body, out var advertisement))
            {
                result.Add((((string?)entry.Name)!, advertisement, TimeSpan.FromMilliseconds(Math.Max(0, now - stamp)), stamp));
            }
        }

        return result;
    }

    /// <summary>Every field of the hash as <see cref="EveryField"/> keeps it, for a reader that does not go by the age: no server time is read, so every age is zero or the greatest.</summary>
    public async Task<IReadOnlyList<NodeEntry>> ReadEveryFieldAsync(CancellationToken cancellationToken)
    {
        var db = await AcquireAsync(cancellationToken).ConfigureAwait(false);
        return EveryField(0, await db.HashGetAllAsync(Key, CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false));
    }

    /// <summary>Every field of the hash, library advertisements included, with its server-stamped age; a field with no readable stamp is left out.</summary>
    public async Task<IReadOnlyList<NodeEntry>> ReadAllAsync(CancellationToken cancellationToken)
    {
        var (entries, now) = await ReadEntriesAsync(cancellationToken).ConfigureAwait(false);
        var result = new List<NodeEntry>(entries.Length);
        foreach (var entry in entries)
        {
            if (TryStamped(entry, out var stamp, out var body))
            {
                result.Add(new NodeEntry(((string?)entry.Name)!, body, TimeSpan.FromMilliseconds(Math.Max(0, now - stamp))));
            }
        }

        return result;
    }

    public async Task<bool> HoldsAsync(string field, CancellationToken cancellationToken)
    {
        var db = await AcquireAsync(cancellationToken).ConfigureAwait(false);
        return await db.HashExistsAsync(Key, field, CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task RemoveAsync(string field, CancellationToken cancellationToken)
    {
        var db = await AcquireAsync(cancellationToken).ConfigureAwait(false);
        await db.HashDeleteAsync(Key, field, CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Acquires the database under the caller's token, as the entry reads and writes do.</summary>
    public Task<IDatabase> DatabaseAsync(CancellationToken cancellationToken) => AcquireAsync(cancellationToken);

    /// <summary>Removes an entry only while it still holds the stamp it was read with, so a router that wrote again in between keeps its entry.</summary>
    public async Task PruneAsync(IReadOnlyCollection<(string Field, long Stamp)> stale, CancellationToken cancellationToken)
    {
        if (stale.Count == 0)
        {
            return;
        }

        var db = await AcquireAsync(cancellationToken).ConfigureAwait(false);
        if (!_scriptsRefused)
        {
            try
            {
                RedisValue[] arguments = [.. stale.SelectMany(s => new RedisValue[] { s.Field, s.Stamp.ToString(CultureInfo.InvariantCulture) })];
                await db.ScriptEvaluateAsync(NodeListStore.PruneScript, [Key], arguments, CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (Exception ex) when (NodeListStore.IsScriptRefusal(ex))
            {
                _scriptsRefused = true;
            }
        }

        // Without a script the compare and the delete are two commands; a router that writes between them loses its entry until its next write.
        foreach (var (field, stamp) in stale)
        {
            var held = (string?)await db.HashGetAsync(Key, field, CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
            if (held is not null && held.StartsWith(stamp.ToString(CultureInfo.InvariantCulture) + StampSeparator, StringComparison.Ordinal))
            {
                await db.HashDeleteAsync(Key, field, CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private static bool TryStamped(HashEntry entry, out long stamp, out string body)
    {
        var text = (string?)entry.Value;
        var separator = text?.IndexOf(StampSeparator, StringComparison.Ordinal) ?? -1;
        if (separator > 0 && long.TryParse(text![..separator], NumberStyles.None, CultureInfo.InvariantCulture, out stamp))
        {
            body = text[(separator + 1)..];
            return true;
        }

        stamp = 0;
        body = string.Empty;
        return false;
    }

    private static async Task<long> ServerMillisecondsAsync(IDatabase db, CancellationToken cancellationToken)
    {
        var time = (RedisResult[]?)await db.ExecuteAsync("TIME", [], CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
        return ((long)time![0] * 1000) + ((long)time[1] / 1000);
    }

    private async Task<(HashEntry[] Entries, long Now)> ReadEntriesAsync(CancellationToken cancellationToken)
    {
        var db = await AcquireAsync(cancellationToken).ConfigureAwait(false);
        var now = await ServerMillisecondsAsync(db, cancellationToken).ConfigureAwait(false);
        var entries = await db.HashGetAllAsync(Key, CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
        return (entries, now);
    }

    /// <summary>One acquisition at a time: a caller that stops waiting leaves it running, retained and with its fault observed, for the next caller to reuse.</summary>
    private async Task<IDatabase> AcquireAsync(CancellationToken cancellationToken)
    {
        var pending = Volatile.Read(ref _acquiring);
        if (pending is null || pending.IsCompleted)
        {
            var started = Task.Run(() => database(cancellationToken).AsTask(), CancellationToken.None);
            started.Forget();
            pending = Interlocked.CompareExchange(ref _acquiring, started, pending) == pending ? started : Volatile.Read(ref _acquiring)!;
        }

        var acquired = await pending.WaitAsync(cancellationToken).ConfigureAwait(false);
        cancellationToken.ThrowIfCancellationRequested();
        return acquired;
    }
}
