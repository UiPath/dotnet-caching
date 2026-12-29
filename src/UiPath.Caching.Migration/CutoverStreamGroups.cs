using UiPath.Caching.Negotiation;

namespace UiPath.Caching.Migration;

/// <summary>Reads a stream's consumer groups for the cutover gate. From Redis 7.2 a consumer's idle time counts every read attempt. Before it only a delivery resets the idle time, so there a group that is idle past the window still counts as read now while it may be reading (<see cref="UndeliveredWait"/>). A group costs a call only when it has a consumer, and the stream one more only when a group of it is idle past the window on such a server.</summary>
internal sealed class CutoverStreamGroups(Func<CancellationToken, ValueTask<IDatabase>> database, UndeliveredWait undelivered, TimeSpan window) : IStreamGroupSource
{
    private const string NoGroup = "NOGROUP";
    private const string NoSuchKey = "no such key";

    private static readonly Version IdleCountsAttempts = new(7, 2);

    private StreamRead? _read;

    public Func<IDatabase, bool> CountsAttempts { get; init; } = PrimariesCountAttempts;

    /// <summary>True when every primary is known to count read attempts; one whose version cannot be read may be older.</summary>
    public static bool PrimariesCountAttempts(IDatabase db)
    {
        var primaries = 0;
        foreach (var server in ClusterServers.Nodes(db.Multiplexer.GetServers()))
        {
            if (server.IsReplica)
            {
                continue;
            }

            if (!server.IsConnected || server.Version < IdleCountsAttempts)
            {
                return false;
            }

            primaries++;
        }

        return primaries > 0;
    }

    public async Task<IReadOnlyList<string>> GroupsAsync(RedisKey stream, CancellationToken cancellationToken)
    {
        var db = await database(cancellationToken).ConfigureAwait(false);
        try
        {
            var groups = await db.StreamGroupInfoAsync(stream, CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
            var names = new string[groups.Length];
            for (var index = 0; index < groups.Length; index++)
            {
                names[index] = groups[index].Name;
            }

            var read = new StreamRead(stream, groups, CountsAttempts(db));
            _read = read;
            if (!read.CountsAttempts)
            {
                undelivered.Keep(stream, names);
            }

            return names;
        }
        catch (RedisServerException ex) when (ex.Message.Contains(NoSuchKey, StringComparison.OrdinalIgnoreCase))
        {
            return [];
        }
    }

    public async Task<TimeSpan?> IdleAsync(RedisKey stream, string group, CancellationToken cancellationToken)
    {
        // What the stream's groups were just read as: a group with no consumer has no reader to look up.
        var read = _read is { } last && last.Stream == stream ? last : null;
        var listed = read?.Find(group);
        if (listed is { ConsumerCount: 0 })
        {
            return null;
        }

        var db = await database(cancellationToken).ConfigureAwait(false);
        try
        {
            var consumers = await db.StreamConsumerInfoAsync(stream, group, CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
            if (consumers.Length == 0)
            {
                return null;
            }

            var idle = TimeSpan.FromMilliseconds(consumers.Min(consumer => consumer.IdleTimeInMilliseconds));
            if (idle <= window || read is null || read.CountsAttempts)
            {
                return idle;
            }

            var lastEntryId = await read.LastEntryIdAsync(db, cancellationToken).ConfigureAwait(false);
            return undelivered.MayRead(stream, group, listed?.LastDeliveredId, lastEntryId) ? TimeSpan.Zero : idle;
        }
        catch (RedisServerException ex) when (ex.Message.Contains(NoGroup, StringComparison.OrdinalIgnoreCase) || ex.Message.Contains(NoSuchKey, StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }
    }

    // What the last read of a stream's groups found, for the idle times that are asked next.
    private sealed class StreamRead(RedisKey stream, StreamGroupInfo[] groups, bool countsAttempts)
    {
        private bool _lastEntryRead;
        private string? _lastEntryId;

        public RedisKey Stream { get; } = stream;

        public bool CountsAttempts { get; } = countsAttempts;

        public StreamGroupInfo? Find(string group)
        {
            foreach (var listed in groups)
            {
                if (listed.Name == group)
                {
                    return listed;
                }
            }

            return null;
        }

        // The id of the last entry the stream still holds, null with none: the last generated id outlives the entries that were trimmed, and those are never delivered. It is read once, and only for a group that is idle past the window.
        public async ValueTask<string?> LastEntryIdAsync(IDatabase db, CancellationToken cancellationToken)
        {
            if (!_lastEntryRead)
            {
                var info = await db.StreamInfoAsync(Stream, CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
                _lastEntryId = info.Length == 0 || info.LastEntry.IsNull ? null : info.LastEntry.Id.ToString();
                _lastEntryRead = true;
            }

            return _lastEntryId;
        }
    }
}
