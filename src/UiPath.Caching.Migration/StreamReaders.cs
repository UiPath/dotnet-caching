using UiPath.Caching.Negotiation;

namespace UiPath.Caching.Migration;

/// <summary>Lists the live consumer groups on the application's stream keys, as the format negotiation does for its own nodes: a group counts while a consumer of it read within the liveness window, and one no consumer ever read counts as nobody. The groups are read once per interval and the stream keys are listed again after <see cref="KeyLifetime"/> or when asked, in a loop of its own and within <see cref="FormatNegotiationOptions.MaxViewAge"/> each.</summary>
internal sealed partial class StreamReaders(
    Func<CancellationToken, Task<IReadOnlyList<StreamKey>>> streamKeys,
    IStreamGroupSource groups,
    FormatNegotiationOptions negotiation,
    TimeProvider clock,
    TimeSpan readInterval,
    IReadOnlyCollection<string> ignored,
    ILogger logger) : IStreamReaders
{
    /// <summary>The longest a list of stream keys is used.</summary>
    public static readonly TimeSpan MaxKeyLifetime = TimeSpan.FromMinutes(5);

    /// <summary>The longest a list that found no stream key is used.</summary>
    public static readonly TimeSpan MaxEmptyKeyLifetime = TimeSpan.FromMinutes(1);

    private const string StackMarker = "?stack=";

    private static readonly Task<TimeSpan?> ReadNow = Task.FromResult<TimeSpan?>(TimeSpan.Zero);

    // The identities of the router's own stacks, which its entry accounts for; a named stack of the application is a node like any other.
    private static readonly string[] RouterStacks =
    [
        StackMarker + Uri.EscapeDataString(RouterServiceCollectionExtensions.StackName),
        StackMarker + Uri.EscapeDataString(RouterServiceCollectionExtensions.SourceStackName),
    ];

    private readonly HashSet<string> _ignored = new(ignored, StringComparer.OrdinalIgnoreCase);
    private IReadOnlyList<StreamKey>? _keys;
    private long _keysAt;
    private long _keysRequest;
    private StreamReaderView? _view;
    private long _requested;
    private Accounted? _accounted;

    public event Action? Changed;

    public TimeSpan PollInterval { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>How long a list of stream keys is used: half of <see cref="FormatNegotiationOptions.UpgradeHold"/> at most, so a stream created after a listing is listed, and its groups read, before a hold that began with that listing can end.</summary>
    public TimeSpan KeyLifetime => Shorter(MaxKeyLifetime, negotiation.UpgradeHold / 2);

    /// <summary>How long a list that found no stream key is used: a stream an older build has yet to create is seen within this, not after <see cref="KeyLifetime"/>.</summary>
    public TimeSpan EmptyKeyLifetime => Shorter(MaxEmptyKeyLifetime, KeyLifetime);

    public TimeSpan MaxKeyAge => negotiation.UpgradeHold;

    public StreamReaderView? View => Volatile.Read(ref _view);

    /// <summary>The start of a group's name up to the end of its stack marker, which the groups of every named stack of one node share (<c>&lt;node&gt;?stack=</c>); empty for a group of no named stack.</summary>
    public static ReadOnlySpan<char> StacksOf(string group)
    {
        var stack = group.IndexOf(StackMarker, StringComparison.OrdinalIgnoreCase);
        return stack < 0 ? default : group.AsSpan(0, stack + StackMarker.Length);
    }

    /// <summary>What <see cref="StacksOf"/> gives for the groups of a node's named stacks: the node's source identity without its query, which a named stack drops from its own, then the stack marker.</summary>
    public static string StacksOfNode(string identity)
    {
        var query = identity.IndexOf('?', StringComparison.Ordinal);
        return string.Concat(query < 0 ? identity : identity.AsSpan(0, query), StackMarker);
    }

    public long ListKeys() => Interlocked.Increment(ref _requested);

    public void Account(HashSet<string> own, HashSet<string> any) => Volatile.Write(ref _accounted, new Accounted(own, any));

    public async Task RunAsync(CancellationToken cancellationToken)
    {
        var last = clock.GetTimestamp();
        var failures = 0;
        var first = true;
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                if (!first)
                {
                    await Task.Delay(PollInterval, clock, cancellationToken).ConfigureAwait(false);
                }

                // A listing that was asked for does not wait for the interval, and one that failed waits for its backoff.
                var wait = failures == 0 ? readInterval : RouterAdvertiser.Backoff(failures, readInterval);
                if (first || clock.GetElapsedTime(last) >= wait || (failures == 0 && Volatile.Read(ref _requested) > _keysRequest))
                {
                    first = false;
                    last = clock.GetTimestamp();
                    await ReadAsync(cancellationToken).ConfigureAwait(false);
                    failures = 0;
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // The backoff runs from the end of the attempt, so one that took long to fail still waits for it.
                failures++;
                last = clock.GetTimestamp();
                LogReadFailed(ex);
            }
        }
    }

    /// <summary>One listing, for one caller at a time; throws when Redis cannot be read or the listing is late, and the last view then stands.</summary>
    public async Task<StreamReaderView> ReadAsync(CancellationToken cancellationToken)
    {
        var requested = Volatile.Read(ref _requested);
        var asked = requested > _keysRequest;
        using var late = new CancellationTokenSource(negotiation.MaxViewAge, clock);
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, late.Token);
        try
        {
            var began = clock.GetTimestamp();
            if (asked || _keys is null || clock.GetElapsedTime(_keysAt, began) >= (_keys.Count == 0 ? EmptyKeyLifetime : KeyLifetime))
            {
                _keys = await streamKeys(limit.Token).WaitAsync(limit.Token).ConfigureAwait(false);
                _keysAt = began;
            }

            var groupsAt = clock.GetTimestamp();
            var (sinceRead, sinceOwnRead) = await LiveAsync(_keys, groupsAt, limit.Token).WaitAsync(limit.Token).ConfigureAwait(false);

            // A request is answered by the groups of the keys listed for it: a listing that fails after its keys lists them again.
            _keysRequest = requested;
            string[] counted = [.. sinceRead.Keys];
            var previous = _view;
            var view = new StreamReaderView(counted, groupsAt, _keysAt, _keysRequest, sinceRead, sinceOwnRead);
            Volatile.Write(ref _view, view);
            if (asked || previous is null || !previous.Groups.SequenceEqual(counted, StringComparer.Ordinal))
            {
                Changed?.Invoke();
            }

            return view;
        }
        catch (OperationCanceledException ex) when (late.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"The application's stream keys and their consumer groups could not be listed within {negotiation.MaxViewAge}.", ex);
        }
    }

    private static bool IsRouterStack(string group) =>
        Array.Exists(RouterStacks, stack => group.EndsWith(stack, StringComparison.OrdinalIgnoreCase));

    private static TimeSpan Shorter(TimeSpan one, TimeSpan other) => one < other ? one : other;

    private static bool IsAccounted(HashSet<string>? accounted, string group)
    {
        if (accounted is null)
        {
            return false;
        }

        var stacks = StacksOf(group);
        return accounted.Contains(group) || (!stacks.IsEmpty && accounted.GetAlternateLookup<ReadOnlySpan<char>>().Contains(stacks));
    }

    private static void Latest(IDictionary<string, TimeSpan> reads, string group, TimeSpan sinceRead)
    {
        if (!reads.TryGetValue(group, out var known) || sinceRead < known)
        {
            reads[group] = sinceRead;
        }
    }

    // Every counted group a consumer read within the window, with its latest read on any of the streams, and on those that are the application's own. An idle time is true when its reply arrives, so the read is placed from then: placed from the listing's start, a read looks older by the time the listing took to reach it.
    private async Task<(SortedDictionary<string, TimeSpan> SinceRead, Dictionary<string, TimeSpan> SinceOwnRead)> LiveAsync(IReadOnlyList<StreamKey> keys, long groupsAt, CancellationToken cancellationToken)
    {
        var live = new SortedDictionary<string, TimeSpan>(StringComparer.Ordinal);
        var own = new Dictionary<string, TimeSpan>(StringComparer.Ordinal);
        var accounted = Volatile.Read(ref _accounted);
        foreach (var stream in keys)
        {
            // On a stream of the application's own only an entry of the application spares a lookup, as only such an entry accounts for the group.
            var spared = accounted?.On(stream);
            foreach (var group in await groups.GroupsAsync(stream.Key, cancellationToken).ConfigureAwait(false))
            {
                if (IsRouterStack(group) || _ignored.Contains(group))
                {
                    continue;
                }

                // A group no consumer ever read from belongs to no running node, so it counts as nobody.
                var idle = await IdleAsync(spared, stream.Key, group, cancellationToken).ConfigureAwait(false);
                if (idle is not { } idleFor || idleFor > negotiation.LivenessWindow)
                {
                    continue;
                }

                var sinceRead = idleFor - clock.GetElapsedTime(groupsAt);
                Latest(live, group, sinceRead);
                if (stream.Own)
                {
                    Latest(own, group, sinceRead);
                }
            }
        }

        return (live, own);
    }

    // A group that a live router entry accounts for is not looked up. It counts as read now, the latest a lookup could tell, and a later read is never accounted for where an earlier one is not: the gate holds wherever a lookup would have held it.
    private Task<TimeSpan?> IdleAsync(HashSet<string>? accounted, RedisKey stream, string group, CancellationToken cancellationToken) =>
        IsAccounted(accounted, group) ? ReadNow : groups.IdleAsync(stream, group, cancellationToken);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The consumer groups of the application's streams could not be listed for the cutover. The gate keeps its last listing until it is too old, then stays closed.")]
    private partial void LogReadFailed(Exception exception);

    // What the gate last told, as one: the identities for a stream of the application's own, and those for any other.
    private sealed record Accounted(HashSet<string> Own, HashSet<string> Any)
    {
        public HashSet<string> On(StreamKey stream) => stream.Own ? Own : Any;
    }
}
