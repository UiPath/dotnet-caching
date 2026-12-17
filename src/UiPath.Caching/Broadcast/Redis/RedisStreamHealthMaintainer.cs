using System.Globalization;
using System.Net;
using System.Runtime.InteropServices;
using Microsoft.Extensions.Hosting;
using UiPath.Caching.Negotiation;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Broadcast.Redis;

public partial class RedisStreamHealthMaintainer : IHostedService
{
    private const string StreamKeyTerminator = "$";

    // The longest period a PeriodicTimer takes, in milliseconds.
    private const long MaxTimerPeriodMs = 4294967294;

    private const string DestroyIfIdleScript = """
        local ok, consumers = pcall(redis.call, 'XINFO', 'CONSUMERS', KEYS[1], ARGV[1])
        if not ok or #consumers == 0 then return 0 end
        for _, consumer in ipairs(consumers) do
            for i = 1, #consumer, 2 do
                if consumer[i] == 'idle' and tonumber(consumer[i + 1]) < tonumber(ARGV[2]) then return 0 end
            end
        end
        return redis.call('XGROUP', 'DESTROY', KEYS[1], ARGV[1])
        """;

    // From 7.2 a consumer's idle time counts every read attempt, so a live consumer on a quiet stream is never idle for long.
    private static readonly Version IdleCountsAttempts = new(7, 2);

    private static readonly TimeSpan FirstPassMinDelay = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan FirstPassMaxDelay = TimeSpan.FromMinutes(5);

    private readonly IRedisConnector _redis;
    private readonly ConnectorKeyPrefix _connectorPrefix;
    private readonly RedisStreamsTopicOptions _streamOptions;
    private readonly RedisCacheOptions _redisOptions;
    private readonly CacheOptions _cacheOptions;
    private readonly ILogger<RedisStreamHealthMaintainer> _logger;
    private readonly CancellationToken _cancellationToken;
    private readonly RedisValue _sourceUri;
    private readonly RedisValue _lockValue;
    private readonly CancellationTokenSource _cancellationTokenSource = new();
    private readonly ICachingTelemetryProvider _telemetryProvider;
    private readonly SemaphoreSlim _semaphore;
    private readonly TimeProvider _clock;
    private readonly StreamStatistics _statistics;
    private string _streamsSearchPattern = string.Empty;
    private bool _searchPatternIsDerived;
    private PeriodicTimer? _timer;
    private IRedisKeyStrategy _hashKeyStrategy = default!;
    private string _quarantineMarker = string.Empty;

    private Lazy<bool> _supportsXtrimMinId = new(() => false);
    private NodeListStore? _nodeList;
    private Task<DepartedOwners?>? _departed;
    private bool _idleCountsAttempts;
    private long _leaseEnds;
    private bool _scanIncomplete;

    public RedisStreamHealthMaintainer(
        IRedisConnector redis,
        ICachingTelemetryProvider telemetryProvider,
        IOptions<RedisStreamsTopicOptions> streamOptionsAccessor,
        IOptions<RedisCacheOptions> redisOptionsAccessor,
        IOptions<CacheOptions> cacheOptionsAccessor,
        ILogger<RedisStreamHealthMaintainer> logger,
        TimeProvider clock)
    {
        _redis = redis;
        _connectorPrefix = ConnectorKeyPrefix.For(redis);
        _telemetryProvider = telemetryProvider;
        _logger = logger;
        _streamOptions = streamOptionsAccessor.Value;
        GroupHold = _streamOptions.GroupHold;
        _redisOptions = redisOptionsAccessor.Value;
        _cacheOptions = cacheOptionsAccessor.Value;
        _cancellationToken = _cancellationTokenSource.Token;
        _sourceUri = (_cacheOptions.SourceUri ?? CacheOptions.MachineUri).ToString();

        // The token tells two maintainers on one host apart, which the source URI of a shared machine cannot.
        _lockValue = $"{_sourceUri}|{Guid.NewGuid():N}";
        _clock = clock;
        _semaphore = new SemaphoreSlim(1);
        _statistics = new StreamStatistics(telemetryProvider, clock, _streamOptions.MaintainerCheckInterval);
    }

    internal Task Task { get; private set; } = Task.CompletedTask;

    /// <summary>Draws the delay of the first pass, between one and five minutes; tests fix it.</summary>
    internal Random FirstPassRandom { get; set; } = Random.Shared;

    internal RedisKey LockKey { get; private set; }

    internal bool HoldsDepartedSnapshot => _departed is not null;

    /// <summary>Groups a key move still needs; none by default, so a pass costs nothing extra.</summary>
    internal IStreamGroupHold? GroupHold { get; set; }

    private IDatabase Database => _redis.Database;

    public Task StartAsync(CancellationToken cancellationToken)
    {
        if (!_cacheOptions.BroadcastEnabled)
        {
            return Task.CompletedTask;
        }
        Initialize();
        Task = Task.Run(Start, _cancellationToken);
        Task.Forget();
        return Task.CompletedTask;
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_cancellationTokenSource is not null)
        {
            await _cancellationTokenSource.CancelAsync().ConfigureAwait(false);
            _cancellationTokenSource.Dispose();
        }

        Interlocked.Exchange(ref _timer, null)?.Dispose();
        _statistics.StopPublishing();
        try
        {
            await Task.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // The worker's own failures are logged by the pass; shutdown goes on to release the instruments.
        }
        finally
        {
            _statistics.Dispose();
        }
    }

    internal void Initialize()
    {
        // The timer is made later, in Start, so a period it would refuse is refused here, at host start.
        RequireTimerPeriod(_streamOptions.MaintainerCheckInterval);

        var stringKeyStrategy = RedisKeyStrategies.Resolve(_redisOptions, _cacheOptions, RedisKeyspaces.String, _redisOptions.PinnedKeyFormat);
        var hashKeyStrategy = RedisKeyStrategies.Resolve(_redisOptions, _cacheOptions, RedisKeyspaces.Hash, _redisOptions.PinnedKeyFormat);
        if (string.IsNullOrWhiteSpace(_streamOptions.MaintainerSearchPattern))
        {
            var redisStreamKeyStrategy = _streamOptions.RedisStreamKeyStrategy ?? new PrefixStrategy(RedisKeyspaces.Streams, _cacheOptions);
            _streamsSearchPattern = redisStreamKeyStrategy.GetRedisKey("*").ToString();
            _searchPatternIsDerived = true;
        }
        else
        {
            _streamsSearchPattern = _streamOptions.MaintainerSearchPattern;
        }

        _nodeList = new NodeListStore(_redis, NodeListStore.KeyFor(_cacheOptions, _redisOptions));
        LockKey = stringKeyStrategy.GetRedisKey(LibraryKeyNames.MaintainerLock(_cacheOptions.Separator));
        _hashKeyStrategy = hashKeyStrategy;
        _quarantineMarker = LibraryKeyNames.QuarantineMarker(_cacheOptions.Separator);
        _supportsXtrimMinId = new Lazy<bool>(() => _redis.Version >= Version.Parse("6.2.0"));
    }

    internal async Task CheckStreamsAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (!BroadcastCapability.For(_redis).AllowsStreamWork)
        {
            // No streams to look after on a server that refuses them, and the commands would only fail.
            return;
        }

        bool ownsLock = false;
        try
        {
            var leaseStart = _clock.GetTimestamp();
            ownsLock = await Database.LockTakeAsync(LockKey, _lockValue, _streamOptions.MaintainerCheckInterval, CommandFlags.DemandMaster).ConfigureAwait(false);
            if (!ownsLock)
            {
                return;
            }

            _leaseEnds = leaseStart + (long)(_streamOptions.MaintainerCheckInterval.TotalSeconds * _clock.TimestampFrequency);
            var minOffset = _clock.GetUtcNow().Subtract(_streamOptions.MaintainerTrimInterval);

            // Every primary, connected or not: one whose version cannot be read now may be older, and then absent owners are kept.
            var primaries = Database.Multiplexer?.GetServers().Where(static server => !server.IsReplica).ToList() ?? [];
            _idleCountsAttempts = primaries.Count > 0 && primaries.TrueForAll(static server => server.IsConnected && server.Version >= IdleCountsAttempts);
            var streams = await GetAllStreamsAsync(cancellationToken).ConfigureAwait(false);
            foreach (var stream in streams)
            {
                await CheckStreamAsync(stream, minOffset, cancellationToken).ConfigureAwait(false);
            }

            // Only a pass that saw every stream can tell a stream is gone; otherwise it goes stale on its own.
            if (!_scanIncomplete && !cancellationToken.IsCancellationRequested)
            {
                _statistics.RemoveExcept(streams.Select(static stream => stream.StreamKey).ToHashSet());
            }
        }
        catch (Exception ex)
        {
            LogRedisStreamMonitorError(ex);
            if (ownsLock)
            {
                // Before the release, so no reading outlives the moment another node can take the lock.
                _statistics.EndLease();
                try
                {
                    await Database.LockReleaseAsync(LockKey, _lockValue, CommandFlags.DemandMaster).ConfigureAwait(false);
                }
                catch
                {
                    // no op
                }
            }
        }
        finally
        {
            // Read at most once per pass, and only once a group with consumers asks; nothing is held between passes.
            _departed = null;
        }
    }

    // Built as one whole key so the strategy renders it once: composing a rendered prefix instead left every
    // quarantine hash under one tag, and so on one slot. Sensitive casing preserves the stream key's own case,
    // and the terminator keeps CacheKey's trim -- which runs in both casings -- from collapsing two stream keys
    // that differ only by surrounding whitespace.
    internal RedisKey QuarantineKey(RedisKey streamKey) =>
        _hashKeyStrategy.GetRedisKey(new CacheKey(
            KeyEscaping.EscapeBraces(_quarantineMarker + streamKey.ToString()) + StreamKeyTerminator,
            CacheKeyCasing.Sensitive));

    private static void RequireTimerPeriod(TimeSpan maintainerCheckInterval)
    {
        if ((long)maintainerCheckInterval.TotalMilliseconds is <= 0 or > MaxTimerPeriodMs)
        {
            throw new ArgumentOutOfRangeException(nameof(maintainerCheckInterval), maintainerCheckInterval, "The maintainer's check interval must be more than zero and at most the longest period a timer takes.");
        }
    }

    private static bool TryParseDeliveredIdToDatetimeOffset(string? entryId, out DateTimeOffset? dateTimeOffset)
    {
        dateTimeOffset = null;
        if (string.IsNullOrWhiteSpace(entryId))
        {
            return false;
        }

        ReadOnlySpan<char> span = entryId.AsSpan();
        int separatorIndex = span.IndexOf('-');
        ReadOnlySpan<char> timestampPart = separatorIndex < 0 ? span : span[..separatorIndex];

        try
        {
            if (long.TryParse(timestampPart, NumberStyles.None, CultureInfo.InvariantCulture, out long result) && result > 0)
            {
                dateTimeOffset = DateTimeOffset.FromUnixTimeMilliseconds(result);
                return true;
            }

            return false;
        }
        catch
        {
            return false;
        }
    }

    private static bool IsCaughtUp(string? lastDeliveredId, RedisValue lastGeneratedId) =>
        TryParseEntryId(lastDeliveredId, out var delivered)
        && TryParseEntryId(lastGeneratedId, out var generated)
        && delivered.CompareTo(generated) >= 0;

    private static bool TryParseEntryId(string? entryId, out (ulong Milliseconds, ulong Sequence) id)
    {
        id = default;
        var span = entryId.AsSpan();
        var separator = span.IndexOf('-');
        return separator > 0
            && ulong.TryParse(span[..separator], NumberStyles.None, CultureInfo.InvariantCulture, out id.Milliseconds)
            && ulong.TryParse(span[(separator + 1)..], NumberStyles.None, CultureInfo.InvariantCulture, out id.Sequence);
    }

    private static List<IServer> ConnectedPrimaries(IConnectionMultiplexer? multiplexer) =>
        multiplexer is null ? [] : [.. ClusterServers.Nodes(multiplexer.GetServers()).Where(static server => !server.IsReplica && server.IsConnected)];

    private static bool HasDisconnectedPrimary(IConnectionMultiplexer? multiplexer) =>
        multiplexer is not null && ClusterServers.Nodes(multiplexer.GetServers()).Any(static server => !server.IsReplica && !server.IsConnected);

    private static void AddProp(List<KeyValuePair<string, string>> properties, string key, string? value)
    {
        if (!string.IsNullOrWhiteSpace(key) && !string.IsNullOrWhiteSpace(value))
        {
            properties.Add(new(key, value));
        }
    }

    private static (ulong pointer, List<RedisKey> keys) ParseStreamScan(RedisResult result, string keyPrefix)
    {
        if (result.IsNull || result.Length == 0)
        {
            return (0, []);
        }

        var pointer = Convert.ToUInt64(result[0].ToString(), CultureInfo.InvariantCulture);
        var lst = new List<RedisKey>();

        if (result.Length == 2 && result[1].Length > 0)
        {
            var arr = result[1];
            for (int i = 0; i < arr.Length; i++)
            {
                var key = arr[i];
                if (key != null && !key.IsNull)
                {
                    var keyString = key.ToString();

                    // Strip the connector's prefix: the keys go back through its database, which adds it again.
                    if (!string.IsNullOrEmpty(keyPrefix) && keyString.StartsWith(keyPrefix, StringComparison.Ordinal))
                    {
                        keyString = keyString[keyPrefix.Length..];
                    }

                    lst.Add((RedisKey)keyString);
                }
            }
        }

        return (pointer, lst);
    }

    private async Task Start()
    {
        // The first pass does not wait a whole check interval, which a node that lives for less would never see.
        var range = (FirstPassMaxDelay - FirstPassMinDelay).Ticks;
        var delay = FirstPassMinDelay + TimeSpan.FromTicks(FirstPassRandom.NextInt64(range));
        var interval = _streamOptions.MaintainerCheckInterval;
        PeriodicTimer? timer = null;
        try
        {
            await Task.Delay(delay < interval ? delay : interval, _clock, _cancellationToken).ConfigureAwait(false);

            // Disposing the timer in StopAsync is what ends this loop, without an OperationCanceledException.
            timer = new PeriodicTimer(interval, _clock);

            // The exchange is a full fence, as is the one in StopAsync: either it sees this timer, or this sees the cancellation.
            Interlocked.Exchange(ref _timer, timer);
            while (!_cancellationToken.IsCancellationRequested)
            {
                if (!await _semaphore.WaitAsync(0, CancellationToken.None))
                {
                    return;
                }

                try
                {
                    await CheckStreamsAsync(_cancellationToken).ConfigureAwait(false);
                }
                finally
                {
                    _semaphore.Release();
                }

                if (!await timer.WaitForNextTickAsync(CancellationToken.None))
                {
                    return;
                }
            }
        }
        catch (OperationCanceledException) when (_cancellationToken.IsCancellationRequested)
        {
            // Stopped during the delay or at the start of a pass.
        }
        finally
        {
            timer?.Dispose();
        }
    }

    private async Task CheckStreamAsync(StreamContext context, DateTimeOffset minOffset, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        // The key may have been deleted between SCAN and processing; skip if it no longer exists
        var exists = await Database.KeyExistsAsync(context.StreamKey, CommandFlags.DemandMaster).ConfigureAwait(false);
        if (!exists)
        {
            LogStreamGone(context.StreamKey);
            _statistics.Remove(context.StreamKey);
            return;
        }

        var streamInfo = await Database.StreamInfoAsync(context.StreamKey, CommandFlags.DemandMaster).ConfigureAwait(false);
        if (streamInfo.ConsumerGroupCount == 0)
        {
            await CheckEmptyStreamAsync(context, streamInfo).ConfigureAwait(false);
        }
        else
        {
            await CheckStreamWithGroupsAsync(context, minOffset, streamInfo, cancellationToken).ConfigureAwait(false);
        }

        PublishStatistics(context, streamInfo);
    }

    private async Task CheckStreamWithGroupsAsync(StreamContext context, DateTimeOffset minOffset, StreamInfo streamInfo, CancellationToken cancellationToken)
    {
        var groupInfos = await Database.StreamGroupInfoAsync(context.StreamKey, CommandFlags.DemandMaster).ConfigureAwait(false);
        context.Groups = groupInfos;
        var transaction = Database.CreateTransaction();
        transaction.HashSetAsync(context.QuarantineKey, [], CommandFlags.DemandMaster).Forget();
        transaction.KeyExpireAsync(context.QuarantineKey, _streamOptions.MaintainerQuarantineInterval.Multiply(10), CommandFlags.DemandMaster).Forget();
        var success = await transaction.ExecuteAsync();
        if (!success)
        {
            return;
        }

        if (Array.TrueForAll(groupInfos, g => g.ConsumerCount == 0))
        {
            LogStreamHasNoConsumers(context.StreamKey);
        }

        foreach (var groupInfo in groupInfos)
        {
            await CheckStreamGroupAsync(context, groupInfo, minOffset, streamInfo.LastGeneratedId, cancellationToken).ConfigureAwait(false);
        }

        if (_supportsXtrimMinId.Value && GroupHold?.HoldsStream(context.StreamKey.ToString()) != true && TryParseDeliveredIdToDatetimeOffset(streamInfo.LastGeneratedId, out var dateTimeOffset) && dateTimeOffset > minOffset)
        {
            long minId = minOffset.ToUnixTimeMilliseconds();
            try
            {
                var entriesDeleted = await Database.StreamTrimByMinIdAsync(context.StreamKey, minId, flags: CommandFlags.DemandMaster).ConfigureAwait(false);
                LogEntriesDeleted(entriesDeleted, context.StreamKey, minId);
            }
            catch (RedisServerException ex) when (RedisUtils.IsUnsupportedCommand(ex) || RedisUtils.IsDenied(ex) || ex.Message.Contains("syntax error", StringComparison.OrdinalIgnoreCase))
            {
                // The version is a hint: a server that reports 6.2 or later and still refuses MINID is trimmed by the group checks alone.
                _supportsXtrimMinId = new Lazy<bool>(() => false);
                LogXtrimMinIdUnavailable(ex, context.StreamKey);
            }
        }
    }

    private async Task CheckEmptyStreamAsync(StreamContext context, StreamInfo streamInfo)
    {
        if (GroupHold?.HoldsStream(context.StreamKey.ToString()) == true)
        {
            return;
        }

        var delete = true;
        if (TryParseDeliveredIdToDatetimeOffset(streamInfo.LastGeneratedId, out var offset) && offset >= _clock.GetUtcNow().Subtract(_streamOptions.MaintainerQuarantineInterval))
        {
            LogStreamNotDeleted(context.StreamKey, offset);
            delete = false;
        }

        if (delete)
        {
            LogStreamDeleted(context.StreamKey);
            // One key per command. A multi-key delete would need both on one Redis Cluster slot, which the
            // configured IRedisKeyStrategy and any connection key prefix are free to prevent. The quarantine
            // hash goes first: deleting the stream is what makes the pair undiscoverable by the next SCAN, so
            // failing after that would strand the hash, which may carry no TTL yet.
            await Database.KeyDeleteAsync(context.QuarantineKey, CommandFlags.DemandMaster).ConfigureAwait(false);
            await Database.KeyDeleteAsync(context.StreamKey, CommandFlags.DemandMaster).ConfigureAwait(false);
            context.Deleted = true;
            _statistics.Remove(context.StreamKey);
        }
    }

    private async Task CheckStreamGroupAsync(StreamContext context, StreamGroupInfo groupInfo, DateTimeOffset minOffset, RedisValue lastGeneratedId, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        if (GroupHold?.Holds(context.StreamKey.ToString(), groupInfo.Name) == true)
        {
            // Only a group whose node has not left or gone stale holds the stream; one of a departed node is deleted as any departed group is.
            var (departure, _) = await DepartureAsync(context, groupInfo, cancellationToken).ConfigureAwait(false);
            if (departure is not null)
            {
                await DeleteDepartedAsync(context, groupInfo, departure, cancellationToken).ConfigureAwait(false);
            }

            return;
        }

        if (groupInfo.ConsumerCount == 0)
        {
            await CheckEmptyStreamGroupAsync(context, groupInfo, cancellationToken).ConfigureAwait(false);
        }
        else
        {
            await CheckStreamGroupWithConsumersAsync(context, groupInfo, minOffset, lastGeneratedId, cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task CheckStreamGroupWithConsumersAsync(StreamContext context, StreamGroupInfo groupInfo, DateTimeOffset minOffset, RedisValue lastGeneratedId, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        // A group at the head of a quiet stream has nothing left to read, however old its last delivery.
        if (!IsCaughtUp(groupInfo.LastDeliveredId, lastGeneratedId) &&
            TryParseDeliveredIdToDatetimeOffset(groupInfo.LastDeliveredId, out var lastDeliveredOffset) &&
            lastDeliveredOffset.HasValue &&
            lastDeliveredOffset.Value < minOffset)
        {
            LogStaleLastDelivered(groupInfo.Name, context.StreamKey, groupInfo.LastDeliveredId, lastDeliveredOffset.Value.ToString("O"), minOffset.ToString("O"));

            var quarantinedAt = await GetQuarantinedAtAsync(context, groupInfo).ConfigureAwait(false);
            if (quarantinedAt is null)
            {
                await Database.HashSetAsync(context.QuarantineKey, groupInfo.Name, _clock.GetUtcNow().ToString("O"), When.Always, CommandFlags.DemandMaster).ConfigureAwait(false);
                LogGroupQuarantined(groupInfo.Name, context.StreamKey);
                return;
            }

            if (!QuarantineElapsed(quarantinedAt.Value))
            {
                return;
            }

            var deleted = await Database.StreamDeleteConsumerGroupAsync(context.StreamKey, groupInfo.Name, CommandFlags.DemandMaster).ConfigureAwait(false);
            if (deleted)
            {
                GroupDeleted(context, groupInfo.Name);
                await Database.HashDeleteAsync(context.QuarantineKey, groupInfo.Name, CommandFlags.DemandMaster).ConfigureAwait(false);
                LogGroupDeleted(groupInfo.Name, context.StreamKey, quarantinedAt.Value);
            }

            return;
        }

        var (reason, fetched) = await DepartureAsync(context, groupInfo, cancellationToken).ConfigureAwait(false);
        if (reason is not null)
        {
            await DeleteDepartedAsync(context, groupInfo, reason, cancellationToken).ConfigureAwait(false);
            return;
        }

        await Database.HashDeleteAsync(context.QuarantineKey, groupInfo.Name, CommandFlags.DemandMaster).ConfigureAwait(false);

        if (_streamOptions.TrackStatistics)
        {
            var streamConsumerInfos = fetched ?? await Database.StreamConsumerInfoAsync(context.StreamKey, groupInfo.Name, CommandFlags.DemandMaster).ConfigureAwait(false);
            RecordConsumers(context, groupInfo, streamConsumerInfos);
        }
    }

    private async Task CheckEmptyStreamGroupAsync(StreamContext context, StreamGroupInfo groupInfo, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var quarantinedAt = await GetQuarantinedAtAsync(context, groupInfo).ConfigureAwait(false);
        if (quarantinedAt is null)
        {
            var quarantined = await Database.HashSetAsync(context.QuarantineKey, groupInfo.Name, _clock.GetUtcNow().ToString("O"), When.Always, CommandFlags.DemandMaster).ConfigureAwait(false);
            if (quarantined)
            {
                LogConsumerGroupQuarantined(groupInfo.Name, context.StreamKey);
            }

            return;
        }

        if (!QuarantineElapsed(quarantinedAt.Value))
        {
            return;
        }

        var deleted = await Database.StreamDeleteConsumerGroupAsync(context.StreamKey, groupInfo.Name, CommandFlags.DemandMaster).ConfigureAwait(false);
        if (deleted)
        {
            GroupDeleted(context, groupInfo.Name);
            await Database.HashDeleteAsync(context.QuarantineKey, groupInfo.Name, CommandFlags.DemandMaster).ConfigureAwait(false);
            LogConsumerGroupDeleted(groupInfo.Name, context.StreamKey);
        }
    }

    // A record means the wait has started, not that it is over: the lock expires on MaintainerCheckInterval
    // rather than on the pass finishing, so two overlapping passes could write and delete in the same cycle.
    private async Task<DateTimeOffset?> GetQuarantinedAtAsync(StreamContext context, StreamGroupInfo groupInfo)
    {
        // From the primary, like every write to this hash: a replica that has not caught up reports a
        // timestamp the primary already deleted, and the group is deleted without serving its wait.
        var value = await Database.HashGetAsync(context.QuarantineKey, groupInfo.Name, CommandFlags.DemandMaster).ConfigureAwait(false);
        return value.HasValue
            && DateTimeOffset.TryParse(value.ToString(), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var quarantinedAt)
                ? quarantinedAt
                : null;
    }

    /// <summary>Why the group's owner counts as departed, or null to keep it.</summary>
    private async Task<(string? Reason, StreamConsumerInfo[]? Consumers)> DepartureAsync(StreamContext context, StreamGroupInfo groupInfo, CancellationToken cancellationToken)
    {
        if (_nodeList is null || !_idleCountsAttempts || string.IsNullOrEmpty(groupInfo.Name))
        {
            return (null, null);
        }

        _departed ??= DepartedOwners.ReadAsync(_nodeList, _redisOptions.FormatNegotiation, _streamOptions.MaintainerQuarantineInterval, cancellationToken);
        return await _departed.ConfigureAwait(false) is { } owners ? await JudgeAsync(owners, context, groupInfo).ConfigureAwait(false) : (null, null);
    }

    private async Task<(string? Reason, StreamConsumerInfo[]? Consumers)> JudgeAsync(DepartedOwners owners, StreamContext context, StreamGroupInfo groupInfo)
    {
        var verdict = owners.Judge(groupInfo.Name);
        StreamConsumerInfo[]? consumers = null;
        if (verdict == DepartedOwners.Verdict.Unknown && owners.IsAbsent(groupInfo.Name) && owners.AnyFresh && _idleCountsAttempts)
        {
            try
            {
                consumers = await Database.StreamConsumerInfoAsync(context.StreamKey, groupInfo.Name, CommandFlags.DemandMaster).ConfigureAwait(false);
            }
            catch (RedisServerException ex) when (ex.Message.StartsWith("NOGROUP", StringComparison.OrdinalIgnoreCase))
            {
                // Deleted since the group list was read: nothing left to judge.
                return (null, null);
            }

            verdict = owners.JudgeAbsent(consumers, _idleCountsAttempts);
        }

        var reason = verdict switch
        {
            DepartedOwners.Verdict.Left => "left",
            DepartedOwners.Verdict.Stale => "stale",
            DepartedOwners.Verdict.AbsentIdle => "absent_idle",
            _ => null,
        };
        return (reason, consumers);
    }

    /// <summary>The quarantine every departed-group delete takes.</summary>
    private async Task DeleteDepartedAsync(StreamContext context, StreamGroupInfo groupInfo, string reason, CancellationToken cancellationToken)
    {
        var quarantinedAt = await GetQuarantinedAtAsync(context, groupInfo).ConfigureAwait(false);
        if (quarantinedAt is null)
        {
            await Database.HashSetAsync(context.QuarantineKey, groupInfo.Name, _clock.GetUtcNow().ToString("O"), When.Always, CommandFlags.DemandMaster).ConfigureAwait(false);
            LogDepartedGroupQuarantined(groupInfo.Name, context.StreamKey, reason);
            return;
        }

        if (!QuarantineElapsed(quarantinedAt.Value))
        {
            return;
        }

        if (!await StillDepartedAsync(context, groupInfo, reason, cancellationToken).ConfigureAwait(false))
        {
            return;
        }

        if (await DestroyIfIdleAsync(context.StreamKey, groupInfo.Name, reason).ConfigureAwait(false))
        {
            GroupDeleted(context, groupInfo.Name);
            await Database.HashDeleteAsync(context.QuarantineKey, groupInfo.Name, CommandFlags.DemandMaster).ConfigureAwait(false);
            LogDepartedGroupDeleted(groupInfo.Name, context.StreamKey, reason);
            var props = new List<KeyValuePair<string, string>>(2);
            AddProp(props, "Stream", context.StreamKey.ToString());
            AddProp(props, "Reason", reason);
            _telemetryProvider.TrackMetric(Metrics.DepartedGroupDeleted, 1, CollectionsMarshal.AsSpan(props));
        }
    }

    /// <summary>Right before the delete, whether the group is still the delete's to take.</summary>
    private async Task<bool> StillDepartedAsync(StreamContext context, StreamGroupInfo groupInfo, string reason, CancellationToken cancellationToken)
    {
        if (await Database.LockQueryAsync(LockKey, CommandFlags.DemandMaster).ConfigureAwait(false) != _lockValue)
        {
            return false;
        }

        var owners = await DepartedOwners.ReadAsync(_nodeList!, _redisOptions.FormatNegotiation, _streamOptions.MaintainerQuarantineInterval, cancellationToken).ConfigureAwait(false);
        return owners is not null && (await JudgeAsync(owners, context, groupInfo).ConfigureAwait(false)).Reason == reason;
    }

    /// <summary>Deletes the group in one script on the stream's server unless a consumer of it read within the floor, or it has none.</summary>
    private async Task<bool> DestroyIfIdleAsync(RedisKey stream, string group, string reason)
    {
        var floor = (long)(reason == "absent_idle"
            ? DepartedOwners.IdleHorizon(_redisOptions.FormatNegotiation, _streamOptions.MaintainerQuarantineInterval)
            : _streamOptions.MaintainerQuarantineInterval).TotalMilliseconds;
        try
        {
            var result = await Database.ScriptEvaluateAsync(DestroyIfIdleScript, [stream], [group, floor], CommandFlags.DemandMaster).ConfigureAwait(false);
            return (long)result == 1;
        }
        catch (Exception ex) when (NodeListStore.IsScriptRefusal(ex))
        {
            try
            {
                var consumers = await Database.StreamConsumerInfoAsync(stream, group, CommandFlags.DemandMaster).ConfigureAwait(false);
                return consumers.Length > 0
                    && Array.TrueForAll(consumers, c => c.IdleTimeInMilliseconds >= floor)
                    && await Database.StreamDeleteConsumerGroupAsync(stream, group, CommandFlags.DemandMaster).ConfigureAwait(false);
            }
            catch (RedisServerException missing) when (missing.Message.StartsWith("NOGROUP", StringComparison.OrdinalIgnoreCase))
            {
                return false;
            }
        }
    }

    private bool QuarantineElapsed(DateTimeOffset quarantinedAt) =>
        quarantinedAt <= _clock.GetUtcNow().Subtract(_streamOptions.MaintainerQuarantineInterval);

    private void RecordConsumers(StreamContext context, StreamGroupInfo groupInfo, StreamConsumerInfo[] consumers)
    {
        long maxIdle = 0;
        long pending = 0;
        foreach (var consumer in consumers)
        {
            maxIdle = Math.Max(maxIdle, consumer.IdleTimeInMilliseconds);
            pending += consumer.PendingMessageCount;
            LogConsumer(consumer.Name, groupInfo.Name, context.StreamKey, consumer.IdleTimeInMilliseconds, consumer.PendingMessageCount);
        }

        context.Consumers[groupInfo.Name] = (maxIdle / 1000d, pending);
    }

    private void GroupDeleted(StreamContext context, string group)
    {
        context.DeletedGroups.Add(group);
        _statistics.Remove(context.StreamKey, group);
    }

    private void PublishStatistics(StreamContext context, StreamInfo streamInfo)
    {
        if (!_streamOptions.TrackStatistics || context.Deleted || (streamInfo.ConsumerGroupCount > 0 && context.Groups is null))
        {
            return;
        }

        var groups = new List<GroupSnapshot>(context.Groups?.Length ?? 0);
        foreach (var groupInfo in context.Groups ?? [])
        {
            if (context.DeletedGroups.Contains(groupInfo.Name))
            {
                continue;
            }

            var consumersRead = context.Consumers.TryGetValue(groupInfo.Name, out var consumers);
            DateTimeOffset? lastDelivered = TryParseDeliveredIdToDatetimeOffset(groupInfo.LastDeliveredId, out var delivered) ? delivered : null;
            groups.Add(new GroupSnapshot(groupInfo.Name, groupInfo.Lag, groupInfo.PendingMessageCount, groupInfo.EntriesRead, groupInfo.ConsumerCount, lastDelivered, consumersRead ? consumers.MaxIdleSeconds : null, consumersRead ? consumers.Pending : null));
        }

        var sampledAt = _clock.GetTimestamp();
        var snapshot = new StreamSnapshot(context.StreamKey, streamInfo.Length, streamInfo.ConsumerGroupCount, streamInfo.RadixTreeKeys, streamInfo.RadixTreeNodes, groups, sampledAt, _leaseEnds);
        try
        {
            _statistics.Publish(snapshot);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogStatisticsNotPublished(ex, context.StreamKey);
        }
    }

    private async Task<List<StreamContext>> GetAllStreamsAsync(CancellationToken cancellationToken)
    {
        // A set: a slot in migration answers on both its source and its target primary.
        var discovered = new HashSet<RedisKey>();
        _scanIncomplete = false;
        // SCAN answers with the keys as stored, so both the pattern and the parse need what the connector prepends.
        var keyPrefix = await _connectorPrefix.GetAsync(Database, _redisOptions.KeyPrefix ?? string.Empty, _logger, cancellationToken).ConfigureAwait(false);
        var primaries = _redis.GetPrimaries().ToList();
        if (primaries.Count == 0)
        {
            // A connector written outside this library inherits the empty default, yet its multiplexer knows every shard.
            primaries = ConnectedPrimaries(Database.Multiplexer);
        }

        if (HasDisconnectedPrimary(Database.Multiplexer))
        {
            _scanIncomplete = true;
        }

        if (primaries.Count == 0)
        {
            _scanIncomplete = true;
            LogNoPrimariesToScan();
            await ScanStreamsAsync((command, args, flags) => Database.ExecuteAsync(command, args, flags), keyPrefix, discovered, cancellationToken).ConfigureAwait(false);
        }
        else
        {
            var database = Database.Database;

            // In parallel, so the pass costs the slowest shard rather than their sum and stays inside the lock.
            foreach (var keys in await Task.WhenAll(primaries.Select(primary => ScanPrimaryAsync(primary, database, keyPrefix, cancellationToken))).ConfigureAwait(false))
            {
                discovered.UnionWith(keys);
            }
        }

        var ret = new List<StreamContext>(discovered.Count);
        foreach (var key in discovered)
        {
            ret.Add(new StreamContext(key, QuarantineKey(key)));
        }

        return ret;
    }

    private async Task<HashSet<RedisKey>> ScanPrimaryAsync(IServer primary, int database, string keyPrefix, CancellationToken cancellationToken)
    {
        var keys = new HashSet<RedisKey>();
        try
        {
            // The database-scoped overload with the connector's database, as the routed SCAN used: the
            // three-argument one, like a null database, resolves to the configured default instead.
            await ScanStreamsAsync((command, args, flags) => primary.ExecuteAsync(database, command, args, flags), keyPrefix, keys, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _scanIncomplete = true;
            LogPrimaryScanFailed(ex, primary.EndPoint);
        }

        return keys;
    }

    private async Task ScanStreamsAsync(
        Func<string, ICollection<object>, CommandFlags, Task<RedisResult>> executeAsync,
        string keyPrefix,
        HashSet<RedisKey> discovered,
        CancellationToken cancellationToken)
    {
        // An explicit MaintainerSearchPattern is taken as written; the derived one names keys before the prefix.
        var pattern = _searchPatternIsDerived ? keyPrefix + _streamsSearchPattern : _streamsSearchPattern;
        ulong pointer = 0;
        while (!cancellationToken.IsCancellationRequested)
        {
            var result = await executeAsync("SCAN", [pointer.ToString(CultureInfo.InvariantCulture), "MATCH", pattern, "COUNT", 100, "TYPE", "stream"], CommandFlags.DemandMaster).ConfigureAwait(false);

            (ulong tempPointer, List<RedisKey> keys) = ParseStreamScan(result, keyPrefix);
            discovered.UnionWith(keys);

            if (tempPointer == 0)
            {
                break;
            }

            pointer = tempPointer;
        }
    }

    [LoggerMessage(Level = LogLevel.Debug, Message = "Consumer {Consumer} of group {Group} on stream {Stream}: idle {IdleMilliseconds} ms, {Pending} pending")]
    private partial void LogConsumer(string? consumer, string? group, RedisKey stream, long idleMilliseconds, long pending);

    [LoggerMessage(Level = LogLevel.Error, Message = "The statistics of stream {StreamKey} could not be published")]
    private partial void LogStatisticsNotPublished(Exception ex, RedisKey streamKey);

    [LoggerMessage(Level = LogLevel.Error, Message = "Redis stream monitor")]
    private partial void LogRedisStreamMonitorError(Exception ex);

    [LoggerMessage(Level = LogLevel.Error, Message = "Stream discovery failed on primary {EndPoint}; its streams go unmaintained this cycle")]
    private partial void LogPrimaryScanFailed(Exception ex, EndPoint endPoint);

    [LoggerMessage(Level = LogLevel.Warning, Message = "No primary could be enumerated for stream discovery; scanning only the routed server, which on a cluster reaches one shard")]
    private partial void LogNoPrimariesToScan();

    [LoggerMessage(Level = LogLevel.Information, Message = "Consumer group {Group} of stream {StreamKey} quarantined: its node has departed ({Reason})")]
    private partial void LogDepartedGroupQuarantined(string? group, RedisKey streamKey, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Consumer group {Group} of stream {StreamKey} deleted: its node departed ({Reason}) and the quarantine has passed")]
    private partial void LogDepartedGroupDeleted(string? group, RedisKey streamKey, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Stream {StreamKey} has no consumers")]
    private partial void LogStreamHasNoConsumers(RedisKey streamKey);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Entries deleted: {Entries} in stream {Stream}. MinId: {MinId}")]
    private partial void LogEntriesDeleted(long entries, RedisKey stream, long minId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Stream {StreamKey} not deleted, last generated id at {Offset:O}")]
    private partial void LogStreamNotDeleted(RedisKey streamKey, DateTimeOffset? offset);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Stream {StreamKey} deleted")]
    private partial void LogStreamDeleted(RedisKey streamKey);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Consumer group {Group} from stream {Stream} deleted")]
    private partial void LogConsumerGroupDeleted(string group, RedisKey stream);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Consumer group {Group} from stream {Stream} added in quarantine")]
    private partial void LogConsumerGroupQuarantined(string group, RedisKey stream);

    [LoggerMessage(Level = LogLevel.Warning, Message = "XTRIM MINID was refused on stream {StreamKey}; trimming by minimum id is off for this maintainer")]
    private partial void LogXtrimMinIdUnavailable(Exception ex, RedisKey streamKey);

    [LoggerMessage(Level = LogLevel.Information, Message = "Stream {StreamKey} no longer exists. Skipping.")]
    private partial void LogStreamGone(RedisKey streamKey);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Consumer group {Group} from stream {Stream} has stale last-delivered-id. LastDeliveredId: {LastDeliveredId}, LastDeliveredDate: {LastDeliveredDate}, MinOffset: {MinOffset}")]
    private partial void LogStaleLastDelivered(string group, RedisKey stream, string? lastDeliveredId, string lastDeliveredDate, string minOffset);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Consumer group {Group} from stream {Stream} added to quarantine due to stale last-delivered-id")]
    private partial void LogGroupQuarantined(string group, RedisKey stream);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Consumer group {Group} from stream {Stream} deleted due to stale last-delivered-id (quarantined since {QuarantinedAt:O})")]
    private partial void LogGroupDeleted(string group, RedisKey stream, DateTimeOffset quarantinedAt);

    private sealed record StreamContext(RedisKey StreamKey, RedisKey QuarantineKey)
    {
        public StreamGroupInfo[]? Groups { get; set; }

        public bool Deleted { get; set; }

        public HashSet<string> DeletedGroups { get; } = [];

        public Dictionary<string, (double MaxIdleSeconds, long Pending)> Consumers { get; } = [];
    }
}
