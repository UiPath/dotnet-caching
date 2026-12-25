using System.Globalization;
using System.Net;
using System.Reflection;
using StackExchange.Redis.Availability;
using StackExchange.Redis.Maintenance;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Redis;

public sealed partial class RedisConnector : IRedisConnector
{
    /// <summary>Consecutive refreshes a node may report no configuration before the scan concludes it never will.</summary>
    internal const int NullTopologyRefreshLimit = 3;

    /// <summary>Most scan intervals skipped after a failing refresh: an hour at the default interval.</summary>
    internal const int MaxScanBackoff = 120;

    internal const string DedicatedThreadsFeatureFlag = "DedicatedThreads";

    /// <summary>How long a topology change is left to settle before the scan judges it.</summary>
    internal static readonly TimeSpan TopologyChangeSettleTime = TimeSpan.FromSeconds(5);

    private const long NoTopologyChange = long.MinValue;

    private const string SelectProbeKeyPrefix = "uipath-caching-select-probe:";

    private static PropertyInfo? MemberConnection;

    private readonly RedisConnectionOptions _redisOptions;
    private readonly ICachingTelemetryProvider _telemetryProvider;
    private readonly ILogger _logger;

    private readonly IRedisConfigurationOptionsProvider _redisConfigurationOptionsProvider;
    private readonly IConnectionMultiplexerFactory _connectionMultiplexerFactory;
    private readonly IEnumerable<IRedisConnectionConfigurator>? _configurators;
    private readonly ITimer? _hangDetectionTimer;
    private readonly ITimer? _staleEndpointTimer;
    private readonly TimeSpan _staleEndpointThreshold;
    private readonly TimeSpan _staleEndpointScanInterval;
    private readonly TimeProvider _clock;
    private readonly Dictionary<EndPoint, long> _disconnectedSince = [];
    private readonly Dictionary<EndPoint, long> _memberConfirmedAt = [];
    private readonly IClusterTopologyReader _topologyReader;
    private readonly Lazy<Version> _version;
    private readonly Lock _swapLock = new();
    private readonly Lock _configurationRefreshLock = new();
    private readonly Dictionary<IConnectionMultiplexer, Task<ClusterRefresh>> _configurationRefreshes = [];
    private readonly Lazy<EndPoint[]> _configuredEndPoints;

    // Cancelled on Dispose, and disposed once no connect or reconnect still holds its token: a factory still
    // running may wait on the token's WaitHandle, which a disposed source would fail.
    private readonly CancellationTokenSource _lifetime = new();
    private readonly CancellationToken _lifetimeToken;
    private readonly Lock _lifetimeLock = new();

    // The handler closes over the multiplexer it was attached to, and unsubscribing needs that same delegate.
    private readonly ConditionalWeakTable<IConnectionMultiplexer, EventHandler<ServerMaintenanceEvent>> _maintenanceHandlers = [];

    private volatile Lazy<Task<IConnectionMultiplexer>> _lazyCacheConnectionMultiplexer;
    private IConnectionMultiplexer? _newestMultiplexer;
    private int _selectProbeStarted;

    // Swapped in tests: the reflective default cannot be driven from outside, because a member's connection is
    // a sealed ConnectionMultiplexer that cannot be substituted.
    private Func<IConnectionGroup, object?> _activeMemberConnection = ResolveActiveMemberConnection;

    private volatile bool _disposed;
    private volatile bool _staleScanDisabled;
    private int _reconnecting;
    private int _staleScanRunning;
    private int _lifetimeHolders;
    private bool _lifetimeEnded;
    private int _topologyScanScheduled;

    // The latest change not yet judged; it stays pending until a scan evaluates it, not merely until one is attempted.
    private long _topologyChangedAt = NoTopologyChange;
    private long _ownRefreshQuietUntil = long.MinValue;
    private int _nullTopologyRefreshes;
    private IConnectionMultiplexer? _nullTopologyMultiplexer;
    private int _scanFailures;
    private int _scansToSkip;
    private ReadWriteStatus? _lastMasterMetrics;

    public RedisConnector(ICachingTelemetryProvider telemetryProvider,
        IRedisConfigurationOptionsProvider redisConfigurationOptionsProvider,
        IConnectionMultiplexerFactory connectionMultiplexerFactory,
        IOptions<RedisConnectionOptions> redisOptions,
        IEnumerable<IRedisConnectionConfigurator>? configurators = null)
        : this(telemetryProvider, redisConfigurationOptionsProvider, connectionMultiplexerFactory, redisOptions, configurators, null)
    {
    }

    public RedisConnector(ICachingTelemetryProvider telemetryProvider,
        IRedisConfigurationOptionsProvider redisConfigurationOptionsProvider,
        IConnectionMultiplexerFactory connectionMultiplexerFactory,
        IOptions<RedisConnectionOptions> redisOptions,
        IEnumerable<IRedisConnectionConfigurator>? configurators,
        TimeProvider? clock)
        : this(telemetryProvider, redisConfigurationOptionsProvider, connectionMultiplexerFactory, redisOptions, configurators, clock, null)
    {
    }

    internal RedisConnector(ICachingTelemetryProvider telemetryProvider,
        IRedisConfigurationOptionsProvider redisConfigurationOptionsProvider,
        IConnectionMultiplexerFactory connectionMultiplexerFactory,
        IOptions<RedisConnectionOptions> redisOptions,
        IEnumerable<IRedisConnectionConfigurator>? configurators,
        TimeProvider? clock,
        IClusterTopologyReader? topologyReader,
        ILogger? logger = null)
    {
        _logger = logger ?? NullLogger.Instance;
        _redisOptions = redisOptions.Value;
        _lifetimeToken = _lifetime.Token;

        _lazyCacheConnectionMultiplexer = CreateLazyConnection();

        _telemetryProvider = telemetryProvider;
        _redisConfigurationOptionsProvider = redisConfigurationOptionsProvider;
        _configuredEndPoints = new Lazy<EndPoint[]>(() => ConfiguredEndPointsOf(redisConfigurationOptionsProvider));
        _connectionMultiplexerFactory = connectionMultiplexerFactory;
        _configurators = configurators;
        _clock = clock ?? TimeProvider.System;
        _topologyReader = topologyReader ?? ClusterConfigurationReader.Instance;
        if (_redisOptions.EnableHangDetection)
        {
            var hangDetectionDueTime = _redisOptions.HangDetectionDueTime ?? TimeSpan.FromSeconds(30);
            var hangDetectionPeriod = _redisOptions.HangDetectionPeriod ?? TimeSpan.FromSeconds(5);
            _hangDetectionTimer = _clock.CreateTimer(_ => OnHangScan(), null, hangDetectionDueTime, hangDetectionPeriod);
        }
        _staleEndpointThreshold = _redisOptions.StaleEndpointThreshold > TimeSpan.Zero ? _redisOptions.StaleEndpointThreshold : TimeSpan.FromMinutes(1);
        _staleEndpointScanInterval = _redisOptions.StaleEndpointScanInterval > TimeSpan.Zero ? _redisOptions.StaleEndpointScanInterval : TimeSpan.FromSeconds(30);
        if (_redisOptions.EnableStaleEndpointDetection)
        {
            _staleEndpointTimer = _clock.CreateTimer(state => _ = ScanStaleEndpointsAsync(), null, _staleEndpointScanInterval, _staleEndpointScanInterval);
        }
        _version = new Lazy<Version>(GetVersion);
    }

    public event EventHandler? OnConnectionFailed;

    public event EventHandler<ServerMaintenanceEvent>? ServerMaintenance;

    public event EventHandler? OnConnectionRestored;

    public event EventHandler? OnReconnected;

    public ISubscriber Subscriber => ConnectionMultiplexer.GetSubscriber();

    public IDatabase Database => ConnectionMultiplexer.GetDatabase();

    [ExcludeFromCodeCoverage(Justification = "Lazy resolves through GetVersion, which is itself excluded as live-multiplexer-only.")]
    public Version Version => _version.Value;

    public bool IsConnected
    {
        get
        {
            // Down only when a multiplexer exists and says so; it reconnects on its own. Until one exists, whether the first
            // connect has not started, is pending or faulted, a command must go through: it waits for the connect or retries it.
            var lazy = _lazyCacheConnectionMultiplexer;
            return !_disposed && (!lazy.IsValueCreated
                || !lazy.Value.IsCompletedSuccessfully
                || lazy.Value.Result.IsConnected);
        }
    }

    internal Task ReconnectTask { get; private set; } = Task.CompletedTask;

    internal Task TopologyScan { get; private set; } = Task.CompletedTask;

    private IConnectionMultiplexer ConnectionMultiplexer => GetConnectionTask().GetAwaiter().GetResult();

    public EndPoint[] GetEndPoints(bool configuredOnly = false)
    {
        var lazy = _lazyCacheConnectionMultiplexer;
        if (lazy.IsValueCreated && lazy.Value.IsCompletedSuccessfully)
        {
            return lazy.Value.Result.GetEndPoints(configuredOnly);
        }

        // Before it connects, the configured endpoints are those of its configuration, read once.
        return configuredOnly ? [.. _configuredEndPoints.Value] : [];
    }


    public IEnumerable<IServer> GetPrimaries()
    {
        var lazy = _lazyCacheConnectionMultiplexer;
        return lazy.IsValueCreated && lazy.Value.IsCompletedSuccessfully
            ? [.. ClusterServers.Nodes(lazy.Value.Result.GetServers()).Where(static server => !server.IsReplica && server.IsConnected)]
            : [];
    }

    public void ForceReconnect() => ForceReconnect(_lazyCacheConnectionMultiplexer);

    public ValueTask ConnectAsync(CancellationToken cancellationToken = default)
    {
        // Every command passes through here, so a connected connector must cost nothing.
        var lazy = _lazyCacheConnectionMultiplexer;
        if (!_disposed && lazy.IsValueCreated && lazy.Value.IsCompletedSuccessfully)
        {
            return ValueTask.CompletedTask;
        }

        var wait = WaitForConnectionAsync(cancellationToken);
        // A caller may drop its wait while the shared connection is still pending.
        wait.Forget();
        return new ValueTask(wait);
    }

    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }

    internal static string FormatEndPoint(EndPoint endPoint) => endPoint switch
    {
        IPEndPoint ip => $"{ip.Address}:{ip.Port}",
        DnsEndPoint dns => $"{dns.Host}:{dns.Port}",
        _ => endPoint.ToString() ?? string.Empty,
    };

    internal static bool IsHangDetected(int awaitingResponseCount, int now, int lastWrite, int writeStatus, int lastRead, int lastWriteThresholdMs, int lastReadThresholdMs) =>
        awaitingResponseCount > 100
        && now - lastWrite > lastWriteThresholdMs
        && writeStatus == 3
        && now - lastRead > lastReadThresholdMs;

    /// <summary>Only topology-discovered endpoints can go stale; configured ones are left to StackExchange.Redis.</summary>
    internal async Task ScanStaleEndpointsAsync(bool triggered = false)
    {
        if (_disposed || _staleScanDisabled || Volatile.Read(ref _reconnecting) > 0)
        {
            return;
        }

        var lazy = _lazyCacheConnectionMultiplexer;
        if (!lazy.IsValueCreated || !lazy.Value.IsCompletedSuccessfully)
        {
            return;
        }

        if (Interlocked.CompareExchange(ref _staleScanRunning, 1, 0) != 0)
        {
            return;
        }

        try
        {
            if (_scansToSkip > 0)
            {
                // Only the interval counts down the backoff, so a burst of changes cannot cut it short.
                if (!triggered)
                {
                    _scansToSkip--;
                }

                return;
            }

            var changedAt = Volatile.Read(ref _topologyChangedAt);
            var topologyChanged = changedAt != NoTopologyChange && _clock.GetElapsedTime(changedAt) >= TopologyChangeSettleTime;
            var (stale, judged) = await FindStaleEndpointsAsync(lazy.Value.Result, topologyChanged).ConfigureAwait(false);
            _scanFailures = 0;
            if (!ReferenceEquals(_lazyCacheConnectionMultiplexer, lazy))
            {
                return; // judged a connection since replaced, so the change stays for the replacement
            }

            if (stale is null)
            {
                DisableStaleEndpointScan(lazy);
                return;
            }

            if (stale.Count == 0)
            {
                ForgetTopologyChange(topologyChanged && judged, changedAt);
                return;
            }

            _telemetryProvider.TryTrackEvent(
                "Redis.StaleEndpointDetected",
                [
                    new("EndPoints", string.Join(";", stale.Select(FormatEndPoint))),
                    new("Threshold", _staleEndpointThreshold.ToString()),
                ]);
            ForceReconnect(lazy); // the timestamps stay until a scan of the new multiplexer prunes them, so a failed rebuild is retried next scan
        }
        catch (Exception ex)
        {
            _scansToSkip = Math.Min(1 << Math.Min(++_scanFailures, 7), MaxScanBackoff); // a handshake that never completes fails every refresh; back off instead of tracking it every interval
            _telemetryProvider.TryTrackException(ex);
        }
        finally
        {
            Interlocked.Exchange(ref _staleScanRunning, 0);
        }
    }

    /// <summary>Refreshes the cluster configurations; nothing is read anew when the refresh could not run.</summary>
    internal Task<ClusterRefresh> RefreshClusterConfigurationsAsync(IConnectionMultiplexer multiplexer)
    {
        TaskCompletionSource<ClusterRefresh> refresh;
        lock (_configurationRefreshLock)
        {
            // The client answers false to a second reconfiguration, so a caller that arrives during a refresh takes its answer.
            if (_configurationRefreshes.TryGetValue(multiplexer, out var running))
            {
                return running;
            }

            refresh = new(TaskCreationOptions.RunContinuationsAsynchronously);
            _configurationRefreshes.Add(multiplexer, refresh.Task);
        }

        _ = RunConfigurationRefreshAsync(multiplexer, refresh);
        return refresh.Task;
    }

    internal async Task<ClusterMembership> RefreshClusterMembershipAsync(IConnectionMultiplexer multiplexer)
    {
        // A non-initial reconfigure re-handshakes the configured endpoints only, so only their configuration can become current.
        var configured = multiplexer.GetEndPoints(configuredOnly: true);
        var candidates = multiplexer.GetServers()
            .Where(server => server.IsConnected && Array.IndexOf(configured, server.EndPoint) >= 0)
            .Select(server => (Server: server, Before: _topologyReader.GetConfiguration(server)))
            .ToList();

        if (candidates.Count == 0)
        {
            return ClusterMembership.Inconclusive;
        }

        if (!await ReconfigureQuietlyAsync(multiplexer).ConfigureAwait(false))
        {
            return ClusterMembership.Inconclusive;
        }

        var unchanged = false;
        var neverConfigured = false;
        foreach (var (server, before) in candidates)
        {
            var after = _topologyReader.GetConfiguration(server);
            if (after is null)
            {
                neverConfigured |= before is null && server.IsConnected;
            }
            else if (ReferenceEquals(after, before))
            {
                unchanged = true; // a landed re-read installs a new instance, so the same one means this node's refresh failed
            }
            else if (server.IsConnected)
            {
                _nullTopologyRefreshes = 0;
                return new(Conclusive: true, _topologyReader.GetMembers(after));
            }
        }

        if (unchanged || !neverConfigured)
        {
            _nullTopologyRefreshes = 0;
            return ClusterMembership.Inconclusive;
        }

        // A node with no configuration may have lost only the topology reply; a persistent absence means it cannot answer it.
        // The streak belongs to the multiplexer it was observed on, so a rebuilt one starts over.
        if (!ReferenceEquals(_nullTopologyMultiplexer, multiplexer))
        {
            _nullTopologyMultiplexer = multiplexer;
            _nullTopologyRefreshes = 0;
        }

        return ++_nullTopologyRefreshes >= NullTopologyRefreshLimit ? new(Conclusive: true, Members: null) : ClusterMembership.Inconclusive;
    }

    /// <summary>Test seam: a member's connection is a sealed type that cannot be substituted.</summary>
    internal void SetActiveMemberConnectionResolver(Func<IConnectionGroup, object?> resolver) => _activeMemberConnection = resolver;

#pragma warning disable IDE0079 // Remove unnecessary suppression
    [SuppressMessage("SonarQube", "S3011:Reflection should not be used to create instances of types", Justification = "By design")]
#pragma warning restore IDE0079 // Remove unnecessary suppression
    [ExcludeFromCodeCoverage(Justification = "Reflects into StackExchange.Redis private fields (server/interactive/physical) — values only exist on a live multiplexer with established physical connections.")]
    internal ReadWriteStatus? GetMasterPhysicalConnectionMetrics(IConnectionMultiplexer multiplexer)
    {
        // GetServers, not GetServer per endpoint: a closed multiplexer still lists its endpoints but no longer holds their servers.
        if (multiplexer.GetServers().FirstOrDefault(x => !x.IsReplica && x.IsConnected) is not IServer master)
        {
            return null;
        }

        try
        {
#pragma warning disable CS8602 // Dereference of a possibly null reference.
            var serverEndpoint = master.GetType().GetField("server", BindingFlags.NonPublic | BindingFlags.Instance).GetValue(master);
            var interactivePhysicalBridge = serverEndpoint.GetType().GetField("interactive", BindingFlags.NonPublic | BindingFlags.Instance).GetValue(serverEndpoint);
            var physicalConnection = interactivePhysicalBridge.GetType().GetField("physical", BindingFlags.NonPublic | BindingFlags.Instance).GetValue(interactivePhysicalBridge);
            var lastWriteTickCount = physicalConnection.GetType().GetField("lastWriteTickCount", BindingFlags.NonPublic | BindingFlags.Instance).GetValue(physicalConnection);
            var writeStatus = physicalConnection.GetType().GetField("_writeStatus", BindingFlags.NonPublic | BindingFlags.Instance).GetValue(physicalConnection);
            var lastReadTickCount = physicalConnection.GetType().GetField("lastReadTickCount", BindingFlags.NonPublic | BindingFlags.Instance).GetValue(physicalConnection);
            var readStatus = physicalConnection.GetType().GetField("_readStatus", BindingFlags.NonPublic | BindingFlags.Instance).GetValue(physicalConnection);
            var awaitingResponseCount = physicalConnection.GetType().GetMethod("GetSentAwaitingResponseCount", BindingFlags.NonPublic | BindingFlags.Instance).Invoke(physicalConnection, []);
#pragma warning restore CS8602 // Dereference of a possibly null reference.

            return new ReadWriteStatus(
                master.EndPoint,
                Convert.ToInt32(awaitingResponseCount, CultureInfo.InvariantCulture),
                Convert.ToInt32(lastWriteTickCount, CultureInfo.InvariantCulture),
                Convert.ToInt32(writeStatus, CultureInfo.InvariantCulture),
                Convert.ToInt32(lastReadTickCount, CultureInfo.InvariantCulture),
                Convert.ToInt32(readStatus, CultureInfo.InvariantCulture));
        }
        catch (Exception ex)
        {
            _telemetryProvider.TryTrackException(ex);
            return null;
        }
    }

    internal async ValueTask<ConfigurationOptions> CreateConfigurationAsync(CancellationToken cancellationToken)
    {
        var configuration = _redisConfigurationOptionsProvider.GetConfiguration();
        await RedisConnectionConfigurators.ApplyAsync(configuration, _configurators, _redisConfigurationOptionsProvider, cancellationToken).ConfigureAwait(false);
        return configuration;
    }

    // No hook of an IRedisConnectionConfigurator runs here: an endpoint one of them changes is seen only after the connection is made. The default ports are applied to a copy, as the client applies them on connect, so a host given with no port lists the port it connects to.
    private static EndPoint[] ConfiguredEndPointsOf(IRedisConfigurationOptionsProvider provider)
    {
        try
        {
            var configuration = provider.GetConfiguration().Clone();
            configuration.SetDefaultPorts();
            return [.. configuration.EndPoints];
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return [];
        }
    }

    [ExcludeFromCodeCoverage(Justification = "Only called from the excluded OnInternalConnection* event handlers.")]
#pragma warning disable IDE0079 // Remove unnecessary suppression
    [SuppressMessage("SonarQube", "S3011:Reflection should not be used to create instances of types", Justification = "By design")]
#pragma warning restore IDE0079 // Remove unnecessary suppression
    private static object? ResolveActiveMemberConnection(IConnectionGroup group)
    {
        if (group.ActiveMember is not { } member)
        {
            return null;
        }

        // ConnectionGroupMember.Multiplexer is internal upstream; raised with StackExchange.Redis.
        var accessor = MemberConnection ??= member.GetType().GetProperty(
            "Multiplexer",
            BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic);
        return accessor?.GetValue(member);
    }

    private static KeyValuePair<string, string>[] GetEventProperties(ConnectionFailedEventArgs e) =>
    [
        new(nameof(e.EndPoint), e.EndPoint?.ToString() ?? string.Empty),
        new(nameof(e.FailureType), e.FailureType.ToString()),
        new("ExceptionMessage", e.Exception?.Message ?? string.Empty),
        new("ExceptionType", e.Exception?.GetType()?.FullName ?? string.Empty),
    ];

    private Lazy<Task<IConnectionMultiplexer>> CreateLazyConnection() =>
        new(() =>
        {
            if (!TryHoldLifetime())
            {
                return Task.FromException<IConnectionMultiplexer>(new ObjectDisposedException(nameof(RedisConnector)));
            }

            try
            {
                // Started even if Dispose has run, so the connection a requested connect makes is still disposed.
                return Task.Run(ConnectOwnedAsync, CancellationToken.None);
            }
            catch (Exception ex)
            {
                ReleaseLifetime();
                return Task.FromException<IConnectionMultiplexer>(ex);
            }
        });

    private async Task<IConnectionMultiplexer> ConnectOwnedAsync()
    {
        IConnectionMultiplexer multiplexer;
        try
        {
            multiplexer = await CreateConnectionMultiplexerAsync(_lifetimeToken).ConfigureAwait(false);
        }
        finally
        {
            ReleaseLifetime();
        }

        bool disposed;
        lock (_swapLock)
        {
            disposed = _disposed;
        }

        if (disposed)
        {
            // Dispose can run before this task is published, and then has nothing to dispose it through.
            TryDisposeMultiplexer(multiplexer);
            throw new ObjectDisposedException(nameof(RedisConnector));
        }

        if (Interlocked.Exchange(ref _selectProbeStarted, 1) == 0)
        {
            SelectProbe = Task.Run(() => ProbeSelectAsync(multiplexer), CancellationToken.None);
            SelectProbe.Forget();
        }

        return multiplexer;
    }

    private async Task WaitForConnectionAsync(CancellationToken cancellationToken)
    {
        var task = GetConnectionTask();
        task.Forget();
        await task.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    private Task<IConnectionMultiplexer> GetConnectionTask()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        var lazy = _lazyCacheConnectionMultiplexer;
        if (!lazy.IsValueCreated || !lazy.Value.IsFaulted)
        {
            return lazy.Value;
        }

        lock (_swapLock)
        {
            var current = _lazyCacheConnectionMultiplexer;
            if (!_disposed && current.IsValueCreated && current.Value.IsFaulted)
            {
                _ = current.Value.Exception;
                _lazyCacheConnectionMultiplexer = CreateLazyConnection();
            }

            return _lazyCacheConnectionMultiplexer.Value;
        }
    }

    private void ForceReconnect(Lazy<Task<IConnectionMultiplexer>> current)
    {
        if (_disposed || !ReferenceEquals(_lazyCacheConnectionMultiplexer, current))
        {
            return;
        }

        if (!current.IsValueCreated || !current.Value.IsCompleted)
        {
            return;
        }

        if (!TryHoldLifetime())
        {
            return;
        }

        // Not cancellable: the body has to run to release the hold it was queued with.
        ReconnectTask = Task.Run(() => ReconnectAsync(current), CancellationToken.None);
        ReconnectTask.Forget();
    }

    private async Task CloseAndDisposeAsync(Task<IConnectionMultiplexer> multiplexerTask)
    {
        IConnectionMultiplexer multiplexer;
        try
        {
            multiplexer = await multiplexerTask.ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _telemetryProvider.TryTrackException(ex);
            return;
        }

        try
        {
            await multiplexer.CloseAsync(allowCommandsToComplete: true).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _telemetryProvider.TryTrackException(ex);
        }
        finally
        {
            TryDisposeMultiplexer(multiplexer);
        }
    }

    [ExcludeFromCodeCoverage(Justification = "Reads server.Version off a live IConnectionMultiplexer endpoint — needs a real Redis to exercise.")]
    private Version GetVersion()
    {
        Version defaultVersion = new Version(6, 0);

        [ExcludeFromCodeCoverage(Justification = "Fallback version resolution reached only when reading server.Version off a live connection fails.")]
        Version DefaultVersion()
        {
            if (Version.TryParse(_redisOptions.DefaultVersion, out var version))
            {
                return version;
            }

            if (string.IsNullOrWhiteSpace(_redisOptions.ConnectionString))
            {
                return defaultVersion;
            }
            try
            {
                var configuration = _redisConfigurationOptionsProvider.GetConfiguration();
                return configuration.DefaultVersion;
            }
            catch (Exception)
            {
                return defaultVersion;
            }
        }

        try
        {
            var endpoint = ConnectionMultiplexer.GetEndPoints().FirstOrDefault();
            if (endpoint == null)
            {
                return defaultVersion;
            }

            var server = ConnectionMultiplexer.GetServer(endpoint);
            return server.Version;
        }
        catch (Exception ex)
        {
            _telemetryProvider.TryTrackException(ex);
            return DefaultVersion();
        }
    }

    private void Dispose(bool disposing)
    {
        if (disposing)
        {
            Lazy<Task<IConnectionMultiplexer>> lazy;
            bool first;
            lock (_swapLock)
            {
                first = !_disposed;
                _disposed = true;
                lazy = _lazyCacheConnectionMultiplexer;
            }

            if (first)
            {
                EndLifetime();
            }

            DisposeWhenCreated(lazy);
            _hangDetectionTimer?.Dispose();
            _staleEndpointTimer?.Dispose();
        }
    }

    /// <summary>Stops a connection factory still retrying or acquiring a token.</summary>
    private async Task ReconnectAsync(Lazy<Task<IConnectionMultiplexer>> current)
    {
        try
        {
            if (Interlocked.CompareExchange(ref _reconnecting, 1, 0) != 0)
            {
                return;
            }

            try
            {
                IConnectionMultiplexer newMultiplexer;
                try
                {
                    newMultiplexer = await CreateConnectionMultiplexerAsync(_lifetimeToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (_lifetimeToken.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception ex)
                {
                    _telemetryProvider.TryTrackException(ex);
                    return;
                }

                Task<IConnectionMultiplexer> previousTask;
                lock (_swapLock)
                {
                    if (_disposed || !ReferenceEquals(_lazyCacheConnectionMultiplexer, current))
                    {
                        TryDisposeMultiplexer(newMultiplexer);
                        return;
                    }

                    previousTask = current.Value;
                    var swapped = new Lazy<Task<IConnectionMultiplexer>>(() => Task.FromResult(newMultiplexer));
                    _ = swapped.Value;
                    _lazyCacheConnectionMultiplexer = swapped;
                }

                // A refused record must not cost the reconnect: the multicast and the retired connection follow.
                _telemetryProvider.TryTrackEvent("Redis.ForcedReconnect");

                OnReconnected.TryRaise(_telemetryProvider, handler => handler(this, EventArgs.Empty));

                await CloseAndDisposeAsync(previousTask).ConfigureAwait(false);
            }
            finally
            {
                Interlocked.Exchange(ref _reconnecting, 0);
            }
        }
        finally
        {
            ReleaseLifetime();
        }
    }

    private void EndLifetime()
    {
        try
        {
            _lifetime.Cancel();
        }
        catch (AggregateException ex)
        {
            _telemetryProvider.TryTrackException(ex);
        }

        lock (_lifetimeLock)
        {
            _lifetimeEnded = true;
            DisposeLifetimeWhenReleased();
        }
    }

    /// <summary>False once Dispose has run, so no connect starts with a token whose source may be gone.</summary>
    private bool TryHoldLifetime()
    {
        lock (_lifetimeLock)
        {
            if (_lifetimeEnded)
            {
                return false;
            }

            _lifetimeHolders++;
            return true;
        }
    }

    private void ReleaseLifetime()
    {
        lock (_lifetimeLock)
        {
            _lifetimeHolders--;
            DisposeLifetimeWhenReleased();
        }
    }

    private void DisposeLifetimeWhenReleased()
    {
        if (_lifetimeEnded && _lifetimeHolders == 0)
        {
            _lifetime.Dispose();
        }
    }

    private void DisposeWhenCreated(Lazy<Task<IConnectionMultiplexer>> lazy)
    {
        if (!lazy.IsValueCreated)
        {
            return;
        }

        var multiplexerTask = lazy.Value;
        if (multiplexerTask.IsCompletedSuccessfully)
        {
            TryDisposeMultiplexer(multiplexerTask.Result);
            return;
        }

        _ = multiplexerTask.ContinueWith(
            t =>
            {
                if (t.IsCompletedSuccessfully)
                {
                    TryDisposeMultiplexer(t.Result);
                }
                else
                {
                    _ = t.Exception;
                }
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    private async Task<(List<EndPoint>? Stale, bool Judged)> FindStaleEndpointsAsync(IConnectionMultiplexer multiplexer, bool topologyChanged)
    {
        var now = _clock.GetTimestamp();
        var configured = multiplexer.GetEndPoints(configuredOnly: true);
        IServer? connected = null;
        var disconnected = new List<IServer>();
        foreach (var server in multiplexer.GetServers())
        {
            if (server.IsConnected)
            {
                connected ??= server;
            }
            else if (Array.IndexOf(configured, server.EndPoint) < 0)
            {
                disconnected.Add(server);
            }
        }

        foreach (var endpoint in _disconnectedSince.Keys.Where(e => !disconnected.Exists(s => s.EndPoint.Equals(e))).ToArray())
        {
            _disconnectedSince.Remove(endpoint);
            _memberConfirmedAt.Remove(endpoint);
        }

        var overdue = SelectOverdue(disconnected, now, topologyChanged);
        if (overdue.Count == 0)
        {
            return ([], true);
        }

        if (connected is null)
        {
            return ([], false);
        }

        var membership = await RefreshClusterMembershipAsync(multiplexer).ConfigureAwait(false);
        if (!membership.Conclusive)
        {
            return ([], false);
        }

        if (membership.Members is null)
        {
            return (null, true);
        }

        var confirmed = overdue.Where(membership.Members.Contains).ToList();
        RecordConfirmedMembers(confirmed, now);
        return (overdue.Except(confirmed).ToList(), true);
    }

    private List<EndPoint> SelectOverdue(List<IServer> disconnected, long now, bool topologyChanged)
    {
        var overdue = new List<EndPoint>();
        foreach (var endpoint in disconnected.Select(s => s.EndPoint))
        {
            var firstSeen = !_disconnectedSince.TryGetValue(endpoint, out var since);
            if (firstSeen)
            {
                _disconnectedSince[endpoint] = now;
            }

            // A topology change is the evidence both the threshold and a recent confirmation wait for; membership
            // still decides, and a node confirmed a moment ago may be the one that has just left.
            if (topologyChanged
                || (!firstSeen && _clock.GetElapsedTime(since, now) >= _staleEndpointThreshold && !IsRecentlyConfirmedMember(endpoint, now)))
            {
                overdue.Add(endpoint);
            }
        }

        return overdue;
    }

    /// <summary>A member the cluster still lists is asked about again only once per threshold, and reported the first time.</summary>
    private void RecordConfirmedMembers(List<EndPoint> confirmed, long now)
    {
        var firstTime = confirmed.Where(endpoint => !_memberConfirmedAt.ContainsKey(endpoint)).ToList();
        foreach (var endpoint in confirmed)
        {
            _memberConfirmedAt[endpoint] = now;
        }

        if (firstTime.Count > 0)
        {
            _telemetryProvider.TryTrackEvent(
                "Redis.StaleEndpointStillAMember",
                [
                    new("EndPoints", string.Join(";", firstTime.Select(FormatEndPoint))),
                    new("Threshold", _staleEndpointThreshold.ToString()),
                ]);
        }
    }

    private bool IsRecentlyConfirmedMember(EndPoint endpoint, long now) =>
        _memberConfirmedAt.TryGetValue(endpoint, out var confirmedAt) && _clock.GetElapsedTime(confirmedAt, now) < _staleEndpointThreshold;

    private void DisableStaleEndpointScan(Lazy<Task<IConnectionMultiplexer>> judged)
    {
        lock (_swapLock)
        {
            if (_disposed || !ReferenceEquals(_lazyCacheConnectionMultiplexer, judged))
            {
                return;
            }

            _staleScanDisabled = true;
        }

        _staleEndpointTimer?.Dispose();
        _telemetryProvider.TryTrackEvent("Redis.StaleEndpointScanDisabled", [new("Reason", "NoClusterConfiguration")]);
    }

    private void TryDisposeMultiplexer(IConnectionMultiplexer multiplexer)
    {
        try
        {
            DisposeMultiplexer(multiplexer);
        }
        catch (Exception ex)
        {
            _telemetryProvider.TryTrackException(ex);
        }
    }

    private async ValueTask<IConnectionMultiplexer> CreateConnectionMultiplexerAsync(CancellationToken cancellationToken)
    {
        var multiplexer = ConfigureMultiplexerEvents(await CreateMultiplexerAsync(cancellationToken).ConfigureAwait(false));
        await WaitForHandshakeEndAsync(multiplexer, cancellationToken).ConfigureAwait(false);
        return multiplexer;
    }

    [ExcludeFromCodeCoverage(Justification = "Timer callback driven by hang-detection on live multiplexer metrics — depends on GetMasterPhysicalConnectionMetrics reflection output that only exists on a real Redis connection.")]
    private void OnHangScan()
    {
        if (_disposed || !_lazyCacheConnectionMultiplexer.IsValueCreated)
        {
            return;
        }

        if (Volatile.Read(ref _reconnecting) > 0)
        {
            return;
        }

        var multiplexerTask = _lazyCacheConnectionMultiplexer.Value;
        if (!multiplexerTask.IsCompletedSuccessfully)
        {
            return;
        }

        var lastScanMetrics = _lastMasterMetrics;
        var currentMasterMetrics = GetMasterPhysicalConnectionMetrics(multiplexerTask.Result);
        if (currentMasterMetrics == null)
        {
            return;
        }
        else
        {
            _lastMasterMetrics = currentMasterMetrics;
        }

        if (lastScanMetrics?.EndPoint.Equals(currentMasterMetrics.EndPoint) != true)
        {
            return;
        }

        var now = Environment.TickCount;

        if (IsHangDetected(
                currentMasterMetrics.AwaitingResponseCount,
                now,
                currentMasterMetrics.LastWrite,
                currentMasterMetrics.WriteStatus,
                currentMasterMetrics.LastRead,
                _redisOptions.LastWriteIntervalThresholdMilliseconds,
                _redisOptions.LastReadIntervalThresholdMilliseconds))
        {
            _telemetryProvider.TryTrackEvent(
                "Redis.HangDetected",
                [
                    new("Now", now.ToString(CultureInfo.InvariantCulture)),
                    new("LastWrite", currentMasterMetrics.LastWrite.ToString(CultureInfo.InvariantCulture)),
                    new("LastRead", currentMasterMetrics.LastRead.ToString(CultureInfo.InvariantCulture)),
                ]);

            ForceReconnect();
        }

        _lastMasterMetrics = currentMasterMetrics;
    }

    [ExcludeFromCodeCoverage(Justification = "Wires multiplexer event handlers (ConnectionFailed/Restored/InternalError/ErrorMessage) — fires only from real StackExchange.Redis multiplexer events.")]
    private IConnectionMultiplexer ConfigureMultiplexerEvents(IConnectionMultiplexer multiplexer)
    {
        // Before the handlers go on, not after the swap: a MOVING arriving while the retired one is still
        // current says where this connection is going, and the server never replays it.
        Volatile.Write(ref _newestMultiplexer, multiplexer);
        multiplexer.ConnectionFailed += OnInternalConnectionFailed;
        multiplexer.ConnectionRestored += OnInternalConnectionRestored;
        // Closed over the multiplexer rather than reading the sender: a composite connection can attach this
        // to its children and raise with a child, which belongs to no generation this knows about.
        var maintenanceHandler = new EventHandler<ServerMaintenanceEvent>((raisedBy, e) => OnInternalServerMaintenance(multiplexer, raisedBy, e));
        _maintenanceHandlers.AddOrUpdate(multiplexer, maintenanceHandler);
        multiplexer.ServerMaintenanceEvent += maintenanceHandler;
        if (_redisOptions.EnableStaleEndpointDetection)
        {
            multiplexer.ConfigurationChanged += OnInternalConfigurationChanged;
        }

        if (_redisOptions.LogConnectionFailedEvents)
        {
            multiplexer.InternalError += OnInternalError;
            multiplexer.ErrorMessage += OnInternalErrorMessage;
        }

        return multiplexer;
    }

    [ExcludeFromCodeCoverage(Justification = "Unwires multiplexer event handlers and disposes — only reached from ForceReconnect against a live multiplexer.")]
    private void DisposeMultiplexer(IConnectionMultiplexer multiplexer)
    {
        // Before the handlers come off, so a candidate the swap rejected stops counting as incoming rather than
        // staying the marker until the next one replaces it. Compare-and-clear: a newer candidate may own it.
        Interlocked.CompareExchange(ref _newestMultiplexer, null, multiplexer);
        multiplexer.ConnectionFailed -= OnInternalConnectionFailed;
        multiplexer.ConnectionRestored -= OnInternalConnectionRestored;
        if (_maintenanceHandlers.TryGetValue(multiplexer, out var maintenanceHandler))
        {
            multiplexer.ServerMaintenanceEvent -= maintenanceHandler;
            _maintenanceHandlers.Remove(multiplexer);
        }

        multiplexer.ConfigurationChanged -= OnInternalConfigurationChanged;

        if (_redisOptions.LogConnectionFailedEvents)
        {
            multiplexer.InternalError -= OnInternalError;
            multiplexer.ErrorMessage -= OnInternalErrorMessage;
        }

        multiplexer.Dispose();
    }

    [ExcludeFromCodeCoverage(Justification = "Handler for IConnectionMultiplexer.InternalError — fires only from real Redis transport errors.")]
    private void OnInternalError(object? send, InternalErrorEventArgs e)
    {
        _telemetryProvider.TryTrackEvent(
            "Redis.InternalError",
            [
                new("Endpoint", e.EndPoint?.ToString() ?? string.Empty),
                new("Origin", e.Origin ?? string.Empty),
                new("ExceptionMessage", e.Exception?.Message ?? string.Empty),
                new("ExceptionType", e.Exception?.GetType()?.FullName ?? string.Empty),
            ]);
    }

    [ExcludeFromCodeCoverage(Justification = "Handler for IConnectionMultiplexer.ErrorMessage — fires only from real Redis-side error replies.")]
    private void OnInternalErrorMessage(object? send, RedisErrorEventArgs e)
    {
        _telemetryProvider.TryTrackEvent(
            "Redis.ErrorMessage",
            [
                new("Endpoint", e.EndPoint?.ToString() ?? string.Empty),
                new("Message", e.Message),
            ]);
    }

    [ExcludeFromCodeCoverage(Justification = "Handler for IConnectionMultiplexer.ConnectionRestored — fires only from a real reconnect event.")]
    private void OnInternalConnectionRestored(object? sender, ConnectionFailedEventArgs e)
    {
        OnConnectionRestored.TryRaise(_telemetryProvider, handler => handler(sender, e));
        if (_redisOptions.LogConnectionRestoredEvents)
        {
            _telemetryProvider.TryTrackEvent("Redis.ConnectionRestored", GetEventProperties(e));
        }
    }

    // The client reconfigures when a node restores or a MOVED names one it does not know, so this is the moment a
    // departure becomes visible. Coalesced over the settle time, since one move reconfigures several times.
    private void OnInternalConfigurationChanged(object? sender, EndPointEventArgs e)
    {
        var now = _clock.GetTimestamp();
        if (_disposed || _staleScanDisabled || now < Volatile.Read(ref _ownRefreshQuietUntil))
        {
            return;
        }

        Volatile.Write(ref _topologyChangedAt, now);
        if (Interlocked.CompareExchange(ref _topologyScanScheduled, 1, 0) == 0)
        {
            TopologyScan = ScanOnceTopologySettlesAsync();
            TopologyScan.Forget();
        }
    }

    private async Task ScanOnceTopologySettlesAsync()
    {
        while (true)
        {
            try
            {
                // Settled from the latest change, so a burst is judged once it is over.
                TimeSpan remaining;
                while ((remaining = UntilTopologySettles()) > TimeSpan.Zero)
                {
                    await Task.Delay(remaining, _clock, _lifetimeToken).ConfigureAwait(false);
                }
            }
            finally
            {
                Interlocked.Exchange(ref _topologyScanScheduled, 0);
            }

            // A change landing after the last read but before the flag cleared could not schedule a worker of its own.
            if (UntilTopologySettles() <= TimeSpan.Zero || Interlocked.CompareExchange(ref _topologyScanScheduled, 1, 0) != 0)
            {
                break;
            }
        }

        // A scan it cannot take leaves the change pending, and the next interval's scan judges it.
        await ScanStaleEndpointsAsync(triggered: true).ConfigureAwait(false);
    }

    // Only once the current connection was judged clean: an inconclusive refresh, a rebuild still to prove itself,
    // or a newer change arriving meanwhile each leave it pending.
    private void ForgetTopologyChange(bool judgedClean, long changedAt)
    {
        if (judgedClean)
        {
            Interlocked.CompareExchange(ref _topologyChangedAt, NoTopologyChange, changedAt);
        }
    }

    private TimeSpan UntilTopologySettles()
    {
        var changedAt = Volatile.Read(ref _topologyChangedAt);
        return changedAt == NoTopologyChange ? TimeSpan.Zero : TopologyChangeSettleTime - _clock.GetElapsedTime(changedAt);
    }

    // Removed before it completes, so no later caller is handed a finished refresh.
    private async Task RunConfigurationRefreshAsync(IConnectionMultiplexer multiplexer, TaskCompletionSource<ClusterRefresh> refresh)
    {
        try
        {
            var read = await ReadClusterConfigurationsAsync(multiplexer).ConfigureAwait(false);
            ForgetConfigurationRefresh(multiplexer);
            refresh.SetResult(read);
        }
        catch (Exception ex)
        {
            ForgetConfigurationRefresh(multiplexer);
            refresh.SetException(ex);
        }
    }

    private void ForgetConfigurationRefresh(IConnectionMultiplexer multiplexer)
    {
        lock (_configurationRefreshLock)
        {
            _configurationRefreshes.Remove(multiplexer);
        }
    }

    private async Task<ClusterRefresh> ReadClusterConfigurationsAsync(IConnectionMultiplexer multiplexer)
    {
        // Disconnected servers too: one that reconnects without being read again still holds what it had.
        var held = new Dictionary<EndPoint, object>();
        foreach (var server in multiplexer.GetServers())
        {
            if (_topologyReader.GetConfiguration(server) is { } configuration)
            {
                held[server.EndPoint] = configuration;
            }
        }

        var instances = held.Values.ToHashSet(ReferenceEqualityComparer.Instance);
        var quietUntil = Volatile.Read(ref _ownRefreshQuietUntil);
        if (!await ReconfigureQuietlyAsync(multiplexer).ConfigureAwait(false))
        {
            // Nothing was reconfigured here, and the client's next change may be the one that holds the guard.
            Volatile.Write(ref _ownRefreshQuietUntil, quietUntil);
            return new([], held);
        }

        // A landed re-read installs a new instance, so a server still holding the one it had was not read again.
        var read = multiplexer.GetServers()
            .Where(static server => server.IsConnected)
            .Select(_topologyReader.GetConfiguration)
            .OfType<object>()
            .Where(configuration => !instances.Contains(configuration));
        return new([.. read], held);
    }

    // The client's own handshake reads CLUSTER NODES as an internal call, so AllowAdmin does not apply; false means another reconfiguration held the guard.
    // Quiet on both sides: the client reports this reconfiguration later, on a worker, and taking it for news would loop.
    private async Task<bool> ReconfigureQuietlyAsync(IConnectionMultiplexer multiplexer)
    {
        QuietTopologyChanges();
        var refreshed = await multiplexer.ConfigureAsync().ConfigureAwait(false);
        QuietTopologyChanges();
        return refreshed;
    }

    private void QuietTopologyChanges() =>
        Volatile.Write(ref _ownRefreshQuietUntil, _clock.GetTimestamp() + (long)Math.Ceiling(_staleEndpointScanInterval.Ticks * (double)_clock.TimestampFrequency / TimeSpan.TicksPerSecond));

    private void OnInternalServerMaintenance(IConnectionMultiplexer owner, object? raisedBy, ServerMaintenanceEvent e)
    {
        // Only a MOVING is scoped to the connection it arrived on, naming that connection's replacement. The
        // rest are broadcast to every node, and a retired connection may be the only one that observed one --
        // so filtering those by generation could lose it, where letting them through costs at worst a duplicate.
#pragma warning disable SER010 // Server-native maintenance notifications are for evaluation purposes only
        var connectionScoped = e is PushMaintenanceEvent { NotificationType: MaintenanceNotificationType.Moving };
#pragma warning restore SER010
        if (connectionScoped && (!IsCurrentOrIncoming(owner) || !IsFromTheActiveGroupMember(owner, raisedBy)))
        {
            return;
        }

        ServerMaintenance.TryRaise(_telemetryProvider, handler => handler(owner, e));
    }

    // A group hands our handler to each of its members, so a MOVING can arrive from one the cache is not using.
    // Which member is active is public; the connection behind it is not, so it is read reflectively and the
    // check is skipped whenever that fails -- a spare notice costs a record, a lost one costs the handoff.
    private bool IsFromTheActiveGroupMember(IConnectionMultiplexer owner, object? raisedBy)
    {
        if (owner is not IConnectionGroup group)
        {
            return true;
        }

        try
        {
            var active = _activeMemberConnection(group);
            return active is null || ReferenceEquals(active, raisedBy);
        }
        catch (Exception ex)
        {
            _telemetryProvider.TryTrackException(ex);
            return true;
        }
    }


    // The generation carrying commands, or the one about to: the replacement is subscribed before it is published.
    private bool IsCurrentOrIncoming(object? sender)
    {
        if (ReferenceEquals(Volatile.Read(ref _newestMultiplexer), sender))
        {
            return true;
        }

        var lazy = _lazyCacheConnectionMultiplexer;
        return lazy.IsValueCreated
            && lazy.Value.IsCompletedSuccessfully
            && ReferenceEquals(lazy.Value.Result, sender);
    }

    [ExcludeFromCodeCoverage(Justification = "Handler for IConnectionMultiplexer.ConnectionFailed — fires only from a real connection-drop event.")]
    private void OnInternalConnectionFailed(object? sender, ConnectionFailedEventArgs e)
    {
        // Still raised, since the connection did drop; only the telemetry separates a handoff or reauthentication
        // from a failure, so a deliberate drop does not raise the alert it exists to avoid.
        OnConnectionFailed.TryRaise(_telemetryProvider, handler => handler(sender, e));
        if (_redisOptions.LogConnectionFailedEvents)
        {
            _telemetryProvider.TryTrackEvent(
                ConnectionFailedEvent.NameFor(e.FailureType),
                GetEventProperties(e));
        }
    }

    private async ValueTask<IConnectionMultiplexer> CreateMultiplexerAsync(CancellationToken cancellationToken)
    {
        var configuration = await CreateConfigurationAsync(cancellationToken).ConfigureAwait(false);
        if (_redisOptions.DedicatedThreads)
        {
            // Read per physical connection when it opens, so it must be set before connecting; never cleared, since other connections may rely on it.
            StackExchange.Redis.ConnectionMultiplexer.SetFeatureFlag(DedicatedThreadsFeatureFlag, true);
        }
        return await _connectionMultiplexerFactory.CreateAsync(configuration, cancellationToken).ConfigureAwait(false);
    }

    [ExcludeFromCodeCoverage(Justification = "Carrier record for GetMasterPhysicalConnectionMetrics, which is itself excluded as reflection-on-live-Redis-only.")]
    internal sealed record ReadWriteStatus(EndPoint EndPoint, int AwaitingResponseCount, int LastWrite, int WriteStatus, int LastRead, int ReadStatus);
}
