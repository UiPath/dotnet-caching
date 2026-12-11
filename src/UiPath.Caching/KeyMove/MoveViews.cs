using System.Globalization;
using System.Text;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;
using UiPath.Caching.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>The connector views of an instance move: a prefixed view and a raw view of each instance.</summary>
/// <remarks>
/// The prefixed views carry data, fences, control records, the claim, node list, locks and events; the raw views are for scans only. The key map
/// strips and restores the Src connection prefix. The views keep the connectors and resolve their databases on every access, because a reconnect
/// replaces and disposes the multiplexer.
/// </remarks>
internal sealed class MoveViews : IDisposable
{
    private const string UntaggedSourcePrefix =
        "The source connector's key prefix must be one hash tag and a colon, such as '{{app}}:', so the move's records share the slot of the app's keys. Set the source connector's key prefix to that form; it is '{0}'.";

    private readonly Func<IDatabase> _source;
    private readonly Func<IDatabase> _destination;

    private MoveViews(Func<IDatabase> source, Func<IDatabase> destination, string sourcePrefix, string destinationPrefix, ConnectionChanges changes)
    {
        _source = source;
        _destination = destination;
        SourcePrefix = sourcePrefix;
        DestinationPrefix = destinationPrefix;
        Changes = changes;
    }

    /// <summary>The Src view, resolved from the connector on every access, so a reconnect is followed.</summary>
    public IDatabase SourcePrefixed => _source();

    /// <summary>Scans only: patterns start with <see cref="SourcePrefix"/> and results are stripped by <see cref="ToLogical"/>.</summary>
    public IDatabase SourceRaw
    {
        get
        {
            var prefixed = SourcePrefixed;
            return prefixed.Multiplexer.GetDatabase(prefixed.Database);
        }
    }

    /// <summary>The Dst view, resolved from the connector on every access.</summary>
    public IDatabase Destination => _destination();

    /// <summary>The prefix the Src connection puts in front of every key; empty for none.</summary>
    public string SourcePrefix { get; }

    /// <summary>The prefix the Dst connection puts in front of every key; empty for none.</summary>
    public string DestinationPrefix { get; }

    /// <summary>Connection events on both servers, for the promotion's abandon rule.</summary>
    public ConnectionChanges Changes { get; }

    public static async Task<MoveViews> CreateAsync(
        IRedisConnector destination,
        RedisCacheOptions sourceCacheOptions,
        RedisCacheOptions destinationCacheOptions,
        bool keyMoveConfigured,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(sourceCacheOptions);
        ArgumentNullException.ThrowIfNull(destinationCacheOptions);
        var options = destinationCacheOptions.InstanceMove ?? throw new InvalidOperationException("An instance move is not configured.");
        var prefixes = new ConfiguredPrefixes(sourceCacheOptions.KeyPrefix, destinationCacheOptions.KeyPrefix);
        return await CreateAsync(options, destination, prefixes, sourceCacheOptions.ReadFrom, destinationCacheOptions.ReadFrom, keyMoveConfigured, logger, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>The views of an instance move from <see cref="InstanceMoveSpec.Source"/> to <paramref name="destination"/>, with the options validated and the source prefix tagged.</summary>
    public static async Task<MoveViews> CreateAsync(
        InstanceMoveSpec options,
        IRedisConnector destination,
        ConfiguredPrefixes configured,
        RedisReadFrom sourceReadFrom,
        RedisReadFrom destinationReadFrom,
        bool keyMoveConfigured,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate(sourceReadFrom, destinationReadFrom, keyMoveConfigured);
        if (ReferenceEquals(options.Source, destination))
        {
            throw new InvalidOperationException("The source and destination of an instance move must use separate connectors.");
        }

        var views = await CreateAsync(options.Source, destination, configured, logger, cancellationToken).ConfigureAwait(false);
        if (views.SourcePrefix.StartsWith('{') && views.SourcePrefix.EndsWith("}:", StringComparison.Ordinal) &&
            views.SourcePrefix.IndexOf('}') == views.SourcePrefix.Length - 2 && RedisHashTag.HasValidTag(views.SourcePrefix))
        {
            return views;
        }

        var found = views.SourcePrefix;
        views.Dispose();
        throw new InvalidOperationException(string.Format(CultureInfo.InvariantCulture, UntaggedSourcePrefix, found));
    }

    /// <param name="configured">The configured key prefix of each connector, which the connector's own prefix detection confirms; empty takes the detected one.</param>
    public static async Task<MoveViews> CreateAsync(IRedisConnector source, IRedisConnector destination, ConfiguredPrefixes configured, ILogger logger, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(destination);
        ArgumentNullException.ThrowIfNull(configured);
        cancellationToken.ThrowIfCancellationRequested();
        RequirePrimaryEndpoints(source.Database.Multiplexer, "source");
        RequirePrimaryEndpoints(destination.Database.Multiplexer, "destination");
        var sourcePrefix = await VerifiedPrefixAsync(source, configured.Source, "source", logger, cancellationToken).ConfigureAwait(false);
        var destinationPrefix = await VerifiedPrefixAsync(destination, configured.Destination, "destination", logger, cancellationToken).ConfigureAwait(false);
        return new MoveViews(() => source.Database, () => destination.Database, sourcePrefix, destinationPrefix, new ConnectionChanges(source, destination));
    }

    /// <summary>The prefix the connection of <paramref name="side"/> puts in front of every key; empty for none.</summary>
    public string Prefix(RecordSide side) => side == RecordSide.Src ? SourcePrefix : DestinationPrefix;

    /// <summary>The prefixed view of <paramref name="side"/>.</summary>
    public IDatabase Prefixed(RecordSide side) => side == RecordSide.Src ? SourcePrefixed : Destination;

    /// <summary>Scans only: the view of <paramref name="side"/> with no connection prefix; patterns come from <see cref="ScanPattern"/>.</summary>
    public IDatabase Raw(RecordSide side)
    {
        var prefixed = Prefixed(side);
        return Prefix(side).Length == 0 ? prefixed : prefixed.Multiplexer.GetDatabase(prefixed.Database);
    }

    /// <summary>The scan pattern of <paramref name="side"/> for a logical pattern, in the form the server stores keys.</summary>
    public string ScanPattern(RecordSide side, string logicalPattern) => Prefix(side).Length == 0 ? logicalPattern : MasterScanner.EscapeGlob(Prefix(side)) + logicalPattern;

    /// <summary>a raw Src key without the connection prefix; null for a key outside it, which is not this move's.</summary>
    public string? ToLogical(RedisKey raw)
    {
        var text = (string?)raw;
        return text is not null && text.StartsWith(SourcePrefix, StringComparison.Ordinal) ? text[SourcePrefix.Length..] : null;
    }

    /// <summary>the raw Src key of a logical name.</summary>
    public RedisKey ToRaw(string logical) => SourcePrefix + logical;

    /// <summary>The Src scan pattern for a logical pattern, in the form the server stores keys.</summary>
    public string SourceScanPattern(string logicalPattern) => MasterScanner.EscapeGlob(SourcePrefix) + logicalPattern;

    public void Dispose() => Changes.Dispose();

    /// <summary>Views over fixed databases, with the Src connection prefix known.</summary>
    internal static MoveViews Create(Func<IDatabase> sourcePrefixed, Func<IDatabase> destination, string sourcePrefix, ConnectionChanges changes, string destinationPrefix = "") =>
        new(sourcePrefixed, destination, sourcePrefix, destinationPrefix, changes);

    internal static MoveViews Create(IDatabase sourcePrefixed, IDatabase destination, string sourcePrefix, string destinationPrefix = "") =>
        new(() => sourcePrefixed, () => destination, sourcePrefix, destinationPrefix, new ConnectionChanges(sourcePrefixed.Multiplexer, destination.Multiplexer));

    // The prefix of a connector, from its own detection, held to the bytes its database puts on the wire and to a configured prefix.
    private static async Task<string> VerifiedPrefixAsync(IRedisConnector connector, string configured, string side, ILogger logger, CancellationToken cancellationToken)
    {
        var database = connector.Database;
        var prefix = await ConnectorKeyPrefix.For(connector).GetAsync(database, configured, logger, cancellationToken).ConfigureAwait(false);
        var physical = await ResolvePrefixAsync(database, cancellationToken).ConfigureAwait(false);
        if (!physical.AsSpan().SequenceEqual(Encoding.UTF8.GetBytes(prefix)) ||
            (configured.Length != 0 && !string.Equals(prefix, configured, StringComparison.Ordinal)))
        {
            throw new InvalidOperationException($"The {side} connector's connection prefix could not be verified against its configured prefix.");
        }

        return prefix;
    }

    // The sentinel distinguishes an opaque database from a verified unprefixed database.
    private static Task<byte[]> ResolvePrefixAsync(IDatabase database, CancellationToken cancellationToken) =>
        ConnectorKeyPrefix.ResolveBytesAsync(database, configured: "\0").AsTask().WaitAsync(cancellationToken);

    private static void RequirePrimaryEndpoints(IConnectionMultiplexer multiplexer, string side)
    {
        foreach (var endpoint in multiplexer.GetEndPoints(configuredOnly: true))
        {
            if (multiplexer.GetServer(endpoint).IsReplica)
            {
                throw new InvalidOperationException($"The {side} connector is configured with the replica endpoint {endpoint}.");
            }
        }
    }

    /// <summary>The key prefix configured for each connector of an instance move; empty takes the detected one.</summary>
    internal sealed record ConfiguredPrefixes(string Source, string Destination);
}
