using System.Text;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;
using UiPath.Caching.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>The connector views of an instance move: the Src prefixed view, the Src raw view and one unprefixed Dst view.</summary>
/// <remarks>
/// The Src prefixed view carries data, fences, control records, the claim, node list, locks and events; the Src raw view is for scans only. The key map
/// strips and restores the Src connection prefix. The views keep the connectors and resolve their databases on every access, because a reconnect
/// replaces and disposes the multiplexer.
/// </remarks>
internal sealed class MoveViews : IDisposable
{
    private readonly Func<IDatabase> _source;
    private readonly Func<IDatabase> _destination;

    private MoveViews(Func<IDatabase> source, Func<IDatabase> destination, string sourcePrefix, ConnectionChanges changes)
    {
        _source = source;
        _destination = destination;
        SourcePrefix = sourcePrefix;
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
        return await CreateAsync(options, destination, sourceCacheOptions.KeyPrefix, sourceCacheOptions.ReadFrom, destinationCacheOptions.ReadFrom, keyMoveConfigured, logger, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>The views of an instance move from <see cref="InstanceMoveOptions.Source"/> to <paramref name="destination"/>, with the options validated and the source prefix tagged.</summary>
    public static async Task<MoveViews> CreateAsync(
        InstanceMoveOptions options,
        IRedisConnector destination,
        string configuredSourcePrefix,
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

        var views = await CreateAsync(options.Source, destination, configuredSourcePrefix, logger, cancellationToken).ConfigureAwait(false);
        if (views.SourcePrefix.StartsWith('{') && views.SourcePrefix.EndsWith("}:", StringComparison.Ordinal) &&
            views.SourcePrefix.IndexOf('}') == views.SourcePrefix.Length - 2 && RedisHashTag.HasValidTag(views.SourcePrefix))
        {
            return views;
        }

        views.Dispose();
        throw new InvalidOperationException("The source connector must expose a database with a tagged connection prefix.");
    }

    /// <param name="configuredSourcePrefix">The Src connector's configured key prefix, which the connector's own prefix detection confirms.</param>
    public static async Task<MoveViews> CreateAsync(IRedisConnector source, IRedisConnector destination, string configuredSourcePrefix, ILogger logger, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(destination);
        cancellationToken.ThrowIfCancellationRequested();
        var src = source.Database;
        var dst = destination.Database;
        RequirePrimaryEndpoints(src.Multiplexer, "source");
        RequirePrimaryEndpoints(dst.Multiplexer, "destination");
        if ((await ResolvePrefixAsync(dst, cancellationToken).ConfigureAwait(false)).Length != 0)
        {
            throw new InvalidOperationException("The destination connector must expose a database without a connection prefix.");
        }

        var prefix = await ConnectorKeyPrefix.For(source).GetAsync(src, configuredSourcePrefix, logger, cancellationToken).ConfigureAwait(false);
        var physicalPrefix = await ResolvePrefixAsync(src, cancellationToken).ConfigureAwait(false);
        if (!physicalPrefix.AsSpan().SequenceEqual(Encoding.UTF8.GetBytes(prefix)) ||
            (configuredSourcePrefix.Length != 0 && !string.Equals(prefix, configuredSourcePrefix, StringComparison.Ordinal)))
        {
            throw new InvalidOperationException("The source connector's connection prefix could not be verified against its configured prefix.");
        }

        return new MoveViews(() => source.Database, () => destination.Database, prefix, new ConnectionChanges(source, destination));
    }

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
    internal static MoveViews Create(IDatabase sourcePrefixed, IDatabase destination, string sourcePrefix) =>
        new(() => sourcePrefixed, () => destination, sourcePrefix, new ConnectionChanges(sourcePrefixed.Multiplexer, destination.Multiplexer));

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
}
