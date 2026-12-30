using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>An instance move with <c>RouterBuilder.UseInstanceMove</c>: the groups and caches move from <see cref="Source"/> to the router's own connection.</summary>
public sealed class InstanceMoveOptions
{
    /// <summary>The connection to the instance the data leaves.</summary>
    public required IRedisConnector Source { get; init; }

    /// <summary>The stage of each group, read on every leader pass.</summary>
    public required IMigrationStageSource StageSource { get; init; }

    /// <summary>The groups the move drives, in the order in which they move; each is registered with <see cref="KeyMoveBuilder.AddGroup"/>. A group starts only once every group before it is done and swept.</summary>
    public required IReadOnlyList<string> Groups { get; init; }

    /// <summary>How far Redis time on the destination can fall behind elapsed time, including a change of primary; a deployment fact with no default. It comes off the time a step has to commit, so keep it small.</summary>
    public TimeSpan? ClockRegressionBound { get; init; }

    /// <summary>The app's promise that no code relies on two keys of the moved caches sharing a hash slot; without it the move does not start.</summary>
    /// <remarks>The library cannot see this: a script, transaction or multi-key command of the app on two moved keys can fail once they are on another instance.</remarks>
    public bool SlotIndependent { get; init; }

    /// <summary>
    /// The connection to the instance the data goes to; null for the application's own connector. Set it to keep the application's other caches,
    /// which the move does not cover, on the connector they use now: the router's stack, node entries and records then use this connector.
    /// The connector's own key prefix is the destination's, and its reads go to the primary; the application's Redis options (<c>KeyPrefix</c>, <c>ReadFrom</c>) keep describing the application's connector.
    /// The caller owns it: the router does not dispose it, so it must outlive the router.
    /// It must reach a different Redis database from the application's own connection. To move within the application's own database, pass the application's connector object or leave this unset:
    /// a second connector to the same database and stream scope runs a second stream maintainer with the router's retention settings.
    /// </summary>
    public IRedisConnector? Destination { get; init; }

    /// <summary>
    /// The operator's assertion that <see cref="Destination"/> is isolated from the application's own Redis server and database: no set cache of the application and no stream maintainer of it reaches the destination. Needed with a named destination when the application has Redis set caches the move does not touch, or registers a stream maintainer beside the router's stack, whatever transport the stack selects later (an operator on Pub/Sub may need it too); without it creating the router throws.
    /// </summary>
    /// <remarks>The library never proves it, and the operator guarantees it. The check runs once, when the router is created, from the registrations and the configuration alone, so it resolves no topic factory and opens no connection, and a refusal throws <see cref="InvalidOperationException"/> before anything starts: it refuses when the destination and the application are configured with an identical endpoint (host and port, whatever the database index), and catches nothing else, so aliases, proxies, replicas and DNS names are not covered. A connector that lists no endpoint gives no evidence. The router section's <c>InstanceMove:DestinationIsolated</c> sets it too.</remarks>
    public bool DestinationIsolated { get; init; }

    /// <summary>The key pattern of the source's own maintainer, when one sweeps the source; null when none does.</summary>
    public string? SourceMaintainerSearchPattern { get; init; }

    internal InstanceMoveSpec ToSpec() => new([.. Groups], Source, StageSource, SourceMaintainerSearchPattern)
    {
        ClockRegressionBound = ClockRegressionBound,
        SlotIndependent = SlotIndependent,
        Destination = Destination,
        DestinationIsolated = DestinationIsolated,
    };
}
