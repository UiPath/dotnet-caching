namespace UiPath.Caching.Migration;

/// <summary>What <see cref="MoveModePick.StartAsync"/> reads with: the values the application registers the router and its moves with. The router refuses a registration that names others.</summary>
public sealed class MoveModePickOptions
{
    /// <summary>The connection to the instance the application's data is on before the instance move: <see cref="InstanceMoveOptions.Source"/>.</summary>
    public required IRedisConnector Source { get; init; }

    /// <summary>The connection to the new instance; null while none is configured, which picks the key move and sends no command.</summary>
    public IRedisConnector? Destination { get; init; }

    /// <summary>The groups of the instance move that follows the key moves: <see cref="InstanceMoveOptions.Groups"/>.</summary>
    public required IReadOnlyList<string> Groups { get; init; }

    /// <summary>The application's <c>CacheOptions.KeyNamespace</c>, which names its move claims.</summary>
    public required string KeyNamespace { get; init; }

    /// <summary>The prefix both moves give to <see cref="KeyMoveBuilder.UseLibraryKeyPrefix"/>.</summary>
    public required string LibraryKeyPrefix { get; init; }

    /// <summary>The configuration <c>AddCachingRouter</c> gets; null when the router's section sets neither <c>Separator</c> nor <c>Redis:FormatNegotiation</c>.</summary>
    public IConfiguration? Configuration { get; init; }

    /// <summary>The router's section, as <c>AddCachingRouter</c> gets it.</summary>
    public string SectionName { get; init; } = "Caching";

    /// <summary>The total time the pick repeats a read that gives no decision before it throws <see cref="MoveModePickException"/>; 30 seconds by default, which covers a usual failover. The wait beside a listed router that may run the instance move, 62 seconds by default, does not count.</summary>
    public TimeSpan ReadLimit { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>The pause between two reads; 1 second by default.</summary>
    public TimeSpan RetryPause { get; init; } = TimeSpan.FromSeconds(1);

    public ILogger? Logger { get; init; }

    /// <summary>The clock of the pauses and limits.</summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;
}
