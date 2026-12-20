namespace UiPath.Caching.Migration.KeyMove;

internal sealed record InstanceMoveSpec(
    string[] Groups,
    IRedisConnector Source,
    IMigrationStageSource StageSource,
    string? SourceMaintainerSearchPattern = null)
{
    private const string MissingClockBound = "The instance move needs ClockRegressionBound: how far Redis time on the destination can fall behind elapsed time, including a change of primary.";
    private const string NoGroups = "The instance move lists no group.";
    private const string NegativeClockBound = "The instance move's ClockRegressionBound cannot be negative.";

    /// <summary>How far Redis time on the destination can fall behind elapsed time, including a change of primary; a deployment fact with no default.</summary>
    public TimeSpan? ClockRegressionBound { get; init; }

    /// <summary>The application's promise that no code relies on its keys sharing one slot, which a move to another instance can break; false until the application makes it.</summary>
    public bool SlotIndependent { get; init; }

    /// <summary>The operator's assertion that the destination is isolated from the application's server and database; never proved, only refuted by a start probe.</summary>
    public bool DestinationIsolated { get; init; }

    /// <summary>The connection to the destination instance; null for the application's own connector.</summary>
    public IRedisConnector? Destination { get; init; }

    public void Validate(RedisReadFrom sourceReadFrom, RedisReadFrom destinationReadFrom, bool keyMoveConfigured)
    {
        ArgumentNullException.ThrowIfNull(Source);
        if (ReferenceEquals(Source, Destination))
        {
            throw new InvalidOperationException("The source and destination of an instance move must use separate connectors.");
        }
        ArgumentNullException.ThrowIfNull(StageSource);
        ArgumentNullException.ThrowIfNull(Groups);
        if (ClockRegressionBound is not { } bound)
        {
            throw new InvalidOperationException(MissingClockBound);
        }

        if (bound < TimeSpan.Zero)
        {
            throw new InvalidOperationException(NegativeClockBound);
        }

        if (keyMoveConfigured)
        {
            throw new InvalidOperationException("An instance move cannot be configured together with a key move.");
        }

        RequirePrimaryReads(sourceReadFrom, "source");
        RequirePrimaryReads(destinationReadFrom, "destination");
        if (Groups.Length == 0)
        {
            throw new InvalidOperationException(NoGroups);
        }

        var groups = new HashSet<string>(StringComparer.Ordinal);
        foreach (var group in Groups)
        {
            MoveKeyNames.ValidateName(group, nameof(Groups));
            if (!groups.Add(group))
            {
                throw new InvalidOperationException($"The instance move group '{group}' is listed twice.");
            }
        }
    }

    private static void RequirePrimaryReads(RedisReadFrom readFrom, string side)
    {
        if (readFrom != RedisReadFrom.Master)
        {
            throw new InvalidOperationException($"The {side} cache must use primary-only reads during an instance move.");
        }
    }
}
