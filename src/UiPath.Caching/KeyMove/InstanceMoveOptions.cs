using UiPath.Caching.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed record InstanceMoveOptions(
    string Group,
    string[] Groups,
    IRedisConnector Source,
    IMigrationStageSource StageSource,
    string? SourceMaintainerSearchPattern = null)
{
    private const string MissingClockBound = "The instance move needs ClockRegressionBound: how far Redis time on the destination can fall behind elapsed time, including a change of primary.";
    private const string NegativeClockBound = "The instance move's ClockRegressionBound cannot be negative.";

    /// <summary>How far Redis time on the destination can fall behind elapsed time, including a change of primary; a deployment fact with no default.</summary>
    public TimeSpan? ClockRegressionBound { get; init; }

    /// <summary>The application's promise that no code relies on its keys sharing one slot, which a move to another instance can break; false until the application makes it.</summary>
    public bool SlotIndependent { get; init; }

    public void Validate(RedisReadFrom sourceReadFrom, RedisReadFrom destinationReadFrom, bool keyMoveConfigured)
    {
        ArgumentNullException.ThrowIfNull(Source);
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
        MoveKeyNames.ValidateName(Group, nameof(Group));
        var groups = new HashSet<string>(StringComparer.Ordinal);
        foreach (var group in Groups)
        {
            MoveKeyNames.ValidateName(group, nameof(Groups));
            if (!groups.Add(group))
            {
                throw new InvalidOperationException($"The instance move group '{group}' is listed twice.");
            }
        }

        if (!groups.Contains(Group))
        {
            throw new InvalidOperationException($"The instance move group '{Group}' is not listed.");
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
