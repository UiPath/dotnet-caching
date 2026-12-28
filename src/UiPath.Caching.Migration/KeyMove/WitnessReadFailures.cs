namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What one read of the witness tells its caller beside the value: a side that failed to answer, and what a miss saw. The read sets it, the caller reads it after the read ends.</summary>
internal sealed class WitnessReadFailures
{
    private int _source;
    private int _moved;

    public bool SourceUnanswered => Volatile.Read(ref _source) == 1;

    /// <summary>A side answered under another identity than the reader's.</summary>
    public bool IdentityMoved => Volatile.Read(ref _moved) == 1;

    /// <summary>What a read that found neither copy saw; null for a read that found a value or never compared the copies.</summary>
    internal FillEvidence? Evidence { get; set; }

    /// <summary>What a miss under <paramref name="state"/> gives a later fill: the evidence, or the identity alone; null when the state's reads compare no copies.</summary>
    internal FillEvidence? MissUnder(StateRecord state) =>
        Evidence ?? (InstanceWritePrograms.FillSide(state) is { } side ? new FillEvidence(state.Id, side) : null);

    internal void Unanswered(RecordSide side, Exception exception)
    {
        if (side == RecordSide.Src && exception is RedisConnectionException or TimeoutException)
        {
            Volatile.Write(ref _source, 1);
        }
    }

    internal void Moved() => Volatile.Write(ref _moved, 1);
}
