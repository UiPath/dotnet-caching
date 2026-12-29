namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The generations of both sides of an instance move in the mode the node uses at the time of the read. A generation of one mode never equals one of the other.</summary>
internal sealed class EvidenceGenerations(IGenerationSource strong, MoveMarks marks, EvidenceMode mode) : IGenerationSource
{
    /// <summary>The marks while the node uses them; null in the strong mode.</summary>
    public MoveMarks? Marks => mode.Simple ? marks : null;

    public async Task<ServerGeneration?> ReadAsync(RecordSide side, CancellationToken cancellationToken)
    {
        if (Marks is { } used)
        {
            return await used.Generations.ReadAsync(side, cancellationToken).ConfigureAwait(false);
        }

        var generation = await strong.ReadAsync(side, cancellationToken).ConfigureAwait(false);
        if (generation is null)
        {
            mode.Doubt();
        }

        return generation;
    }
}
