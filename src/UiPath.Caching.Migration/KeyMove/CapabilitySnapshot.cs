namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Each side's capabilities with the generations read before they were probed; null generations when they could not be read.</summary>
internal sealed record CapabilitySnapshot(GenerationPair? Generations, SideCapabilities Source, SideCapabilities Destination)
{
    // Read first, so a primary change during the probes shows as a later generation and the gates refuse.
    public static async Task<CapabilitySnapshot> ReadAsync(IGenerationSource generations, Func<RecordSide, CancellationToken, Task<SideCapabilities>> probe, CancellationToken cancellationToken)
    {
        var read = await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false);
        var source = await probe(RecordSide.Src, cancellationToken).ConfigureAwait(false);
        var destination = await probe(RecordSide.Dst, cancellationToken).ConfigureAwait(false);
        return new CapabilitySnapshot(read, source, destination);
    }

    public SideCapabilities Of(RecordSide side) => side == RecordSide.Src ? Source : Destination;

    public ServerGeneration? GenerationOf(RecordSide side) => side == RecordSide.Src ? Generations?.Src : Generations?.Dst;
}
