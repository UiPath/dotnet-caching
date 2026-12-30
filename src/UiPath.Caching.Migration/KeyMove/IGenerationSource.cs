namespace UiPath.Caching.Migration.KeyMove;

// An unreadable generation is unknown even if the connection counter did not change.
internal interface IGenerationSource
{
    Task<ServerGeneration?> ReadAsync(RecordSide side, CancellationToken cancellationToken);

    bool MatchesProof(RecordSide side, ServerGeneration generation, ConnectionProof proof) => generation.Includes(proof.RunId, proof.ReplicationId);

    // Each side proves itself, so the two are read at the same time.
    async Task<GenerationPair?> ReadPairAsync(CancellationToken cancellationToken)
    {
        var src = ReadAsync(RecordSide.Src, cancellationToken);
        var dst = ReadAsync(RecordSide.Dst, cancellationToken);
        await Task.WhenAll(src, dst).ConfigureAwait(false);
        return await src.ConfigureAwait(false) is { } source && await dst.ConfigureAwait(false) is { } destination ? new GenerationPair(source, destination) : null;
    }
}
