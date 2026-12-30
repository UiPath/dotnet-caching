namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class InstanceWitness
{
    /// <summary>The most keys one call samples, as the server runs nothing else meanwhile.</summary>
    internal const int SampleBatchLimit = 100;

    /// <summary>Whether both sides run the script that samples many keys.</summary>
    internal bool SamplesMany => scripts(RecordSide.Src).UsesScripts && scripts(RecordSide.Dst).UsesScripts;

    /// <summary>As <see cref="TryReadAsync"/> for the keys whose copies cover each other at the first look; null for a key that only a single read can decide. A key whose side gave no answer has no value, and asking again would only wait again.</summary>
    internal async Task<WitnessRead?[]> TryReadManyAsync(string group, string[] logical, StateRecord adopted, WitnessReadFailures failures, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var reads = new WitnessRead?[logical.Length];
        var source = SampleManyAsync(RecordSide.Src, group, logical, adopted.Id, reads, failures, cancellationToken);
        var destination = SampleManyAsync(RecordSide.Dst, group, logical, adopted.Id, reads, failures, cancellationToken);
        await Task.WhenAll(source, destination).ConfigureAwait(false);
        var (sources, destinations) = (await source.ConfigureAwait(false), await destination.ConfigureAwait(false));
        var reverse = adopted.Direction == MoverPasses.Reverse;
        for (var i = 0; i < reads.Length; i++)
        {
            if (sources[i] is { } src && destinations[i] is { } dst && src.Covers(dst) && dst.Covers(src))
            {
                reads[i] = new WitnessRead(SelectValue(src, dst, sourceRolled: false, destinationRolled: false, reverse), MissEvidence(adopted, src, dst));
            }
        }

        return reads;
    }

    // One call per control record and pair of checkpoint sets, which on a cluster also keeps the slots apart: the source holds one peer checkpoint per destination slot.
    // A call that got no answer marks its keys in the reads; one that was refused only leaves them without a sample.
    private async Task<WitnessSample?[]> SampleManyAsync(
        RecordSide side, string group, string[] logical, string id, WitnessRead?[] reads, WitnessReadFailures failures, CancellationToken cancellationToken)
    {
        var keys = Array.ConvertAll(logical, key => Keys(group, key, side));
        var samples = new WitnessSample?[keys.Length];
        var calls = Enumerable.Range(0, keys.Length)
            .GroupBy(position => (keys[position].Key.Effect.Control, keys[position].Checkpoints))
            .SelectMany(shared => shared.Chunk(SampleBatchLimit))
            .Select(SampleCallAsync);
        await Task.WhenAll(calls).ConfigureAwait(false);
        return samples;

        async Task SampleCallAsync(int[] positions)
        {
            try
            {
                var answer = await scripts(side).SampleWitnessManyAsync(Array.ConvertAll(positions, position => keys[position]), id).WaitAsync(cancellationToken).ConfigureAwait(false);
                for (var i = 0; i < positions.Length; i++)
                {
                    samples[positions[i]] = answer?[i];
                }
            }
            catch (Exception ex) when (Unreachable(ex))
            {
                failures.Unanswered(side, ex);
                if (ex is RedisConnectionException or TimeoutException)
                {
                    Array.ForEach(positions, position => reads[position] = new WitnessRead(null, null));
                }
            }
        }
    }
}
