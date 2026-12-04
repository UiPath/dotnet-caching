using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

// Retry a combined read when either connection changes during it.
internal sealed class InstanceRecordReader(ControlRecordReader src, ControlRecordReader dst, ConnectionChanges? changes = null) : IRecordReader
{
    public const int Attempts = 3;

    private readonly RecordSide[] _sides = [RecordSide.Src, RecordSide.Dst];

    public async Task<IReadOnlyList<(RecordSide Side, int Slot, IReadOnlyDictionary<string, string> Fields)>> ReadAllAsync(string group, CancellationToken cancellationToken)
    {
        for (var attempt = 0; attempt < Attempts; attempt++)
        {
            var mark = changes?.Current ?? 0;
            var reads = await Task.WhenAll(
                src.ReadAllAsync(group, cancellationToken, includeMissing: true),
                dst.ReadAllAsync(group, cancellationToken, includeMissing: true)).ConfigureAwait(false);
            if (changes?.ChangedSince(mark) == true)
            {
                continue;
            }

            var all = new List<(RecordSide, int, IReadOnlyDictionary<string, string>)>();
            for (var i = 0; i < _sides.Length; i++)
            {
                all.AddRange(reads[i].Select(r => (_sides[i], r.Slot, r.Fields)));
            }

            return all;
        }

        throw new UnstableReadException();
    }

    public Task<IReadOnlyDictionary<string, string>> ReadSampledAsync(string group, ControlSample sample, CancellationToken cancellationToken) =>
        ((IRecordReader)(sample.SrcHome ? src : dst)).ReadSampledAsync(group, sample, cancellationToken);

    internal sealed class UnstableReadException() : RedisException("A connection changed during each read of the instance control records.");
}
