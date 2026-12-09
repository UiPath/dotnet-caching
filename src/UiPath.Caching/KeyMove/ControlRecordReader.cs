using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

// A view that resolves its connection on each access is read through the delegate, so a replaced connection is never read after it is disposed.
internal sealed class ControlRecordReader(Func<IDatabase> controlDatabase, MoveKeyNames names) : IRecordReader
{
    private const int Batch = 512;
    private const CommandFlags Master = CommandFlags.DemandMaster;

    public ControlRecordReader(IDatabase controlDatabase, MoveKeyNames names)
        : this(() => controlDatabase, names)
    {
    }

    public async Task<IReadOnlyList<(int Slot, RedisValue[] Values)>> ReadFieldsAsync(string group, RedisValue[] fields, CancellationToken cancellationToken)
    {
        var result = new List<(int, RedisValue[])>();
        var database = controlDatabase();
        foreach (var chunk in names.SlotSet().Chunk(Batch))
        {
            var reads = chunk.Select(slot => (slot, read: database.HashGetAsync(names.Control(group, slot), fields, Master))).ToArray();
            await Task.WhenAll(reads.Select(r => r.read)).WaitAsync(cancellationToken).ConfigureAwait(false);
            result.AddRange(reads.Select(r => (r.slot, r.read.Result)));
        }

        return result;
    }

    public async Task<IReadOnlyList<(int Slot, IReadOnlyDictionary<string, string> Fields)>> ReadAllAsync(string group, CancellationToken cancellationToken, bool includeMissing = false)
    {
        var result = new List<(int, IReadOnlyDictionary<string, string>)>();
        var database = controlDatabase();
        foreach (var chunk in names.SlotSet().Chunk(Batch))
        {
            var reads = chunk.Select(slot => (slot, read: database.HashGetAllAsync(names.Control(group, slot), Master))).ToArray();
            await Task.WhenAll(reads.Select(r => r.read)).WaitAsync(cancellationToken).ConfigureAwait(false);
            result.AddRange(reads.Where(r => includeMissing || r.read.Result.Length > 0).Select(r => (r.slot, (IReadOnlyDictionary<string, string>)r.read.Result.ToDictionary(e => e.Name.ToString(), e => e.Value.ToString()))));
        }

        return result;
    }

    async Task<IReadOnlyList<(RecordSide Side, int Slot, IReadOnlyDictionary<string, string> Fields)>> IRecordReader.ReadAllAsync(string group, CancellationToken cancellationToken) =>
        [.. (await ReadAllAsync(group, cancellationToken).ConfigureAwait(false)).Select(static r => (RecordSide.Src, r.Slot, r.Fields))];

    Task<IReadOnlyDictionary<string, string>> IRecordReader.ReadSampledAsync(string group, ControlSample sample, CancellationToken cancellationToken) =>
        ReadRecordAsync(controlDatabase(), names.Control(group, sample.Slot));

    internal static async Task<IReadOnlyDictionary<string, string>> ReadRecordAsync(IDatabase database, RedisKey key) =>
        (await database.HashGetAllAsync(key, Master).ConfigureAwait(false)).ToDictionary(e => e.Name.ToString(), e => e.Value.ToString());
}
