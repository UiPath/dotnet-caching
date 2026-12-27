using System.Text;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// One test's key move kit with set clients over the same plane and keys, members stored as their text, and control records that follow the state.
internal sealed class KeyMoveSetKit : IAsyncDisposable
{
    private readonly List<string> _keys = [];
    private (string State, int NPop, string Direction) _record = (KeyMoveStates.Off, 0, MoverPasses.Forward);

    private KeyMoveSetKit(KeyMoveKit kit, Func<CachePolicy?, TimeSpan> policyLife)
    {
        Kit = kit;
        PolicyLife = policyLife;
        Client = NewNode();
    }

    public KeyMoveKit Kit { get; }

    public KeyMoveSetClient Client { get; }

    public RecordingSetCache Plain { get; } = new();

    public RecordingPipeline Reads { get; } = new();

    public RecordingPipeline Writes { get; } = new();

    public RecordingPipeline Removals { get; } = new();

    public RecordingPipeline Pops { get; } = new();

    public List<Exception> Failures { get; } = [];

    public IDatabase Db => Kit.Db;

    private Func<CachePolicy?, TimeSpan> PolicyLife { get; }

    public static async Task<KeyMoveSetKit> CreateAsync(RedisFixture fixture, TimeSpan? defaultLife = null)
    {
        var kit = await KeyMoveKit.CreateAsync(fixture, clock: new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        var life = defaultLife ?? TimeSpan.FromMinutes(1);
        return new KeyMoveSetKit(kit, policy => policy?.DistributedExpiration ?? life);
    }

    // Another node: its own client and hints over the same plane, gate and scripts.
    public KeyMoveSetClient NewNode() =>
        new(new KeyMoveSetClientParts(Kit.Group, Kit.Cid, Kit.L, Kit.N, Plain, Kit.Plane, Kit.Clock, new SetCacheRuntime(new TextSerializer(), Reads, Writes, Removals, Pops, NullTelemetryProvider.Instance, Failures.Add, PolicyLife)));

    // A node whose set cache already keys the new side.
    public KeyMoveSetClient NewKeysNode() =>
        new(new KeyMoveSetClientParts(Kit.Group, Kit.Cid, Kit.N, Kit.N, Plain, Kit.Plane, Kit.Clock, new SetCacheRuntime(new TextSerializer(), Reads, Writes, Removals, Pops, NullTelemetryProvider.Instance, Failures.Add, PolicyLife)) { KeysOnNewSide = true });

    // A node whose drain path runs with the serializer, pipelines and expiration of a real set cache.
    public KeyMoveSetClient NodeOf(ISetCache plain, SetCacheRuntime runtime) =>
        new(new KeyMoveSetClientParts(Kit.Group, Kit.Cid, Kit.L, Kit.N, plain, Kit.Plane, Kit.Clock, runtime));

    public string L(string key) => Kit.L(key);

    public string N(string key) => Kit.N(key);

    public async Task UseAsync(params string[] keys)
    {
        _keys.AddRange(keys);
        await WriteRecordsAsync();
    }

    // A new identity in the gate, the rules and the control records of every key in use.
    public async Task StateAsync(string state, int nPop = 1, string direction = MoverPasses.Forward, bool swept = false)
    {
        await Kit.SetStateAsync(state, nPop, swept, direction);
        _record = (state, nPop, direction);
        await WriteRecordsAsync();
    }

    public async Task<string[]> MembersAsync(string redisKey) => [.. (await Db.SetMembersAsync(redisKey)).Select(v => v.ToString()).Order(StringComparer.Ordinal)];

    public async Task<long> PttlAsync(string redisKey) => (long)await Db.ExecuteAsync("PTTL", redisKey);

    // The remaining life of a scratch key given this life now, so PTTL asserts compare deadlines by order only. Read it before the key it caps,
    // and after the key it must stay below, so the later reading never favours the assert.
    public async Task<long> ReferenceAsync(TimeSpan life)
    {
        var scratch = Kit.L("reference:" + life.Ticks);
        await Db.StringSetAsync(scratch, "1", life);
        return await PttlAsync(scratch);
    }

    public async ValueTask DisposeAsync()
    {
        Client.Dispose();
        await Kit.DisposeAsync();
    }

    private async Task WriteRecordsAsync()
    {
        foreach (var side in _keys.SelectMany(key => new[] { L(key), N(key) }))
        {
            await Db.HashSetAsync(Kit.Names.ControlFor(Kit.Group, side), [new(StateFields.Id, Kit.Id), new(StateFields.Durable, "1"), new(StateFields.RecordNPop, _record.NPop), new(StateFields.Direction, _record.Direction), new(StateFields.State, _record.State)]);
        }
    }

    internal sealed class TextSerializer : ISerializerProxy<byte[]>
    {
        public byte[]? Serialize(object? value) => value is null ? null : Encoding.UTF8.GetBytes(value.ToString()!);

        public T? Deserialize<T>(byte[]? value) => value is null ? default : (T)(object)Encoding.UTF8.GetString(value);

        public bool TryDeserialize<T>(string? value, out T? result) => throw new NotSupportedException();

        public bool TryDeserialize<T>(object? value, out T? result) => throw new NotSupportedException();
    }
}
