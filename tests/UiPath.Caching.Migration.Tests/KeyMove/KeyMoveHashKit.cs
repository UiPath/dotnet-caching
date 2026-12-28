using System.Text;
using StackExchange.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// One test's key move kit with a hash client over the same plane, scripts and keys, and the codecs of the tests.
internal sealed class KeyMoveHashKit : IAsyncDisposable
{
    private readonly List<KeyMoveHashClient<Item>> _peers = [];

    private KeyMoveHashKit(KeyMoveKit kit, KeyMoveHashClient<Item> client, HashPlainStub plain, KeyMoveHashClientParts<Item> parts)
    {
        Parts = parts;
        Kit = kit;
        Client = client;
        Plain = plain;
    }

    public KeyMoveKit Kit { get; }

    public KeyMoveHashClientParts<Item> Parts { get; }

    public KeyMoveHashClient<Item> Client { get; }

    public HashPlainStub Plain { get; }

    public IDatabase Db => Kit.Db;

    public static async Task<KeyMoveHashKit> CreateAsync(RedisFixture fixture, bool useScripts = true, bool noOrigin = false, bool cluster = false, KeyMoveOptions? options = null, bool standardNulls = false, bool inPlaceNulls = false, int maxFields = 4096, IKeyMoveHashCodec<Item>? inPlace = null, IKeyMoveHashCodec<Item>? standard = null, string? standardPrefix = null, TimeProvider? clock = null, Func<string, bool>? mappable = null, IHashPathClient<Item>? plain = null, Func<IDatabase, IDatabase>? interceptDb = null, TimeSpan sourceDeletePoll = default)
    {
        // The clock of a test stands still, so a write asks again at once unless the test sets the wait.
        var settings = (options ?? new KeyMoveOptions()) with { SourceDeletePoll = sourceDeletePoll };
        var kit = await KeyMoveKit.CreateAsync(fixture, useScripts, noOrigin, cluster, clock, settings, standardPrefix: standardPrefix, interceptDb: interceptDb);
        var stub = new HashPlainStub();
        var parts = new KeyMoveHashClientParts<Item>(kit.Group, kit.Cid, noOrigin, kit.L, kit.N, inPlace ?? new ItemHashCodec(inPlaceNulls, false, maxFields, settings.MaxValueBytes), standard ?? new ItemHashCodec(standardNulls, true, maxFields, settings.MaxValueBytes), maxFields, plain ?? stub, kit.Plane, kit.Clock, () => TimeSpan.FromSeconds(30))
        {
            Options = settings,
            Schedule = kit.Schedule,
            RunRetriesInBackground = false,
            Mappable = mappable,
        };
        return new KeyMoveHashKit(kit, new KeyMoveHashClient<Item>(parts), stub, parts);
    }

    public static Dictionary<string, Item?> Items(params (string Field, string? Value)[] fields) =>
        fields.ToDictionary(f => f.Field, f => f.Value is null ? null : new Item(f.Value));

    // A second node of the same cache: its own client, and so its own retries, over the same servers, plane and move.
    public KeyMoveHashClient<Item> CreatePeer()
    {
        var peer = new KeyMoveHashClient<Item>(Parts);
        _peers.Add(peer);
        return peer;
    }

    public string L(string key) => Kit.L(key);

    public string N(string key) => Kit.N(key);

    // A hash as the codecs store it: each value is the bytes of its text, and an empty text is a null.
    public async Task SetAsync(string redisKey, IDictionary<string, string> fields, TimeSpan? life = null)
    {
        await Db.HashSetAsync(redisKey, [.. fields.Select(f => new HashEntry(f.Key, Encoding.UTF8.GetBytes(f.Value)))]);
        if (life is { } span)
        {
            await Db.KeyExpireAsync(redisKey, span);
        }
    }

    public async Task SetAsync(string redisKey, IDictionary<string, string> fields, DateTimeOffset deadline)
    {
        await SetAsync(redisKey, fields);
        (await Db.KeyExpireAsync(redisKey, deadline.UtcDateTime)).Should().BeTrue();
    }

    // The user fields of a stored hash, as text.
    public async Task<Dictionary<string, string>> FieldsAsync(string redisKey) =>
        (await Db.HashGetAllAsync(redisKey)).Where(e => !(e.Name.ToString()).StartsWith('_')).ToDictionary(e => e.Name.ToString(), e => e.Value.ToString());

    public async Task<Dictionary<string, string>> AllFieldsAsync(string redisKey) =>
        (await Db.HashGetAllAsync(redisKey)).ToDictionary(e => e.Name.ToString(), e => e.Value.ToString());

    public async ValueTask DisposeAsync()
    {
        foreach (var peer in _peers)
        {
            peer.Dispose();
        }

        Client.Dispose();
        await Kit.DisposeAsync();
    }
}
