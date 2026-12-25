using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>A standard key whose in-place key belongs to another cache, or does not read back as the caller's key: the mover leaves it, and so does every client.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveUnmappableKeyTests(RedisFixture fixture)
{
    private const string OfAnotherCache = "of another cache";
    private const string OneWay = "one way";
    private const string Copying = "S3";
    private const string Copied = "S4";

    public static TheoryData<bool, string, string, string, bool> Uses
    {
        get
        {
            var rows = new TheoryData<bool, string, string, string, bool>();
            foreach (var map in new[] { OfAnotherCache, OneWay })
            {
                foreach (var noOrigin in new[] { false, true })
                {
                    rows.Add(false, map, "read", Copying, noOrigin);
                    rows.Add(false, map, "batch", Copying, noOrigin);
                    rows.Add(true, map, "read", Copying, noOrigin);
                    rows.Add(true, map, "field", Copying, noOrigin);
                    rows.Add(true, map, "remove field", Copying, noOrigin);
                    rows.Add(true, map, "refresh", Copying, noOrigin);
                    rows.Add(true, map, "refresh", Copied, noOrigin);
                }

                foreach (var hash in new[] { false, true })
                {
                    rows.Add(hash, map, "overwrite", Copying, true);
                    rows.Add(hash, map, "overwrite", Copied, true);
                }
            }

            return rows;
        }
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [MemberData(nameof(Uses))]
    public async Task A_standard_key_the_mover_leaves_is_served_and_never_moved_by_a_client(bool hash, string map, string use, string state, bool noOrigin)
    {
        await using var cache = await StartAsync(hash, map, state, noOrigin);
        var kit = cache.Kit;
        await kit.Db.StringSetAsync(kit.L("k"), "theirs");

        var written = await cache.UseAsync(use);

        written.Should().Be(use is "read" or "batch" ? null : WriteOutcome.NotSent);
        (await kit.GetAsync(kit.L("k"))).Should().Be("theirs");
        (await kit.ExistsAsync(kit.N("k"))).Should().BeTrue();
        (await cache.ReadAsync()).Should().Be("v0");
        kit.Schedule.Steps.Should().NotContain(SchedulePointStep.Capture);
    }

    // The value lives on the in-place key only, so there is nothing to move and the map of the standard key does not matter.
    [Theory]
    [InlineData(false, "overwrite", Copying)]
    [InlineData(false, "overwrite", Copied)]
    [InlineData(true, "overwrite", Copying)]
    [InlineData(true, "field", Copying)]
    [InlineData(true, "refresh", Copied)]
    public async Task A_key_the_mover_leaves_takes_writes_once_nothing_is_on_its_standard_key(bool hash, string use, string state)
    {
        await using var cache = await StartAsync(hash, OneWay, state, noOrigin: true);
        await cache.Kit.Db.KeyRenameAsync(cache.Kit.N("k"), cache.Kit.L("k"));

        (await cache.UseAsync(use)).Should().Be(WriteOutcome.Committed);

        (await cache.ReadAsync()).Should().Be(use == "overwrite" ? "v1" : "v0");
        (await cache.Kit.ExistsAsync(cache.Kit.N("k"))).Should().BeFalse();
    }

    private static KeyMoveCache CacheOf(KeyMoveKit kit, string name, string own, string standard, KeyMoveKind kind, bool noOrigin, bool oneWay) =>
        new(
            name,
            kit.Group,
            noOrigin,
            false,
            false,
            null,
            kit.L(own),
            kit.L,
            key => oneWay ? null : key[kit.L(string.Empty).Length..],
            standard + "*",
            key => standard + key,
            key => key[standard.Length..],
            Kind: kind);

    private async Task<Moved> StartAsync(bool hash, string map, string state, bool noOrigin)
    {
        var cache = await Moved.CreateAsync(fixture, hash, noOrigin);
        var kit = cache.Kit;
        var kind = hash ? KeyMoveKind.Hash : KeyMoveKind.String;
        var own = CacheOf(kit, kit.Cid, map == OfAnotherCache ? "own:*" : "*", kit.N(string.Empty), kind, noOrigin, oneWay: map == OneWay);
        var other = CacheOf(kit, "other", "k*", kit.N("other:"), KeyMoveKind.String, noOrigin: true, oneWay: false);
        var space = new RegisteredKeySpace(map == OfAnotherCache ? [own, other] : [own], kit.N(string.Empty));
        kit.Plane.MovesBack = key => space.IsMovable(kit.Group, MoveSide.Standard, kit.Cid, key, null);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(state, direction: "rev");
        await cache.StoreAsync();
        return cache;
    }

    // One cache whose value is on its standard key; a hash holds it in one field.
    private sealed class Moved(KeyMoveKit kit, KeyMoveHashKit? hashes) : IAsyncDisposable
    {
        public KeyMoveKit Kit => kit;

        public static async Task<Moved> CreateAsync(RedisFixture fixture, bool hash, bool noOrigin)
        {
            if (!hash)
            {
                return new Moved(await KeyMoveKit.CreateAsync(fixture, noOrigin: noOrigin), null);
            }

            var hashes = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: noOrigin);
            return new Moved(hashes.Kit, hashes);
        }

        public Task StoreAsync() => hashes is null
            ? kit.Db.StringSetAsync(kit.N("k"), "v0")
            : hashes.SetAsync(kit.N("k"), new Dictionary<string, string> { ["a"] = "v0" });

        public async Task<string?> ReadAsync() => hashes is null
            ? (await kit.Client.ReadAsync("k", Ct)).Value?.Name
            : (await hashes.Client.ReadAsync("k", null, Ct)).Fields?["a"]?.Name;

        /// <summary>The outcome of a write, or null for a read.</summary>
        public async Task<WriteOutcome?> UseAsync(string use)
        {
            switch (use)
            {
                case "read":
                    (await ReadAsync()).Should().Be("v0");
                    return null;
                case "batch":
                    (await kit.Client.ReadManyAsync(["k"], Ct))["k"].Value!.Name.Should().Be("v0");
                    return null;
                case "field":
                    return (await hashes!.Client.SetAsync("k", KeyMoveHashKit.Items(("d", "4")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct)).Outcome;
                case "remove field":
                    return (await hashes!.Client.RemoveFieldsAsync("k", ["a"], Ct)).Outcome;
                case "refresh":
                    return (await hashes!.Client.RefreshAsync("k", CacheExpiry.After(TimeSpan.FromMinutes(5)), Ct)).Outcome;
                default:
                    return hashes is null
                        ? (await kit.Client.SetAsync("k", new Item("v1"), null, Ct)).Outcome
                        : (await hashes.Client.SetAsync("k", KeyMoveHashKit.Items(("a", "v1")), new HashWriteOptions(HashCacheSetOption.KeyReplace, null), Ct)).Outcome;
            }
        }

        public ValueTask DisposeAsync() => hashes?.DisposeAsync() ?? kit.DisposeAsync();
    }
}
