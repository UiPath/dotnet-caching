using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// What the inventory is told about a hash: the field count decides, with the cap of the registration, the origin of the cache and the nulls of the other side, and the read of the client agrees with it.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveHashClassesTests(RedisFixture fixture)
{
    private const int Cap = 4;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(1, false, false, false)]
    [InlineData(Cap, false, false, false)]
    [InlineData(Cap + 1, false, false, true)]
    [InlineData(Cap + 1, false, true, false)]
    [InlineData(0, false, false, true)]
    [InlineData(0, true, false, false)]
    public void A_hash_is_droppable_by_its_field_count_the_other_sides_nulls_and_the_origin(long length, bool otherCachesNulls, bool noOrigin, bool expected)
    {
        var classes = new KeyMoveValueClasses();
        classes.AddHash("a", Binding(new ItemHashCodec(), new ItemHashCodec(otherCachesNulls, true), noOrigin));

        classes.IsDroppable("a", MoveSide.InPlace, length).Should().Be(expected);
    }

    [Fact]
    public void The_standard_side_is_judged_by_the_in_place_codecs_nulls_and_a_cache_with_no_binding_is_never_droppable()
    {
        var classes = new KeyMoveValueClasses();
        classes.AddHash("a", Binding(new ItemHashCodec(true), new ItemHashCodec(false, true), false));

        classes.IsDroppable("a", MoveSide.Standard, 0).Should().BeFalse("L caches nulls, so an empty hash in N moves back");
        classes.IsDroppable("a", MoveSide.Standard, KeyMoveHashSize.StandardCap(Cap)).Should().BeFalse("two of its fields can be the library's own");
        classes.IsDroppable("a", MoveSide.Standard, KeyMoveHashSize.StandardCap(Cap) + 1).Should().BeTrue();
        classes.IsDroppable("other", MoveSide.InPlace, Cap + 1).Should().BeFalse();
    }

    [Fact]
    public void A_string_cache_and_a_hash_cache_of_one_inventory_are_judged_each_by_its_own_rule()
    {
        var classes = new KeyMoveValueClasses();
        classes.Add("s", new KeyMoveBinding<Item>(ItemCodec.Instance, ItemCodec.Instance, k => k, k => k, false));
        classes.AddHash("h", Binding(new ItemHashCodec(), new ItemHashCodec(false, true), false));

        classes.IsDroppable("s", MoveSide.InPlace, Cap + 1).Should().BeFalse("a string of five bytes is no large value");
        classes.IsDroppable("h", MoveSide.InPlace, Cap + 1).Should().BeTrue();
    }

    [Fact]
    public void BindHash_tells_the_inventory_the_cap_of_the_registration_and_the_binding_is_reported_by_the_binder()
    {
        var classes = new KeyMoveValueClasses();
        var cache = new KeyMoveCache("items", "g", false, false, false, null, "p*", k => k, k => k, "n*", k => k, k => k, Kind: KeyMoveKind.Hash);
        var binder = new KeyMoveBinder(new Strings(), new Strings(), [cache], new KeyMoveOptions { MaxHashFields = 9 }, classes, new Hashes(false), new Hashes(false));

        var bound = binder.BindHash<Item>("items", 6)!;
        var defaulted = binder.BindHash<Item>("items")!;

        bound.MaxHashFields.Should().Be(6);
        defaulted.MaxHashFields.Should().Be(9);
        classes.IsDroppable("items", MoveSide.InPlace, 9).Should().BeFalse("the last binding is the one the inventory judges by");
        classes.IsDroppable("items", MoveSide.InPlace, 10).Should().BeTrue();
        binder.BindHash<Item>("items", 6);
        classes.IsDroppable("items", MoveSide.InPlace, 7).Should().BeTrue();
        classes.IsDroppable("items", MoveSide.InPlace, 6).Should().BeFalse();
    }

    [Fact]
    public void A_cache_added_as_a_hash_cache_makes_the_key_space_say_so_and_one_that_is_not_holds_strings()
    {
        var setup = new RouterBuilder()
            .AddHash(new RouterHashCacheRegistration<Item> { Name = "a", Group = "g1", Source = new FakeHashBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch)), RedisKey = key => $"l:a:{key}" })
            .Add(new RouterCacheRegistration<string> { Name = "b", Group = "g1", Source = new Source(), RedisKey = key => $"l:b:{key}" })
            .UseKeyMove(new Stage(), p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Registration("a", KeyMoveKind.String)).AddCache(Registration("b", KeyMoveKind.String)))
            .BuildKeyMove()!;

        setup.KeySpace.KindOf("g1", "a").Should().Be(KeyMoveKind.Hash);
        setup.KeySpace.KindOf("g1", "b").Should().Be(KeyMoveKind.String);
        setup.KeySpace.KindOf("g1", "unknown").Should().Be(KeyMoveKind.String);
        setup.Caches.Single(c => c.Name == "a").Kind.Should().Be(KeyMoveKind.Hash);
    }

    [Fact]
    public void Cache_kind_is_the_only_hash_registration_flag()
    {
        typeof(KeyMoveCache).GetProperty("Hash").Should().BeNull();
        typeof(IGroupKeySpace).GetMethod("HasHashCache").Should().BeNull();
    }

    // The inventory and the read judge a hash by one predicate: what the inventory calls droppable is what a read while copying removes, and nothing else is.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_inventorys_verdict_for_every_length_around_the_cap_is_what_a_read_in_S3_does_to_the_hash(bool noOrigin)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: noOrigin, maxFields: Cap);
        var classes = new KeyMoveValueClasses();
        classes.AddHash(kit.Kit.Cid, new KeyMoveHashBinding<Item>(new ItemHashCodec(false, false, Cap), new ItemHashCodec(false, true, Cap), kit.L, kit.N, noOrigin, Cap));
        await kit.Kit.SetStateAsync("S3");
        foreach (var length in new[] { 1, Cap - 1, Cap, Cap + 1, Cap + 3 })
        {
            var key = $"len{length}";
            await kit.Kit.PrepareAsync(key);
            await kit.SetAsync(kit.L(key), Enumerable.Range(0, length).ToDictionary(i => $"f{i}", i => $"v{i}"));

            await kit.Client.ReadAsync(key, null, Ct);

            var removed = !await kit.Kit.ExistsAsync(kit.L(key)) && !await kit.Kit.ExistsAsync(kit.N(key));
            classes.IsDroppable(kit.Kit.Cid, MoveSide.InPlace, length).Should().Be(removed, $"a hash of {length} fields");
        }
    }

    // The group leaves copying-back once the inventory waits for no standard key, so the mover moves or drops each one it waits for. A hash with no origin stays where it is.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_reverse_mover_leaves_no_standard_hash_of_a_cache_with_an_origin_that_the_inventory_waits_for(bool noOrigin)
    {
        const int byteLimit = 40;
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: noOrigin, maxFields: Cap, options: new KeyMoveOptions { MaxValueBytes = byteLimit });
        var classes = new KeyMoveValueClasses();
        classes.AddHash(kit.Kit.Cid, new KeyMoveHashBinding<Item>(kit.Parts.InPlace, kit.Parts.Standard, kit.L, kit.N, noOrigin, Cap));
        await kit.Kit.SetStateAsync(KeyMoveStates.Copying, direction: MoverPasses.Reverse);
        var mover = new HashMover<Item>(kit.Client.Parts, kit.Client.Promotion, kit.Client.ReversePromotion);
        foreach (var (fields, value) in new[] { (Cap, "v"), (Cap + 1, "v"), (Cap + 2, "v"), (Cap + 3, "v"), (1, new string('v', byteLimit)) })
        {
            var key = $"{fields}-{value.Length}";
            await kit.Kit.PrepareAsync(key);
            await kit.SetAsync(kit.N(key), Enumerable.Range(0, fields).ToDictionary(i => $"f{i}", _ => value));
            var movable = fields <= Cap && value.Length < byteLimit;

            var moved = await mover.MoveBackAsync(key, kit.Kit.Id, AlwaysOwned.Instance, Ct);

            moved.SkipReason.Should().Be(movable ? null : "too_large");
            (await kit.Kit.ExistsAsync(kit.L(key))).Should().Be(movable);
            (await kit.Kit.ExistsAsync(kit.N(key))).Should().Be(!movable && (noOrigin || classes.IsDroppable(kit.Kit.Cid, MoveSide.Standard, fields)), $"a hash of {fields} fields of {value.Length} bytes");
        }
    }

    private static KeyMoveHashBinding<Item> Binding(IKeyMoveHashCodec<Item> inPlace, IKeyMoveHashCodec<Item> standard, bool noOrigin) =>
        new(inPlace, standard, k => k, k => k, noOrigin, Cap);

    private static KeyMoveCacheRegistration Registration(string name, KeyMoveKind kind) => new()
    {
        Name = name,
        Group = "g1",
        Kind = kind,
        InPlacePattern = $"l:{name}:*",
        ParseInPlaceKey = key => key.StartsWith($"l:{name}:", StringComparison.Ordinal) ? key[(3 + name.Length)..] : null,
        StandardKeyFormat = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib:n", name),
    };

    private sealed class Stage : IMigrationStageSource
    {
        public ValueTask<int?> GetStageAsync(string group, CancellationToken cancellationToken) => ValueTask.FromResult<int?>(2);
    }

    private sealed class Source : ISourceCache<string>
    {
        public ValueTask<SourceRead<string>> GetAsync(string key, CancellationToken cancellationToken) => throw new NotSupportedException();

        public ValueTask<WriteResult> SetAsync(string key, string value, CacheExpiry expiry, CancellationToken cancellationToken) => throw new NotSupportedException();

        public ValueTask<AddResult> TryAddAsync(string key, string value, CacheExpiry expiry, CancellationToken cancellationToken) => throw new NotSupportedException();

        public ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken) => throw new NotSupportedException();

        public ValueTask ClearAsync(CancellationToken cancellationToken) => throw new NotSupportedException();
    }

    private sealed class Strings : IByteCodecCache
    {
        public bool CachesNulls => false;

        public byte[] Encode<T>(T value, CachePolicy? policy) => throw new NotSupportedException();

        public (SnapshotOutcome Outcome, T? Value) Decode<T>(byte[] stored, CachePolicy? policy, bool quiet = false) => throw new NotSupportedException();

        public bool TryUnframe(byte[] stored, out FrameInfo info) => throw new NotSupportedException();
    }

    private sealed class Hashes(bool cachesNulls) : IByteHashCodecCache
    {
        public bool CachesNulls => cachesNulls;

        public IReadOnlyList<KeyValuePair<string, byte[]>> EncodeFields<T>(IDictionary<string, T?> values, IDictionary<string, string?>? metadata, CachePolicy? policy) => throw new NotSupportedException();

        public IReadOnlyList<KeyValuePair<string, byte[]>> EncodeUserFields<T>(IDictionary<string, T?> values, CachePolicy? policy) => throw new NotSupportedException();

        public HashDecode<T> DecodeFields<T>(IReadOnlyCollection<KeyValuePair<string, byte[]>> stored, CachePolicy? policy, bool quiet = false) => throw new NotSupportedException();
    }
}
