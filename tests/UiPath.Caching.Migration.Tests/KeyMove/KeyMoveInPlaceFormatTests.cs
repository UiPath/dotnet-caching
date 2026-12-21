using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The key move writes the in-place keys in the format the group writes now: each encode asks for it, for strings and for hashes.
[Collection("RedisIntegration")]
public sealed class KeyMoveInPlaceFormatTests(RedisFixture fixture)
{
    private static readonly ManualTimeProvider Clock = new(new DateTimeOffset(2026, 11, 25, 0, 0, 0, TimeSpan.Zero));

    [Fact]
    public void A_string_codec_asks_for_the_policy_at_every_encode()
    {
        var cache = new RecordingCodecCache();
        var current = WriteFormats.Envelope;
        var codec = new LibraryKeyMoveCodec<Item>(cache, 1024, () => new WriteLease(current, null));

        codec.Encode(new Item("a"));
        current = WriteFormats.MessagePackPolicy;
        codec.Encode(new Item("b"));

        cache.Policies.Should().Equal(WriteFormats.Envelope, WriteFormats.MessagePackPolicy);
    }

    [Fact]
    public void A_codec_with_no_policy_writes_the_default_format()
    {
        var cache = new RecordingCodecCache();
        new LibraryKeyMoveCodec<Item>(cache, 1024).Encode(new Item("a"));

        cache.Policies.Should().ContainSingle().Which.Should().BeNull();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_hash_codec_asks_for_the_policy_at_every_encode_with_or_without_system_fields(bool systemFields)
    {
        var cache = new RecordingHashCodecCache();
        var current = WriteFormats.Envelope;
        var codec = new LibraryKeyMoveHashCodec<Item>(cache, 1024, 16, systemFields, () => new WriteLease(current, null));

        codec.EncodeFields(new Dictionary<string, Item?> { ["a"] = new Item("1") }, null);
        current = WriteFormats.MessagePackPolicy;
        codec.EncodeFields(new Dictionary<string, Item?> { ["a"] = new Item("2") }, null);

        cache.Policies.Should().Equal(WriteFormats.Envelope, WriteFormats.MessagePackPolicy);
    }

    [Fact]
    public void A_hash_codec_asks_for_the_policy_at_every_guard_encode_and_lets_a_failure_through()
    {
        var cache = new RecordingHashCodecCache();
        var current = WriteFormats.Envelope;
        var codec = new LibraryKeyMoveHashCodec<Item>(cache, 1024, 16, true, () => new WriteLease(current, null));

        var guard = codec.EncodeGuard("_revision_", new Item("5"), out var lease);
        lease.Dispose();
        cache.FailGuards = true;
        var refused = () => codec.EncodeGuard("_revision_", new Item("5"), out _);

        guard.Key.Should().Be("_revision_");
        cache.Policies.Should().ContainSingle().Which.Should().Be(WriteFormats.Envelope);
        refused.Should().Throw<ArgumentException>("the failure of the cache reaches the caller as it is");
    }

    [Fact]
    public void A_codec_that_does_not_encode_guards_of_its_own_encodes_the_guard_as_a_single_user_field()
    {
        var cache = new FieldCache();
        IByteHashCodecCache byteCache = cache;
        IKeyMoveHashCodec<Item> hashCodec = new FieldHashCodec();

        var viaCache = byteCache.EncodeGuard("g", "5", null);
        var viaCodec = hashCodec.EncodeGuard("g", new Item("5"), out var lease);
        using var held = lease;

        viaCache.Key.Should().Be("g");
        viaCache.Value.Should().Equal(1, 2);
        viaCodec.Key.Should().Be("g");
        viaCodec.Value.Should().Equal(3);
    }

    [Fact]
    public void A_binder_gives_each_in_place_codec_the_policy_of_its_group_and_leaves_the_standard_side_alone()
    {
        var inPlace = new RecordingCodecCache();
        var standard = new RecordingCodecCache();
        var asked = new List<string>();
        var binder = new KeyMoveBinder(inPlace, standard, [Cache("c", "g1")], inPlacePolicy: group =>
        {
            asked.Add(group);
            return new WriteLease(WriteFormats.MessagePackPolicy, null);
        });
        var binding = binder.Bind<Item>("c")!;

        binding.InPlace.Encode(new Item("a"));
        binding.Standard.Encode(new Item("a"));

        asked.Should().Equal("g1");
        inPlace.Policies.Should().Equal(WriteFormats.MessagePackPolicy);
        standard.Policies.Should().ContainSingle().Which.Should().BeNull();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_hash_binding_applies_the_group_policy_only_to_the_in_place_side(bool systemFields)
    {
        var clock = NewClock();
        var inPlace = new RecordingHashCodecCache();
        var standard = new RecordingHashCodecCache();
        var groups = new List<string>();
        var cache = Cache("c", "g") with { Kind = KeyMoveKind.Hash };
        var switchAt = clock.GetUtcNow().AddSeconds(1);
        var binder = new KeyMoveBinder(
            new RecordingCodecCache(),
            new RecordingCodecCache(),
            [cache],
            inPlaceHash: inPlace,
            standardHash: standard,
            inPlaceKeepsSystemFields: systemFields,
            inPlacePolicy: group =>
            {
                groups.Add(group);
                return new WriteLease(clock.GetUtcNow() >= switchAt ? WriteFormats.MessagePackPolicy : WriteFormats.Envelope, null);
            });
        var binding = binder.BindHash<Item>("c")!;
        var fields = new Dictionary<string, Item?> { ["a"] = new Item("value") };

        clock.Advance(TimeSpan.FromSeconds(1));
        binding.InPlace.EncodeFields(fields, null);
        binding.Standard.EncodeFields(fields, null);

        groups.Should().Equal("g");
        inPlace.Policies.Should().Equal(WriteFormats.MessagePackPolicy);
        standard.Policies.Should().ContainSingle().Which.Should().BeNull();
    }

    [Fact]
    public async Task An_unswitched_managed_group_is_never_counted_by_a_gate_pass()
    {
        var clock = NewClock();
        var (selector, cutover, cutovers, store) = CoordinatedSelector(clock, switched: false);
        var cancellationToken = TestContext.Current.CancellationToken;
        var pass = Task.CompletedTask;

        clock.Advance(TimeSpan.FromSeconds(1));
        using var lease = selector.CurrentPolicy(cutover, () =>
        {
            pass = cutovers.RefreshAsync(cancellationToken);
            pass.IsCompletedSuccessfully.Should().BeTrue();
        });
        await pass;
        await cutovers.RefreshAsync(cancellationToken);

        lease.Policy.Should().Be(WriteFormats.Envelope);
        cutover.Writing.Should().BeFalse();
        cutover.Wanted.Should().BeFalse();
        store.Log.Should().NotContain("commit:g");
    }

    [Fact]
    public async Task A_switched_managed_group_registers_demand_and_writes_messagepack_after_a_gate_pass()
    {
        var clock = NewClock();
        var (selector, cutover, cutovers, _) = CoordinatedSelector(clock, switched: true);
        var cancellationToken = TestContext.Current.CancellationToken;
        await cutovers.RefreshAsync(cancellationToken);

        using var envelope = selector.CurrentPolicy(cutover);
        envelope.Policy.Should().Be(WriteFormats.Envelope);
        clock.Advance(TimeSpan.FromSeconds(1));
        await cutovers.RefreshAsync(cancellationToken);

        using var messagePack = selector.CurrentPolicy(cutover);
        messagePack.Policy.Should().Be(WriteFormats.MessagePackPolicy);
        cutover.Wanted.Should().BeTrue();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_in_place_write_keeps_gate_coverage_until_it_completes_or_throws(bool fail)
    {
        var clock = NewClock();
        var (selector, cutover, cutovers, _) = CoordinatedSelector(clock, switched: true);
        var cancellationToken = TestContext.Current.CancellationToken;
        cutovers.Want(cutover, true);
        await cutovers.RefreshAsync(cancellationToken);
        var codec = new LibraryKeyMoveCodec<Item>(new RecordingCodecCache(), 1024, () => selector.CurrentPolicy(cutover));
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock, inPlace: codec);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S1");

        string? hold = null;
        var writing = false;
        kit.Schedule.Hook = async (step, _) =>
        {
            if (step == SchedulePointStep.SourceSet)
            {
                clock.Advance(TimeSpan.FromSeconds(1));
                cutovers.Want(cutover, false);
                await cutovers.RefreshAsync(cancellationToken);
                writing = cutover.Writing;
                hold = cutovers.HoldFor(cutover);
                if (fail)
                {
                    throw new InvalidOperationException("write interrupted");
                }
            }
        };

        if (fail)
        {
            var write = async () => await kit.Client.SetAsync("k", new Item("value"), null, cancellationToken);
            await write.Should().ThrowAsync<InvalidOperationException>().WithMessage("write interrupted");
        }
        else
        {
            (await kit.Client.SetAsync("k", new Item("value"), null, cancellationToken)).Outcome.Should().Be(WriteOutcome.Committed);
        }

        writing.Should().BeTrue();
        hold.Should().BeNull();
        cutover.Writing.Should().BeFalse();
        await cutovers.RefreshAsync(cancellationToken);
        cutovers.HoldFor(cutover).Should().NotBeNull();
    }

    [Theory]
    [InlineData("json")]
    [InlineData(null)]
    [InlineData("bogus")]
    public void The_current_format_is_the_envelope_for_a_group_that_does_not_ask_for_messagepack(string? answer)
    {
        var (selector, cutover) = Selector(_ => answer);

        using var envelope = selector.CurrentPolicy(cutover);
        envelope.Policy.Should().Be(WriteFormats.Envelope);
        cutover.Wanted.Should().BeFalse("asking for the current format changes nothing");
    }

    [Fact]
    public void The_current_format_is_the_envelope_for_a_setting_that_throws()
    {
        var (selector, cutover) = Selector(_ => throw new InvalidOperationException("the setting cannot be read"));

        using var envelope = selector.CurrentPolicy(cutover);
        envelope.Policy.Should().Be(WriteFormats.Envelope);
    }

    [Fact]
    public void The_current_format_is_the_envelope_for_a_group_that_asks_for_messagepack_but_has_not_switched()
    {
        var (selector, cutover) = Selector(_ => "messagepack");

        using var envelope = selector.CurrentPolicy(cutover);
        envelope.Policy.Should().Be(WriteFormats.Envelope);
        cutover.Wanted.Should().BeFalse("asking for the current format does not ask for the switch");
        cutover.Writing.Should().BeFalse();
    }

    private static (WriteFormatSelector Selector, GroupCutover Cutover) Selector(Func<string, string?> format)
    {
        var cutovers = new CutoverCoordinator(new RouterCore(Clock, TestSettings.Of(_ => true), NullLogger.Instance), TestSettings.Of(_ => true), new FakeCutoverStore(), null, TimeSpan.FromSeconds(15), TimeSpan.FromMinutes(2), NullLogger.Instance);
        return (new WriteFormatSelector(TestSettings.Of<string?>(format), cutovers, NullLogger.Instance), cutovers.GroupFor("g"));
    }

    private static ManualTimeProvider NewClock() => new(Clock.GetUtcNow());

    private static (WriteFormatSelector Selector, GroupCutover Cutover, CutoverCoordinator Cutovers, FakeCutoverStore Store) CoordinatedSelector(ManualTimeProvider clock, bool switched)
    {
        var store = new FakeCutoverStore();
        var advertisement = new RouterAdvertisement("test", "build", ["ap=app", "cut=g"], false);
        var field = "test" + RouterAdvertisement.FieldSuffix;
        store.Nodes.Add(new NodeEntry(field, advertisement.Encode(), TimeSpan.Zero));
        if (switched)
        {
            store.Set("g", SwitchRead.Switched);
        }

        var cutovers = new CutoverCoordinator(new RouterCore(clock, TestSettings.Of(_ => true), NullLogger.Instance), TestSettings.Of(_ => true), store, "app", TimeSpan.FromSeconds(15), TimeSpan.FromMinutes(2), NullLogger.Instance)
        {
            OwnField = field,
            WriteFormat = TestSettings.Of<string?>(_ => "messagepack"),
        };
        var cutover = cutovers.GroupFor("g");
        cutovers.EvaluateCutovers();
        return (new WriteFormatSelector(TestSettings.Of<string?>(_ => "messagepack"), cutovers, NullLogger.Instance), cutover, cutovers, store);
    }

    private static KeyMoveCache Cache(string name, string group) =>
        new(name, group, false, false, false, null, "l:*", k => "l:" + k, k => k[2..], "n:*", k => "n:" + k, k => k[2..]);

    private sealed class RecordingCodecCache : IByteCodecCache
    {
        public List<CachePolicy?> Policies { get; } = [];

        public bool CachesNulls => false;

        public byte[] Encode<T>(T value, CachePolicy? policy)
        {
            Policies.Add(policy);
            return [1];
        }

        public (SnapshotOutcome Outcome, T? Value) Decode<T>(byte[] stored, CachePolicy? policy, bool quiet = false) => (SnapshotOutcome.Absent, default);

        public bool TryUnframe(byte[] stored, out FrameInfo info)
        {
            info = default;
            return false;
        }
    }

    private sealed class FieldCache : IByteHashCodecCache
    {
        public bool CachesNulls => false;

        public IReadOnlyList<KeyValuePair<string, byte[]>> EncodeFields<T>(IDictionary<string, T?> values, IDictionary<string, string?>? metadata, CachePolicy? policy) => throw new NotSupportedException();

        public IReadOnlyList<KeyValuePair<string, byte[]>> EncodeUserFields<T>(IDictionary<string, T?> values, CachePolicy? policy) =>
            [.. values.Select(v => new KeyValuePair<string, byte[]>(v.Key, [1, 2]))];

        public HashDecode<T> DecodeFields<T>(IReadOnlyCollection<KeyValuePair<string, byte[]>> stored, CachePolicy? policy, bool quiet = false) => throw new NotSupportedException();
    }

    private sealed class FieldHashCodec : IKeyMoveHashCodec<Item>
    {
        public bool CachesNulls => false;

        public bool CarriesMetadata => false;

        public IReadOnlyList<KeyValuePair<string, byte[]>> EncodeFields(IDictionary<string, Item?> fields, IDictionary<string, string?>? metadata) =>
            [.. fields.Select(f => new KeyValuePair<string, byte[]>(f.Key, [3]))];

        public DecodedHash<Item> DecodeFields(IReadOnlyCollection<KeyValuePair<string, byte[]>> stored, bool capped = true) => throw new NotSupportedException();
    }

    private sealed class RecordingHashCodecCache : IByteHashCodecCache
    {
        public bool FailGuards { get; set; }

        public List<CachePolicy?> Policies { get; } = [];

        public bool CachesNulls => false;

        public KeyValuePair<string, byte[]> EncodeGuard<T>(string field, T? value, CachePolicy? policy)
        {
            if (FailGuards)
            {
                throw new ArgumentException("refused");
            }

            Policies.Add(policy);
            return new KeyValuePair<string, byte[]>(field, [9]);
        }

        public IReadOnlyList<KeyValuePair<string, byte[]>> EncodeFields<T>(IDictionary<string, T?> values, IDictionary<string, string?>? metadata, CachePolicy? policy)
        {
            Policies.Add(policy);
            return [];
        }

        public IReadOnlyList<KeyValuePair<string, byte[]>> EncodeUserFields<T>(IDictionary<string, T?> values, CachePolicy? policy)
        {
            Policies.Add(policy);
            return [];
        }

        public HashDecode<T> DecodeFields<T>(IReadOnlyCollection<KeyValuePair<string, byte[]>> stored, CachePolicy? policy, bool quiet = false) => throw new NotSupportedException();
    }
}
