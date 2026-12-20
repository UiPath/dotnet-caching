using System.Text;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed class InstanceSideTests
{
    private const string ScanCommand = "SCAN";
    private const string AllKeys = "*";
    private const string EndCursor = "0";
    private const string Prefix = "{old}:";
    private const string Library = "app:";
    private const string Group = "group";
    private const string Nonce = "0123456789abcdef0123456789abcdef";

    [Fact]
    public async Task The_dry_run_requests_2000_keys_per_paced_page()
    {
        using var views = Views(out _, out _);
        var sides = ScanningSides(views, out var counts);
        var dryRun = new InstanceDryRun(
            sides,
            _ => [new MoveScan(AllKeys, KeyMoveKind.String)],
            _ => _ => InstanceKeyOwnership.Group,
            _ => true,
            new ManualTimeProvider(),
            TimeSpan.FromHours(1),
            TimeSpan.Zero);

        await dryRun.ScanAsync(Group, TestContext.Current.CancellationToken);

        counts.Should().Equal(2_000);
    }

    [Theory]
    [InlineData(KeyMoveStates.Done, null, 2_000)]
    [InlineData(KeyMoveStates.Copying, null, 500)]
    [InlineData(KeyMoveStates.Done, 17, 17)]
    [InlineData(KeyMoveStates.Copying, 17, 17)]
    public async Task Only_the_sweep_requests_larger_pages_by_default(string stage, int? count, int expected)
    {
        using var views = Views(out _, out _);
        var sides = ScanningSides(views, out var counts);
        var clock = new ManualTimeProvider();
        var caps = new SideCapabilities([], ScanMode.PerShard, false, [], []);
        var placement = new MovePlacement(views, Group, Library, caps, caps, dstCluster: false);
        var options = new InstanceMoverOptions(new InstancePromotionOptions(TimeSpan.FromHours(1), TimeSpan.FromSeconds(5)));
        if (count.HasValue)
        {
            options = options with { ScanCount = count.Value };
        }

        var memory = new PrimaryMemory(new System.Net.IPEndPoint(System.Net.IPAddress.Loopback, 0), 0, 0);
        var guard = new InstanceHeadroomGuard((_, _) => Task.FromResult<IReadOnlyList<PrimaryMemory>>([memory]), options, clock);
        var state = new StateRecord(stage, MoverPasses.Forward, 1, Nonce, true, 1, string.Empty, 1, string.Empty, string.Empty, Nonce, string.Empty, string.Empty, string.Empty);
        var mover = new InstanceMover(
            Group,
            placement.Witnesses(sides.Generations, clock),
            sides,
            [new MoveScan(AllKeys, KeyMoveKind.String)],
            _ => Task.FromResult<StateRecord?>(state),
            guard,
            options,
            FakeAllowedKeyRecords.Empty(Group));

        await mover.RunOnceAsync(TestContext.Current.CancellationToken);

        counts.Should().Equal(expected);
    }

    [Fact]
    public void Owned_keys_round_trip_byte_for_byte_with_the_logical_name_intact()
    {
        using var views = Views(out _, out _);
        var side = Side(views, RecordSide.Src);
        var random = new Random(621);
        for (var i = 0; i < 256; i++)
        {
            var tail = string.Concat(Enumerable.Range(0, 8).Select(_ => new Rune(random.Next(4) == 0 ? random.Next(0x10000, 0x110000) : random.Next(0x20, 0xD800)).ToString()));
            var logical = $"{(i % 2 == 0 ? Library : "second:")}s:{{shard{i}}}:{tail}";
            RedisKey physical = Encoding.UTF8.GetBytes(Prefix + logical);

            side.TryGetOwnedLogicalKey(physical, out var mapped).Should().BeTrue();
            mapped.Should().Be(logical);
            ((byte[]?)side.ToPhysical(mapped!)).Should().Equal((byte[]?)physical);
        }
    }

    [Theory]
    [InlineData("app:s:k")]
    [InlineData("{old}:foreign:app:s:k")]
    [InlineData("{old}:App:s:k")]
    [InlineData("{old}:application:s:k")]
    [InlineData(Prefix)]
    public void Keys_outside_either_prefix_are_other(string physical)
    {
        using var views = Views(out _, out _);
        var side = Side(views, RecordSide.Src);

        side.TryGetOwnedLogicalKey(physical, out var logical).Should().BeFalse();
        logical.Should().BeNull();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_lossy_text_conversion_is_other_even_under_an_owned_prefix(bool source)
    {
        using var views = Views(out _, out _);
        var side = Side(views, source ? RecordSide.Src : RecordSide.Dst);
        RedisKey physical = (byte[])[.. Encoding.UTF8.GetBytes(source ? "{old}:app:s:k" : "app:s:k"), 0xFF];

        side.TryGetOwnedLogicalKey(physical, out var logical).Should().BeFalse();
        logical.Should().BeNull();
    }

    [Theory]
    [InlineData("app:lock", false)]
    [InlineData("app:q:stream$", false)]
    [InlineData("app:s:k", true)]
    [InlineData("app:q:stream", true)]
    public void The_lock_and_the_quarantine_hashes_of_the_sides_maintainer_are_no_data_to_scan_whatever_pattern_matches_them(string logical, bool owned)
    {
        using var views = Views(out _, out _);
        var maintainer = new MaintainerKeys("app:lock", stream => "app:q:" + stream + "$");
        var caps = new SideCapabilities([], ScanMode.PerShard, false, [], []);
        var side = new InstanceSide(views, RecordSide.Dst, new MoveKeyNames(string.Empty, Library, false), caps, [Library], maintainer);
        var plain = new InstanceSide(views, RecordSide.Dst, new MoveKeyNames(string.Empty, Library, false), caps, [Library]);

        side.TryGetOwnedLogicalKey(logical, out _).Should().Be(owned);
        plain.TryGetOwnedLogicalKey(logical, out _).Should().BeTrue("a side with no maintainer takes every key under an owned prefix");
    }

    [Theory]
    [InlineData("app:lock", RedisType.Hash)]
    [InlineData("app:q:stream$", RedisType.String)]
    public void A_maintainer_shaped_key_a_cache_of_the_other_kind_owns_is_data_to_scan_too(string logical, RedisType claimedAs)
    {
        using var views = Views(out _, out _);
        var maintainer = new MaintainerKeys("app:lock", stream => "app:q:" + stream + "$");
        var caps = new SideCapabilities([], ScanMode.PerShard, false, [], []);
        var side = new InstanceSide(views, RecordSide.Dst, new MoveKeyNames(string.Empty, Library, false), caps, [Library], maintainer, (key, type) => key == logical && type == claimedAs);

        side.TryGetOwnedLogicalKey(logical, out _).Should().BeTrue("the cache claims it under the other supported type");
    }

    [Theory]
    [InlineData("app:lock", true)]
    [InlineData("app:q:stream$", true)]
    [InlineData("app:s:k", true)]
    public void A_maintainer_shaped_key_a_cache_claims_is_data_to_scan_as_the_inventory_counts_it(string logical, bool owned)
    {
        using var views = Views(out _, out _);
        var maintainer = new MaintainerKeys("app:lock", stream => "app:q:" + stream + "$");
        var caps = new SideCapabilities([], ScanMode.PerShard, false, [], []);
        var side = new InstanceSide(views, RecordSide.Dst, new MoveKeyNames(string.Empty, Library, false), caps, [Library], maintainer, (key, type) => key == logical && type == (key == "app:lock" ? RedisType.String : RedisType.Hash));

        side.TryGetOwnedLogicalKey(logical, out _).Should().Be(owned);
        side.TryGetOwnedLogicalKey("app:lock", out _).Should().Be(logical == "app:lock", "an unclaimed lock is still skipped");
    }

    [Fact]
    public void An_empty_source_prefix_preserves_the_logical_key()
    {
        using var views = Views(out _, out _, sourcePrefix: string.Empty);
        var side = Side(views, RecordSide.Src);
        const string logical = "app:s:{tag}:k";

        side.TryGetOwnedLogicalKey(logical, out var mapped).Should().BeTrue();
        mapped.Should().Be(logical);
        side.ToPhysical(logical).Should().Be((RedisKey)logical);
        side.TryGetOwnedLogicalKey(string.Empty, out _).Should().BeFalse();
    }

    [Theory]
    [InlineData("")]
    [InlineData(null)]
    public void The_side_rejects_an_empty_or_null_owned_prefix(string? prefix)
    {
        using var views = Views(out _, out _);

        var act = () => Side(views, RecordSide.Src, ownedPrefixes: [Library, prefix!]);

        act.Should().Throw<ArgumentException>().WithParameterName("ownedLibraryPrefixes");
    }

    [Theory]
    [InlineData(true, "")]
    [InlineData(true, "{other}:")]
    [InlineData(false, Prefix)]
    public void The_names_must_use_the_side_connection_prefix(bool source, string namesPrefix)
    {
        using var views = Views(out _, out _);

        var act = () => Side(views, source ? RecordSide.Src : RecordSide.Dst, slotEnforced: true, namesPrefix: namesPrefix);

        act.Should().Throw<ArgumentException>().WithParameterName("names");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_side_that_enforces_slots_refuses_names_without_cluster_slots(bool source)
    {
        using var views = Views(out _, out _);
        var role = source ? RecordSide.Src : RecordSide.Dst;

        var refused = () => Side(views, role, slotEnforced: true, namesCluster: false);
        var allowed = () => Side(views, role, slotEnforced: true, namesCluster: true);

        refused.Should().Throw<ArgumentException>().WithParameterName("names");
        allowed.Should().NotThrow();
    }

    [Theory]
    [InlineData("app:mg:{tag}:ctl:group")]
    [InlineData("app:mx:{tag}")]
    [InlineData("mg:app:s:{tag}:k")]
    [InlineData("app:mg:{tag}:key:app:s:k:marker")]
    [InlineData("app:mg:{tag}:key:app:s:k:tokens")]
    [InlineData("app:mg:{tag}:key:app:s:k:peer-witnesses")]
    [InlineData("app:s:{tag}:k:stg:" + Nonce)]
    public void A_move_record_cannot_be_classified_as_owned_data(string key)
    {
        using var views = Views(out _, out _);
        var source = Side(views, RecordSide.Src, ownedPrefixes: [Library, "mg:"]);
        var destination = Side(views, RecordSide.Dst, ownedPrefixes: [Library, "mg:"]);

        source.TryGetOwnedLogicalKey(Prefix + key, out var sourceKey).Should().BeFalse();
        sourceKey.Should().BeNull();
        destination.TryGetOwnedLogicalKey(key, out var destinationKey).Should().BeFalse();
        destinationKey.Should().BeNull();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void Mapping_a_raw_utf8_key_allocates_only_the_logical_string(bool source)
    {
#if DEBUG
        Assert.Skip("allocation counts are only stable in Release");
#endif
        using var views = Views(out _, out _);
        var side = Side(views, source ? RecordSide.Src : RecordSide.Dst);
        const string logical = "app:s:{tag}:κ";
        var logicalBytes = Encoding.UTF8.GetBytes(logical);
        RedisKey physical = Encoding.UTF8.GetBytes(source ? Prefix + logical : logical);
        _ = side.TryGetOwnedLogicalKey(physical, out _);
        _ = Encoding.UTF8.GetString(logicalBytes);

        var beforeDecode = GC.GetAllocatedBytesForCurrentThread();
        var decoded = Encoding.UTF8.GetString(logicalBytes);
        var decodeBytes = GC.GetAllocatedBytesForCurrentThread() - beforeDecode;
        var beforeMap = GC.GetAllocatedBytesForCurrentThread();
        var owned = side.TryGetOwnedLogicalKey(physical, out var mapped);
        var mapBytes = GC.GetAllocatedBytesForCurrentThread() - beforeMap;

        owned.Should().BeTrue();
        mapped.Should().Be(decoded);
        mapBytes.Should().Be(decodeBytes);
    }

    [Fact]
    public void The_source_prefix_is_stripped_exactly_once_even_when_it_starts_the_logical_key()
    {
        using var views = Views(out _, out _);
        var side = Side(views, RecordSide.Src, ownedPrefixes: ["{old}:library:"]);
        const string logical = "{old}:library:s:{tag}:k{old}:";
        RedisKey physical = Prefix + logical;

        side.TryGetOwnedLogicalKey(physical, out var mapped).Should().BeTrue();
        mapped.Should().Be(logical);
        side.ToPhysical(mapped!).Should().Be(physical);
    }

    [Fact]
    public void The_destination_uses_the_logical_key_directly()
    {
        using var views = Views(out _, out var destination);
        var side = Side(views, RecordSide.Dst);
        const string logical = "app:s:{shard}:k";

        side.Database.Should().BeSameAs(destination);
        side.ToPhysical(logical).Should().Be((RedisKey)logical);
        side.TryGetOwnedLogicalKey(logical, out var mapped).Should().BeTrue();
        mapped.Should().Be(logical);
        side.TryGetOwnedLogicalKey(Prefix + logical, out _).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_source_scan_returns_physical_keys_and_uses_the_raw_database_for_type_checks(bool typed)
    {
        using var views = Views(out var raw, out _);
        var side = Side(views, RecordSide.Src, typed: typed);
        var server = Substitute.For<IServer>();
        RedisKey[] results = ["{old}:app:s:k", "{old}:other:k", "{old}:app:s:k"];
        raw.Database.Returns(2);
        foreach (var key in results.Distinct())
        {
            raw.KeyTypeAsync(key, CommandFlags.DemandMaster).Returns(RedisType.String);
        }

        object[] args = typed ? ["4", "MATCH", "{old}:*", "COUNT", 128, "TYPE", "string"] : ["4", "MATCH", "{old}:*", "COUNT", 128];
        server.ExecuteAsync(2, "SCAN", Arg.Is<object[]>(actual => actual.SequenceEqual(args)), CommandFlags.DemandMaster)
            .Returns(RedisResult.Create([RedisResult.Create((RedisValue)"9"), RedisResult.Create([.. results.Select(RedisResult.Create)])]));

        side.Database.Should().BeSameAs(views.SourcePrefixed);
        var page = await side.ScanPageAsync(server, new MoveScan("*", KeyMoveKind.String), "4", 128, TestContext.Current.CancellationToken);

        page.Cursor.Should().Be("9");
        page.Keys.Should().Equal(results);
        side.TryGetOwnedLogicalKey(page.Keys[0], out var owned).Should().BeTrue();
        owned.Should().Be("app:s:k");
        side.TryGetOwnedLogicalKey(page.Keys[1], out _).Should().BeFalse();
        _ = raw.Received(typed ? 0 : 2).KeyTypeAsync(results[0], CommandFlags.DemandMaster);
        _ = raw.Received(typed ? 0 : 1).KeyTypeAsync(results[1], CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task The_scan_escapes_a_tagged_connection_prefix_and_keeps_the_logical_glob()
    {
        const string prefix = @"{a[b]*?\c}:";
        const string expectedPattern = @"{a\[b\]\*\?\\c}:app:*";
        using var views = Views(out var raw, out _, sourcePrefix: prefix);
        var side = Side(views, RecordSide.Src, slotEnforced: true);
        var server = Substitute.For<IServer>();
        RedisKey[] keys = [prefix + "app:s:k", prefix + "foreign:k", "{abZZc}:app:s:k"];
        raw.Database.Returns(2);
        server.ExecuteAsync(2, "SCAN", Arg.Any<object[]>(), CommandFlags.DemandMaster).Returns(call =>
        {
            var args = call.ArgAt<object[]>(2);
            var pattern = (string)args[2];
            var matches = keys.Where(key => GlobPatterns.Matches(pattern, key.ToString()));
            return RedisResult.Create([RedisResult.Create((RedisValue)"0"), RedisResult.Create([.. matches.Select(RedisResult.Create)])]);
        });

        var page = await side.ScanPageAsync(server, new MoveScan("app:*", null), "0", 128, TestContext.Current.CancellationToken);

        page.Keys.Should().Equal(keys[0]);
        _ = server.Received(1).ExecuteAsync(2, "SCAN", Arg.Is<object[]>(args => (string)args[2] == expectedPattern), CommandFlags.DemandMaster);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_untyped_scan_keeps_all_keys_for_classification(bool typed)
    {
        using var views = Views(out var raw, out _);
        var side = Side(views, RecordSide.Src, typed: typed);
        var server = Substitute.For<IServer>();
        RedisKey[] results = ["{old}:app:s:k", "{old}:other:h"];
        raw.Database.Returns(2);
        object[] args = ["0", "MATCH", "{old}:*", "COUNT", 128];
        server.ExecuteAsync(2, "SCAN", Arg.Is<object[]>(actual => actual.SequenceEqual(args)), CommandFlags.DemandMaster)
            .Returns(RedisResult.Create([RedisResult.Create((RedisValue)"0"), RedisResult.Create([.. results.Select(RedisResult.Create)])]));

        var page = await side.ScanPageAsync(server, new MoveScan("*", null), "0", 128, TestContext.Current.CancellationToken);

        page.Keys.Should().Equal(results);
        _ = raw.DidNotReceiveWithAnyArgs().KeyTypeAsync(default);
    }

    [Theory]
    [InlineData("app:s:{redis-tag}:name")]
    [InlineData("app:s:{redis-tag}:name:marker")]
    [InlineData("app:s:plain")]
    [InlineData("app:h:{}:plain")]
    [InlineData("app:h:unbalanced{")]
    public void The_destination_control_fence_staging_and_records_follow_the_data_slot(string logical)
    {
        using var views = Views(out _, out _);
        var side = Side(views, RecordSide.Dst, slotEnforced: true);
        var records = side.Records(Group, logical);
        var effect = records.Effect;
        var staging = side.Staging(logical, Nonce);
        var slot = HashSlot.Of(logical);
        var tag = SlotTags.For(slot);

        effect.Data.Should().Be((RedisKey)logical);
        effect.Control.Should().Be((RedisKey)$"app:mg:{{{tag}}}:ctl:{Group}");
        var tagged = logical.StartsWith("app:s:{redis-tag}:", StringComparison.Ordinal);
        effect.Fence.ToString().Should().StartWith(tagged ? "mg:app:s:{redis-tag}:" : $"app:mg:{{{tag}}}:g:");
        staging.ToString().Should().StartWith(tagged ? "app:s:{redis-tag}:" : $"app:mg:{{{tag}}}:s:");
        RedisKey[] names = [effect.Control, effect.Fence, staging, effect.Marker, effect.Tokens, records.PeerWitnesses];
        names.Should().OnlyHaveUniqueItems();
        foreach (var key in names)
        {
            HashSlot.Of(key.ToString()).Should().Be(slot, key.ToString());
        }
    }

    [Theory]
    [InlineData("")]
    [InlineData("nonce")]
    [InlineData("0123456789abcdef0123456789abcde")]
    [InlineData("0123456789abcdef0123456789abcdef0")]
    [InlineData("0123456789abcdef0123456789abcdeg")]
    [InlineData("0123456789abcdef0123456789abcdeF")]
    public void Staging_rejects_a_nonce_outside_the_reserved_key_grammar(string nonce)
    {
        using var views = Views(out _, out _);
        var side = Side(views, RecordSide.Dst, slotEnforced: true);

        var act = () => side.Staging("app:s:{redis-tag}:name", nonce);

        act.Should().Throw<ArgumentException>().WithParameterName(nameof(nonce));
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(false, false)]
    public void Tokens_and_peer_witnesses_are_distinct_stable_per_key_records(bool source, bool slotEnforced)
    {
        using var views = Views(out _, out _);
        var side = Side(views, source ? RecordSide.Src : RecordSide.Dst, slotEnforced: slotEnforced);
        const string tagged = "app:s:{shared}:κ";
        const string other = "app:s:{shared}:κ:marker";
        var first = side.Records(Group, tagged);
        var second = side.Records(Group, other);

        side.Records(Group, tagged).Should().Be(first);
        RedisKey[] keys = [first.Effect.Fence, first.Effect.Marker, first.Effect.Tokens, first.PeerWitnesses, second.Effect.Fence, second.Effect.Marker, second.Effect.Tokens, second.PeerWitnesses];
        keys.Should().OnlyHaveUniqueItems();
        first.Effect.Data.Should().Be((RedisKey)tagged);
        var names = new MoveKeyNames(source ? Prefix : string.Empty, Library, slotEnforced);
        first.Effect.Fence.Should().Be(source ? names.ReverseFence(tagged) : names.ForwardFence(tagged));
        if (source)
        {
            foreach (var key in keys.Append(first.Effect.Control).Append(side.Staging(tagged, Nonce)))
            {
                HashSlot.Of(side.ToPhysical(key.ToString()).ToString()).Should().Be(HashSlot.Of(Prefix + tagged));
                key.ToString().Should().NotStartWith(Prefix);
            }
        }
        else if (!slotEnforced)
        {
            first.Effect.Control.Should().Be((RedisKey)$"app:mg:ctl:{Group}");
        }
    }

    [Theory]
    [InlineData(Prefix)]
    [InlineData("")]
    public void A_raw_state_key_of_the_source_names_its_group_whatever_the_connection_prefix(string prefix)
    {
        using var views = Views(out _, out _, sourcePrefix: prefix);
        var side = Side(views, RecordSide.Src);

        side.RawStateGroup("app:mg:{grp}:state").Should().Be("grp");
    }

    [Theory]
    [InlineData("app:mg:{grp}:lead")]
    [InlineData("app:mg:{grp}")]
    [InlineData("app:mg:{}:state")]
    [InlineData("other:mg:{grp}:state")]
    [InlineData("app:s:{grp}:state")]
    public void A_key_that_is_not_a_raw_state_names_no_group(string key)
    {
        using var views = Views(out _, out _);

        Side(views, RecordSide.Src).RawStateGroup(key).Should().BeNull();
    }

    [Theory]
    [InlineData("app:mg:{grp}:dry", "grp")]
    [InlineData("app:mg:{grp}:dry:rev", "grp")]
    [InlineData("app:mg:{grp}:dry:extra", null)]
    [InlineData("app:mg:{grp}:state", null)]
    [InlineData("app:mg:{}:dry", null)]
    [InlineData("other:mg:{grp}:dry", null)]
    public void A_raw_dry_run_report_of_the_source_names_its_group(string key, string? group)
    {
        using var views = Views(out _, out _);

        Side(views, RecordSide.Src).RawDryRunGroup(key).Should().Be(group);
        Side(views, RecordSide.Dst).RawDryRunGroup(key).Should().BeNull();
    }

    [Fact]
    public void A_raw_version_record_of_the_source_names_its_group_only_with_the_type_it_is_written_with()
    {
        using var views = Views(out _, out _);
        var names = new MoveKeyNames(string.Empty, Library, cluster: false);
        var records = new (RedisKey Key, RedisType Type)[]
        {
            (names.Versions("grp", "c"), RedisType.SortedSet),
            (names.VersionAnchors("grp", "c"), RedisType.Hash),
            (names.VersionSeed("grp", "c"), RedisType.String),
        };

        foreach (var (key, type) in records)
        {
            Side(views, RecordSide.Src).RawVersionRecordGroup(key, type).Should().Be("grp", key.ToString());
            Side(views, RecordSide.Dst).RawVersionRecordGroup(key, type).Should().BeNull(key.ToString());
            foreach (var other in records.Select(r => r.Type).Where(t => t != type))
            {
                Side(views, RecordSide.Src).RawVersionRecordGroup(key, other).Should().BeNull($"{key} as {other}");
            }
        }
    }

    [Theory]
    [InlineData("app:mg:{grp}:vers:")]
    [InlineData("app:mg:{grp}:vers:c=x")]
    [InlineData("app:mg:{grp}:vers:c}")]
    [InlineData("app:mg:{grp}:versx:c")]
    [InlineData("app:mg:{grp}:clrlock:c")]
    [InlineData("app:mg:{}:vers:c")]
    [InlineData("app:mg:{grp}vers:c")]
    [InlineData("other:mg:{grp}:vers:c")]
    public void A_key_outside_the_version_record_grammar_names_no_group(string key)
    {
        using var views = Views(out _, out _);

        Side(views, RecordSide.Src).RawVersionRecordGroup(key, RedisType.SortedSet).Should().BeNull();
    }

    [Fact]
    public void A_raw_version_record_with_an_invalid_group_cannot_be_attributed()
    {
        using var views = Views(out _, out _);

        var read = () => Side(views, RecordSide.Src).RawVersionRecordGroup("app:mg:{a b}:vers:c", RedisType.SortedSet);

        read.Should().Throw<FormatException>();
    }

    [Fact]
    public void A_raw_state_key_is_only_recognized_on_the_source()
    {
        using var views = Views(out _, out _);

        Side(views, RecordSide.Dst).RawStateGroup("app:mg:{grp}:state").Should().BeNull();
    }

    [Fact]
    public void A_raw_state_key_that_is_not_valid_utf8_names_no_group()
    {
        using var views = Views(out _, out _);
        RedisKey key = (byte[])[.. Encoding.UTF8.GetBytes("app:mg:{grp"), 0xFF, .. Encoding.UTF8.GetBytes("}:state")];

        Side(views, RecordSide.Src).RawStateGroup(key).Should().BeNull();
    }

    [Fact]
    public void A_raw_state_key_with_an_invalid_group_name_is_refused()
    {
        using var views = Views(out _, out _);

        var read = () => Side(views, RecordSide.Src).RawStateGroup("app:mg:{bad group}:state");

        read.Should().Throw<FormatException>();
    }

    [Theory]
    [InlineData('.', true, "app.x", true)]
    [InlineData('.', true, "app:x", false)]
    [InlineData('.', true, "x.app", false)]
    [InlineData('|', false, "x|app", true)]
    [InlineData('|', false, "app|x", false)]
    public void An_owned_key_carries_the_library_affix_where_the_layout_puts_it(char separator, bool leads, string logical, bool owned)
    {
        using var views = Views(out _, out _);
        var composer = new KeyComposer(separator, leads ? KeyPlacement.Prefix : KeyPlacement.Suffix, shardKey: false);
        var affix = composer.Affix("app");
        var caps = new SideCapabilities([], ScanMode.PerShard, false, [], []);
        var side = new InstanceSide(views, RecordSide.Dst, new MoveKeyNames(string.Empty, affix, false), caps, [affix], composer: composer);

        side.IsOwnedLogicalKey(logical).Should().Be(owned);
    }
    private static InstanceMoverSides ScanningSides(MoveViews views, out List<int> counts)
    {
        var server = Substitute.For<IServer>();
        var requests = counts = [];
        server.ExecuteAsync(Arg.Any<int>(), ScanCommand, Arg.Any<object[]>(), CommandFlags.DemandMaster)
            .Returns(call =>
            {
                var arguments = call.Arg<object[]>();
                requests.Add((int)arguments[4]);
                return RedisResult.Create([RedisResult.Create((RedisValue)EndCursor), RedisResult.Create(Array.Empty<RedisResult>())]);
            });
        var generations = Substitute.For<IGenerationSource>();
        var generation = new ServerGeneration(Group, Nonce);
        generations.ReadPairAsync(Arg.Any<CancellationToken>()).Returns(new GenerationPair(generation, generation));
        return new InstanceMoverSides(
            Side(views, RecordSide.Src, typed: true),
            Side(views, RecordSide.Dst, typed: true),
            (_, _) => Task.FromResult<IReadOnlyList<IServer>>([server]),
            generations,
            views.Changes,
            new InstanceRollWatch());
    }

    private static InstanceSide Side(MoveViews views, RecordSide role, bool slotEnforced = false, bool typed = false, string[]? ownedPrefixes = null, string? namesPrefix = null, bool? namesCluster = null)
    {
        var caps = new SideCapabilities([], ScanMode.PerShard, slotEnforced, [], []) { TypedScan = typed };
        var names = new MoveKeyNames(namesPrefix ?? (role == RecordSide.Src ? views.SourcePrefix : string.Empty), Library, namesCluster ?? slotEnforced);
        return new InstanceSide(views, role, names, caps, ownedPrefixes ?? [Library, "second:"]);
    }

    private static MoveViews Views(out IDatabase raw, out IDatabase destination, string sourcePrefix = Prefix)
    {
        var source = Substitute.For<IDatabase>();
        var sourceMux = Substitute.For<IConnectionMultiplexer>();
        source.Multiplexer.Returns(sourceMux);
        source.Database.Returns(2);
        raw = Substitute.For<IDatabase>();
        sourceMux.GetDatabase(2).Returns(raw);
        destination = Substitute.For<IDatabase>();
        destination.Multiplexer.Returns(Substitute.For<IConnectionMultiplexer>());
        return MoveViews.Create(source, destination, sourcePrefix);
    }
}
