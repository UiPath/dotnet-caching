using System.Net;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed class InstanceInventoryReaderEvidenceTests
{
    private const string Library = "lib:";
    private const long Budget = InstanceForeignSourceKeyListing.DefaultForeignSourceKeyListingMaxBytes;

    private static readonly string Lease = "urn:imr-x|" + new string('a', 32);
    private static readonly EndPoint First = new IPEndPoint(IPAddress.Parse("10.0.0.1"), 6379);
    private static readonly EndPoint Second = new IPEndPoint(IPAddress.Parse("10.0.0.2"), 6379);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Inventory_requests_one_paced_page_per_2048_keys_unless_the_page_size_is_set()
    {
        var primary = new ScriptedPrimary(First);

        await ReadAsync(primary);

        primary.ScanCountHint.Should().Be(2_048);

        var smaller = new ScriptedPrimary(First);

        await Reader([smaller], RecordSide.Src, out _, pageSize: 17).ReadAsync(Budget, Ct);

        smaller.ScanCountHint.Should().Be(17);
    }

    [Fact]
    public void An_inventory_page_size_below_one_is_refused()
    {
        var create = () => Reader([new ScriptedPrimary(First)], RecordSide.Src, out _, pageSize: 0);

        create.Should().Throw<ArgumentOutOfRangeException>();
    }

    [Theory]
    [InlineData("# Modules\r\nmodule:name=vectorset,ver=1,api=1,filters=0,usedby=[],using=[],options=[]\r\n")]
    [InlineData("# Modules\r\nmodule:name=ReJSON,ver=80000,api=1,filters=0,usedby=[],using=[],options=[]\r\n")]
    [InlineData("# Modules\r\n")]
    public async Task A_server_with_modules_is_inventoried_by_the_type_of_each_key(string modules)
    {
        var primary = new ScriptedPrimary(First) { Info = Sections(modules) };
        primary.Databases[0] = new()
        {
            [Library + "a"] = "string",
            [Library + "vectors"] = "vectorset",
            [Library + "doc"] = "ReJSON-RL",
            ["other:doc"] = "ReJSON-RL",
            [$"mg:{Library}a"] = "ReJSON-RL",
            [$"{Library}mg:{{ok}}:state"] = "vectorset",
        };

        // The host's owner, FinalDataOwner, gives no owner to a type no cache stores, before it looks at the key.
        InstanceKeyRegistration.FinalDataOwner(Substitute.For<IGroupKeySpace>(), ["a"], Library + "vectors", RedisType.VectorSet).Should().BeNull();
        InstanceKeyRegistration.FinalDataOwner(Substitute.For<IGroupKeySpace>(), ["a"], Library + "doc", RedisType.Unknown).Should().BeNull();
        var registration = new InstanceKeyRegistration((_, type) => KeyInventory.KindOf(type) is null ? null : "a");

        var inventory = await Reader([primary], RecordSide.Src, out _, registration).ReadAsync(Budget, Ct);

        inventory.Movable.Should().Be(1);
        inventory.Invalid.Should().Be(4, "an owned key or a move record name of a module's type cannot be moved or read, so the gates refuse it");
        inventory.TransferRecords.Should().Be(0, "a marker name that holds a module's type is no marker the copy can read");
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.Control).Should().Be(0);
        inventory.ForeignSourceKeys.Should().Equal([Convert.ToHexString("other:doc"u8)], "the listing keeps a foreign key as the hex of its bytes");
        inventory.RedisTypes[RedisType.VectorSet].Should().Be(2);
        inventory.RedisTypes[RedisType.Unknown].Should().Be(3);
        primary.InfoReads("modules").Should().Be(0, "the module list no longer decides the inventory");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_record_key_with_an_invalid_group_name_is_counted_invalid_instead_of_aborting_the_inventory(bool source)
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new()
        {
            [$"{Library}mg:{{bad group}}:state"] = "hash",
            [$"{Library}mg:{{ok}}:state"] = "hash",
        };

        var inventory = await ReadAsync(primary, source ? RecordSide.Src : RecordSide.Dst);

        inventory.Invalid.Should().Be(1);
        inventory.StateGroups.Should().Equal("ok");
    }

    [Fact]
    public async Task A_leader_key_with_an_invalid_group_name_is_counted_invalid()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [$"{Library}mg:{{bad group}}:lead"] = "string" };

        var inventory = await ReadAsync(primary, RecordSide.Dst);

        inventory.Invalid.Should().Be(1);
        inventory.AdmissionControlsByGroup.Should().BeEmpty();
    }

    [Fact]
    public async Task Admission_controls_count_the_leader_strings_and_state_hashes_of_each_group()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new()
        {
            [$"{Library}mg:{{a}}:lead"] = "string",
            [$"{Library}mg:{{a}}:state"] = "hash",
            [$"{Library}mg:{{b}}:state"] = "hash",
            [$"{Library}mg:{{c}}:state"] = "string",
        };

        var inventory = await ReadAsync(primary, RecordSide.Dst);

        inventory.AdmissionControlsByGroup.Should().BeEquivalentTo(new Dictionary<string, long> { ["a"] = 2, ["b"] = 1 });
        inventory.StateGroups.Should().BeEquivalentTo("a", "b");
    }

    [Fact]
    public async Task The_enrollment_of_a_groups_state_is_its_own_admission_control()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new()
        {
            [$"{Library}mg:{{a}}:state"] = "hash",
            [$"{Library}mg:{{a}}:state:enrollment"] = "hash",
            [$"{Library}mg:{{b}}:state:enrollment"] = "hash",
        };

        var inventory = await ReadAsync(primary, RecordSide.Dst);

        inventory.AdmissionControlsByGroup.Should().BeEquivalentTo(new Dictionary<string, long> { ["a"] = 2, ["b"] = 1 });
        inventory.StateGroups.Should().BeEquivalentTo("a");
    }

    [Fact]
    public async Task A_control_record_written_before_any_pend_is_its_groups_slot_control()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [$"{Library}mg:ctl:a"] = "hash" };

        var inventory = await ReadAsync(primary, RecordSide.Dst);

        inventory.SlotControlsByGroup.Should().BeEquivalentTo(new Dictionary<string, long> { ["a"] = 1 });
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_cutover_record_of_the_router_is_its_own_record_and_not_a_foreign_key(bool registered)
    {
        const string acks = "mg:{ns:a}:ack";
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [acks] = "hash" };
        var registration = new InstanceKeyRegistration((_, _) => null, RouterRecords: registered ? new Dictionary<string, RedisType>(StringComparer.Ordinal) { [acks] = RedisType.Hash } : null);

        var inventory = await Reader([primary], RecordSide.Dst, out _, registration).ReadAsync(Budget, Ct);

        inventory.Classes.GetValueOrDefault(InstanceKeyClass.RouterRecord).Should().Be(registered ? 1 : 0);
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.ForeignSource).Should().Be(registered ? 0 : 1);
    }

    [Fact]
    public async Task The_stream_maintainers_lock_and_quarantine_hashes_are_its_own_keys_and_a_key_of_another_name_or_type_is_not()
    {
        const string Lock = "ns:s:redisstreamhealthmaintainer:lock2";
        static string Quarantine(string stream) => "ns:h:caching:meta:stream$" + stream + "$";
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [Lock] = "string", [Quarantine("ns:st:items")] = "hash", ["ns:s:redisstreamhealthmaintainer:lock3"] = "string", [Quarantine("x")] = "string", ["ns:h:caching:meta:stream$ns:st:items"] = "hash", ["ns:h:caching:meta:stream$a$b"] = "hash", [Quarantine("a$")] = "hash" };
        primary.StringValues[Lock] = Lease;
        var registration = new InstanceKeyRegistration((_, _) => null, DestinationMaintainer: new MaintainerKeys(Lock, stream => Quarantine(stream)));

        var inventory = await Reader([primary], RecordSide.Dst, out _, registration).ReadAsync(Budget, Ct);

        inventory.Classes.GetValueOrDefault(InstanceKeyClass.Maintainer).Should().Be(3);
        inventory.Movable.Should().Be(0);
        inventory.Invalid.Should().Be(1, "a quarantine name of the wrong type is not taken for one");
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.ForeignSource).Should().Be(3, "another lock name and a quarantine name with no terminator or a wrong shape stay what they were");
    }

    [Fact]
    public async Task A_quarantine_shaped_hash_is_the_maintainers_only_with_its_owner_marker_when_the_maintainer_works_by_one()
    {
        const string Lock = "ns:s:redisstreamhealthmaintainer:lock2";
        static string Quarantine(string stream) => "ns:h:caching:meta:stream$" + stream + "$";
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [Lock] = "string", [Quarantine("ns:st:own")] = "hash", [Quarantine("ns:st:foreign")] = "hash", [Quarantine("ns:st:wrong")] = "hash" };
        primary.OwnerMarkers[Quarantine("ns:st:own")] = RedisStreamHealthMaintainer.OwnerValue;
        primary.OwnerMarkers[Quarantine("ns:st:wrong")] = "0";
        primary.StringValues[Lock] = "urn:imr-x|" + new string('a', 32);
        var registration = new InstanceKeyRegistration((_, _) => null, DestinationMaintainer: new MaintainerKeys(Lock, stream => Quarantine(stream)) { RequiresOwnerMarker = true });

        var inventory = await Reader([primary], RecordSide.Dst, out _, registration).ReadAsync(Budget, Ct);

        inventory.Classes.GetValueOrDefault(InstanceKeyClass.Maintainer).Should().Be(2, "the lock that holds a lease, and the hash that holds the marker with its value");
        inventory.Invalid.Should().Be(2, "a hash with no marker or another value is unrelated data, so it still blocks the move");
    }

    [Theory]
    [InlineData(null)]
    [InlineData("a node id")]
    [InlineData("urn:imr-x|not32hexdigits")]
    [InlineData("urn:imr-x|AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")]
    public async Task A_string_at_the_lock_name_that_is_no_lease_of_the_maintainer_is_unrelated_data(string? value)
    {
        const string Lock = "ns:s:redisstreamhealthmaintainer:lock2";
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [Lock] = "string" };
        if (value is not null)
        {
            primary.StringValues[Lock] = value;
        }

        var registration = new InstanceKeyRegistration((_, _) => null, DestinationMaintainer: new MaintainerKeys(Lock, stream => "ns:h:caching:meta:stream$" + stream + "$") { RequiresOwnerMarker = true });

        var inventory = await Reader([primary], RecordSide.Dst, out _, registration).ReadAsync(Budget, Ct);

        inventory.Classes.GetValueOrDefault(InstanceKeyClass.Maintainer).Should().Be(0);
        inventory.Invalid.Should().Be(1, "a string the maintainer did not write blocks the move");
    }
    [Theory]
    [InlineData(null, false)]
    [InlineData("a node id", false)]
    [InlineData("urn:imr-x|not32hexdigits", false)]
    [InlineData("urn:imr-x|0123456789abcdef0123456789abcdef", true)]
    public async Task The_lock_of_a_maintainer_that_writes_no_owner_marker_is_still_the_maintainers_only_when_it_holds_a_lease(string? value, bool maintainers)
    {
        const string Lock = "ns:s:redisstreamhealthmaintainer:lock2";
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [Lock] = "string" };
        if (value is not null)
        {
            primary.StringValues[Lock] = value;
        }

        var registration = new InstanceKeyRegistration((_, _) => null, DestinationMaintainer: new MaintainerKeys(Lock, stream => "ns:h:caching:meta:stream$" + stream + "$"));

        var inventory = await Reader([primary], RecordSide.Dst, out _, registration).ReadAsync(Budget, Ct);

        inventory.Classes.GetValueOrDefault(InstanceKeyClass.Maintainer).Should().Be(maintainers ? 1 : 0);
        inventory.Invalid.Should().Be(maintainers ? 0 : 1, "a string at the lock name that holds no lease is unrelated data, so it blocks the move");
    }

    [Theory]
    [InlineData(-2, false)]
    [InlineData(-1, false)]
    [InlineData(0, true)]
    [InlineData(1, true)]
    [InlineData(600_000, true)]
    public async Task A_lease_at_the_lock_name_with_no_expiry_is_unrelated_data_since_the_maintainer_always_sets_one(long remaining, bool maintainers)
    {
        const string Lock = "ns:s:redisstreamhealthmaintainer:lock2";
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [Lock] = "string" };
        primary.StringValues[Lock] = Lease;
        primary.RemainingLifetimes[Lock] = remaining;
        var registration = new InstanceKeyRegistration((_, _) => null, DestinationMaintainer: new MaintainerKeys(Lock, stream => "ns:h:caching:meta:stream$" + stream + "$"));

        var inventory = await Reader([primary], RecordSide.Dst, out _, registration).ReadAsync(Budget, Ct);

        inventory.Classes.GetValueOrDefault(InstanceKeyClass.Maintainer).Should().Be(maintainers ? 1 : 0);
        inventory.Invalid.Should().Be(maintainers ? 0 : 1, "a persistent string the maintainer could never take blocks the move");
    }
    [Fact]
    public async Task A_replacement_lease_that_is_gone_before_its_proof_is_skipped_not_counted_invalid()
    {
        const string Lock = "ns:s:redisstreamhealthmaintainer:lock2";
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [Lock] = "string" };
        primary.StringValues[Lock] = Lease;
        primary.ExpireAtFirstPttl.Add(Lock);
        primary.VanishAfterTypeReads[Lock] = 2;
        var registration = new InstanceKeyRegistration((_, _) => null, DestinationMaintainer: new MaintainerKeys(Lock, stream => "ns:h:caching:meta:stream$" + stream + "$"));

        var inventory = await Reader([primary], RecordSide.Dst, out _, registration).ReadAsync(Budget, Ct);

        inventory.Classes.GetValueOrDefault(InstanceKeyClass.Maintainer).Should().Be(0);
        inventory.Invalid.Should().Be(0, "the replacement expired or was released before it could be proven, so there is nothing to block the move");
    }
    [Fact]
    public async Task A_lease_whose_expiry_was_read_for_another_writers_value_is_no_exemption()
    {
        const string Lock = "ns:s:redisstreamhealthmaintainer:lock2";
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [Lock] = "string" };
        primary.StringValues[Lock] = Lease;
        primary.ReplaceAtFirstPttl[Lock] = "unrelated-data";
        var registration = new InstanceKeyRegistration((_, _) => null, DestinationMaintainer: new MaintainerKeys(Lock, stream => "ns:h:caching:meta:stream$" + stream + "$"));

        var inventory = await Reader([primary], RecordSide.Dst, out _, registration).ReadAsync(Budget, Ct);

        inventory.Classes.GetValueOrDefault(InstanceKeyClass.Maintainer).Should().Be(0);
        inventory.Invalid.Should().Be(1, "the value changed under the expiry that was read, and the string it holds now is no lease");
    }
    [Fact]
    public async Task A_lease_that_expires_between_its_get_and_its_pttl_and_is_replaced_is_still_the_maintainers()
    {
        const string Lock = "ns:s:redisstreamhealthmaintainer:lock2";
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [Lock] = "string" };
        primary.StringValues[Lock] = Lease;
        primary.ExpireAtFirstPttl.Add(Lock);
        var registration = new InstanceKeyRegistration((_, _) => null, DestinationMaintainer: new MaintainerKeys(Lock, stream => "ns:h:caching:meta:stream$" + stream + "$"));

        var inventory = await Reader([primary], RecordSide.Dst, out _, registration).ReadAsync(Budget, Ct);

        inventory.Classes.GetValueOrDefault(InstanceKeyClass.Maintainer).Should().Be(1, "the replacement holds a valid lease");
        inventory.Invalid.Should().Be(0);
    }
    [Theory]
    [InlineData("string")]
    [InlineData("hash")]
    public async Task A_maintainer_key_that_expires_after_its_type_is_skipped_and_one_that_stays_without_evidence_is_still_invalid(string type)
    {
        const string Lock = "ns:s:redisstreamhealthmaintainer:lock2";
        const string Quarantine = "ns:h:caching:meta:stream$ns:st:gone$";
        var gone = type == "string" ? Lock : Quarantine;
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [gone] = type, ["ns:h:caching:meta:stream$ns:st:foreign$"] = "hash" };
        primary.VanishAfterType.Add(gone);
        var registration = new InstanceKeyRegistration((_, _) => null, DestinationMaintainer: new MaintainerKeys(Lock, stream => "ns:h:caching:meta:stream$" + stream + "$") { RequiresOwnerMarker = true });

        var inventory = await Reader([primary], RecordSide.Dst, out _, registration).ReadAsync(Budget, Ct);

        inventory.Classes.GetValueOrDefault(InstanceKeyClass.Maintainer).Should().Be(0);
        inventory.Invalid.Should().Be(1, "the key Redis says is gone is skipped, and the one that is there without the owner marker still blocks the move");
    }
    [Fact]
    public async Task A_quarantine_shaped_hash_needs_no_marker_when_the_maintainer_writes_none()
    {
        const string Lock = "ns:s:redisstreamhealthmaintainer:lock2";
        static string Quarantine(string stream) => "ns:h:caching:meta:stream$" + stream + "$";
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [Quarantine("ns:st:own")] = "hash" };
        var registration = new InstanceKeyRegistration((_, _) => null, DestinationMaintainer: new MaintainerKeys(Lock, stream => Quarantine(stream)));

        var inventory = await Reader([primary], RecordSide.Dst, out _, registration).ReadAsync(Budget, Ct);

        inventory.Classes.GetValueOrDefault(InstanceKeyClass.Maintainer).Should().Be(1);
        inventory.Invalid.Should().Be(0);
    }
    [Fact]
    public async Task A_key_a_cache_owns_is_data_even_when_a_key_map_gives_it_the_name_of_the_maintainers_lock()
    {
        const string Lock = "ns:s:redisstreamhealthmaintainer:lock2";
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [Lock] = "string" };
        var registration = new InstanceKeyRegistration((key, _) => key == Lock ? "orders" : null, DestinationMaintainer: new MaintainerKeys(Lock, stream => "ns:h:q$" + stream + "$"));

        var inventory = await Reader([primary], RecordSide.Dst, out _, registration).ReadAsync(Budget, Ct);

        inventory.Classes.GetValueOrDefault(InstanceKeyClass.Maintainer).Should().Be(0, "a cache owns the key, so it is not the maintainer's to exempt");
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.ForeignSource).Should().Be(1, "the key falls to the ordinary classification and blocks the empty gate");
    }

    [Theory]
    [InlineData(true, 0)]
    [InlineData(false, 1)]
    public async Task A_lock_name_that_cache_key_maps_claim_in_conflict_is_an_ambiguity_not_an_exemption(bool claimed, long exempt)
    {
        const string Lock = "ns:s:redisstreamhealthmaintainer:lock2";
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [Lock] = "string" };
        primary.StringValues[Lock] = Lease;

        // Two overlapping maps claim the name, so there is no single owner: the owner lookup gives none, and only the claim tells it from an unowned key.
        var registration = new InstanceKeyRegistration((_, _) => null, DestinationMaintainer: new MaintainerKeys(Lock, stream => "ns:h:q$" + stream + "$"), CacheClaims: (_, _) => claimed);

        var inventory = await Reader([primary], RecordSide.Dst, out _, registration).ReadAsync(Budget, Ct);

        inventory.Classes.GetValueOrDefault(InstanceKeyClass.Maintainer).Should().Be(exempt);
    }

    [Theory]
    [InlineData(RedisType.Hash, 0)]
    [InlineData(RedisType.String, 0)]
    public async Task A_cache_of_either_kind_that_maps_to_the_lock_name_keeps_it_from_being_exempt_whatever_type_it_has_now(RedisType claimedAs, long exempt)
    {
        const string Lock = "ns:s:redisstreamhealthmaintainer:lock2";
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [Lock] = "string" };
        var registration = new InstanceKeyRegistration((_, _) => null, DestinationMaintainer: new MaintainerKeys(Lock, stream => "ns:h:q$" + stream + "$"), CacheClaims: (_, type) => type == claimedAs);

        var inventory = await Reader([primary], RecordSide.Dst, out _, registration).ReadAsync(Budget, Ct);

        inventory.Classes.GetValueOrDefault(InstanceKeyClass.Maintainer).Should().Be(exempt, "the move would write that cache's own kind over the lock");
    }

    [Fact]
    public async Task Only_the_keys_with_a_maintainer_name_have_their_ownership_looked_at()
    {
        const string Lock = "ns:s:redisstreamhealthmaintainer:lock2";
        var asked = new List<string>();
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [Lock] = "string", ["ns:data:1"] = "string", ["ns:data:2"] = "string" };
        var registration = new InstanceKeyRegistration((_, _) => null, DestinationMaintainer: new MaintainerKeys(Lock, stream => "ns:h:q$" + stream + "$"), CacheClaims: (key, _) =>
        {
            asked.Add(key);
            return false;
        });

        await Reader([primary], RecordSide.Dst, out _, registration).ReadAsync(Budget, Ct);

        asked.Distinct().Should().Equal(Lock);
    }

    [Fact]
    public void A_quarantine_hash_of_a_stream_the_maintainer_does_not_scan_is_not_its_own()
    {
        var keys = new MaintainerKeys("lock", stream => "h:q`$" + stream + "`$", (_, stream) => stream.StartsWith("app:st:", StringComparison.Ordinal));

        keys.IsQuarantineKey("h:q`$app:st:orders`$").Should().BeTrue();
        keys.IsQuarantineKey("h:q`$other:st:orders`$").Should().BeFalse("another application's hash on a shared destination");
    }

    [Fact]
    public void The_shape_of_a_quarantine_key_is_worked_out_once()
    {
        var renders = 0;
        var keys = new MaintainerKeys("lock", stream =>
        {
            renders++;
            return "h:q`$" + stream + "`$";
        });

        for (var i = 0; i < 5; i++)
        {
            keys.IsQuarantineKey("data:key:" + i).Should().BeFalse();
        }

        renders.Should().Be(2, "one probe pair, however many keys are asked about");
    }

    [Fact]
    public void A_namespace_that_holds_the_probe_text_does_not_move_where_the_stream_key_is_read()
    {
        var keys = new MaintainerKeys("lock", stream => "a0a-b1b:h:q$" + stream + "$");

        keys.IsQuarantineKey("a0a-b1b:h:q$ns:st:items$").Should().BeTrue();
        keys.IsQuarantineKey("a0a-b1b:h:q$ns:st:items").Should().BeFalse();
    }

    [Fact]
    public void A_sharded_maintainer_s_quarantine_hash_is_matched_by_the_key_its_strategy_renders()
    {
#pragma warning disable CS0618 // The sharded strategy is what the maintainer's key must be matched under.
        var cache = new CacheOptions { KeyNamespace = "ns", ShardKeyEnabled = true };
#pragma warning restore CS0618
        var redis = new RedisCacheOptions();
        var maintainer = new RedisStreamHealthMaintainer(Substitute.For<IRedisConnector>(), Substitute.For<UiPath.Caching.Telemetry.ICachingTelemetryProvider>(), Options.Create(new RedisStreamsTopicOptions()), Options.Create(redis), Options.Create(cache), Microsoft.Extensions.Logging.Abstractions.NullLogger<RedisStreamHealthMaintainer>.Instance, new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        maintainer.Initialize();
        var written = maintainer.QuarantineKey("ns:st:items").ToString();
        var keys = UiPath.Caching.Migration.RouterServiceCollectionExtensions.MaintainerKeysOf(redis, cache, scopeToNamespace: false);

        written.Should().EndWith("}", "a sharded key wraps its name in braces");
        keys.IsQuarantineKey(written).Should().BeTrue();
        keys.IsQuarantineKey(written[..^1]).Should().BeFalse();
    }

    [Fact]
    public void The_scoped_maintainer_lock_is_the_same_key_whether_or_not_the_cache_shards_its_keys()
    {
#pragma warning disable CS0618 // The sharding setting is what the lock must not depend on.
        var sharded = new CacheOptions { KeyNamespace = "ns", ShardKeyEnabled = true };
#pragma warning restore CS0618
        var plain = new CacheOptions { KeyNamespace = "ns" };
        var redis = new RedisCacheOptions();

        var shardedKey = UiPath.Caching.Migration.RouterServiceCollectionExtensions.MaintainerKeysOf(redis, sharded, scopeToNamespace: true).LockKey;

        shardedKey.Should().Be(UiPath.Caching.Migration.RouterServiceCollectionExtensions.MaintainerKeysOf(redis, plain, scopeToNamespace: true).LockKey);
        shardedKey.Should().NotContain("{");
    }

    [Fact]
    public void A_written_scan_pattern_exempts_only_the_quarantine_hashes_of_the_streams_it_matches_with_the_connection_prefix()
    {
        var services = new ServiceCollection();
        services.AddSingleton(Options.Create(new RedisCacheOptions()));
        services.AddSingleton(Options.Create(new CacheOptions { KeyNamespace = "ns" }));
        services.AddSingleton(Options.Create(new RedisStreamsTopicOptions { Enabled = true, MaintainerSearchPattern = "c:ns:st:mine*" }));
        services.AddSingleton<RedisStreamsTopicProvider>(_ => throw new InvalidOperationException("Only its registration is read."));
        using var provider = services.BuildServiceProvider();
        var keys = UiPath.Caching.Migration.RouterServiceCollectionExtensions.ApplicationMaintainerKeys(provider)!;

        keys.IsQuarantineKey(keys.QuarantineKeyOf("ns:st:mine1"), "c:").Should().BeTrue("the physical stream key c:ns:st:mine1 is one the pattern scans");
        keys.IsQuarantineKey(keys.QuarantineKeyOf("ns:st:theirs"), "c:").Should().BeFalse("another application's stream the pattern leaves out");
        keys.IsQuarantineKey(keys.QuarantineKeyOf("ns:st:mine1"), "other:").Should().BeFalse("the same stream under another connection prefix is not the scanned key");
    }

    [Fact]
    public void An_application_registering_streams_with_broadcast_off_runs_no_maintainer_and_exempts_no_key()
    {
        var services = new ServiceCollection();
        services.AddSingleton(Options.Create(new RedisCacheOptions()));
        services.AddSingleton(Options.Create(new CacheOptions { KeyNamespace = "ns", BroadcastEnabled = false }));
        services.AddSingleton(Options.Create(new RedisStreamsTopicOptions { Enabled = true }));
        services.AddSingleton<RedisStreamsTopicProvider>(_ => throw new InvalidOperationException("Only its registration is read."));
        using var provider = services.BuildServiceProvider();

        UiPath.Caching.Migration.RouterServiceCollectionExtensions.ApplicationMaintainerKeys(provider).Should().BeNull("the maintainer's worker never starts with broadcast off");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Each_side_exempts_only_the_keys_of_the_maintainer_that_runs_on_it(bool destination)
    {
        const string Application = "app:s:redisstreamhealthmaintainer:lock2";
        const string Bare = "redisstreamhealthmaintainer:lock2";
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [Application] = "string", [Bare] = "string" };
        primary.StringValues[Application] = Lease;
        primary.StringValues[Bare] = Lease;
        var registration = new InstanceKeyRegistration((_, _) => null, SourceMaintainer: new MaintainerKeys(Application, stream => "app:h:q" + stream), DestinationMaintainer: new MaintainerKeys(Bare, stream => "h:q" + stream));

        var inventory = await Reader([primary], destination ? RecordSide.Dst : RecordSide.Src, out _, registration).ReadAsync(Budget, Ct);

        inventory.Classes.GetValueOrDefault(InstanceKeyClass.Maintainer).Should().Be(1, "only the side's own lock is exempt");
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.ForeignSource).Should().Be(1, "the other side's name is not");
    }

    [Fact]
    public async Task A_key_of_another_type_under_a_cutover_record_name_is_invalid_and_not_the_router_record()
    {
        const string state = "mg:{ns:a}:sw";
        const string acks = "mg:{ns:a}:ack";
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [state] = "list", [acks] = "hash" };
        var registration = new InstanceKeyRegistration((_, _) => null, RouterRecords: new Dictionary<string, RedisType>(StringComparer.Ordinal) { [state] = RedisType.String, [acks] = RedisType.Hash });

        var inventory = await Reader([primary], RecordSide.Dst, out _, registration).ReadAsync(Budget, Ct);

        inventory.Classes.GetValueOrDefault(InstanceKeyClass.RouterRecord).Should().Be(1, "the acknowledgements are a hash");
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.Invalid).Should().Be(1, "a switch record is a string, and this one is a list");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_cutover_record_of_a_group_outside_the_move_is_the_router_record_only_on_the_destination(bool destination)
    {
        const string state = "mg:{ns:b}:sw";
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [state] = "string" };
        var registration = new InstanceKeyRegistration((_, _) => null, DestinationOnlyRecords: new Dictionary<string, RedisType>(StringComparer.Ordinal) { [state] = RedisType.String });

        var inventory = await Reader([primary], destination ? RecordSide.Dst : RecordSide.Src, out _, registration).ReadAsync(Budget, Ct);

        // The router writes that record only through the library connection, so on the source a key of that name is a foreign one.
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.RouterRecord).Should().Be(destination ? 1 : 0);
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.ForeignSource).Should().Be(destination ? 0 : 1);
    }

    [Fact]
    public async Task Only_a_same_slot_library_write_deadline_string_is_ignored()
    {
        var names = new MoveKeyNames(string.Empty, Library, cluster: true);
        var state = names.State("a");
        var deadline = MoveKeyNames.WriteDeadline(state).ToString();
        HashSlot.Of(deadline).Should().Be(HashSlot.Of(state.ToString()));
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new()
        {
            [deadline] = "string",
            [deadline + ":other"] = "string",
            [MoveKeyNames.WriteDeadline(state).ToString()] = "hash",
        };

        var inventory = await ReadAsync(primary, RecordSide.Dst);

        inventory.Classes.Should().ContainSingle().Which.Should().Be(new KeyValuePair<InstanceKeyClass, long>(InstanceKeyClass.Control, 2));
        inventory.RedisTypes[RedisType.String].Should().Be(1);
        inventory.RedisTypes[RedisType.Hash].Should().Be(1);
    }

    [Fact]
    public async Task Owned_hash_keys_are_counted_apart_from_strings_and_control_hashes()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new()
        {
            [Library + "a"] = "string",
            [Library + "h1"] = "hash",
            [Library + "h2"] = "hash",
            [new MoveKeyNames(string.Empty, Library, cluster: false).State("a").ToString()] = "hash",
        };

        var inventory = await Reader([primary], RecordSide.Src, out _, new InstanceKeyRegistration((_, _) => "a")).ReadAsync(Budget, Ct);

        inventory.Movable.Should().Be(3);
        inventory.HashKeys.Should().Equal(new Dictionary<string, long> { ["a"] = 2 });
    }

    [Fact]
    public async Task Owned_hashes_over_the_cap_are_counted_by_a_pipelined_length_read_of_hashes_only()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new()
        {
            [Library + "a"] = "string",
            [Library + "small"] = "hash",
            [Library + "edge"] = "hash",
            [Library + "big"] = "hash",
            [new MoveKeyNames(string.Empty, Library, cluster: false).State("a").ToString()] = "hash",
        };
        primary.HashLengths[Library + "small"] = 1;
        primary.HashLengths[Library + "edge"] = 4;
        primary.HashLengths[Library + "big"] = 5;

        var inventory = await Reader([primary], RecordSide.Src, out _, new InstanceKeyRegistration((_, _) => "a"), hashCap: 4).ReadAsync(Budget, Ct);

        inventory.HashKeys.Should().Equal(new Dictionary<string, long> { ["a"] = 3 });
        inventory.HashTooLarge.Should().Equal(new Dictionary<string, long> { ["a"] = 1 });
        primary.HashLengthReads.Select(key => key.ToString()).Should().BeEquivalentTo(Library + "small", Library + "edge", Library + "big");
    }

    [Fact]
    public async Task No_length_is_read_when_the_group_has_no_hash_cache()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [Library + "h1"] = "hash" };
        primary.HashLengths[Library + "h1"] = 99;

        var inventory = await Reader([primary], RecordSide.Src, out _, new InstanceKeyRegistration((_, _) => "a")).ReadAsync(Budget, Ct);

        inventory.HashTooLarge.Should().BeEmpty();
        primary.HashLengthReads.Should().BeEmpty();
    }

    [Fact]
    public async Task A_slot_control_hash_is_attributed_to_its_group()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [$"{Library}mg:{{x}}:ctl:g1"] = "hash" };

        var inventory = await ReadAsync(primary, RecordSide.Dst);

        inventory.SlotControlsByGroup.Should().BeEquivalentTo(new Dictionary<string, long> { ["g1"] = 1 });
    }

    [Fact]
    public async Task No_raw_peer_state_reads_as_none()
    {
        var reader = Reader(new ScriptedPrimary(First), RecordSide.Src, out var raw);
        raw.HashGetAllAsync(Arg.Any<RedisKey>(), CommandFlags.DemandMaster).Returns([]);

        (await reader.ReadRawStateAsync("g", Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_raw_peer_state_is_read_through_the_view_of_the_connection_prefix()
    {
        var source = Substitute.For<IDatabase>();
        var reader = Reader([new ScriptedPrimary(First)], RecordSide.Src, out _, source: source);
        source.HashGetAllAsync($"{Library}mg:{{g}}:state", CommandFlags.DemandMaster)
            .Returns([new HashEntry("ep", "4"), new HashEntry("id", "mover"), new HashEntry("st", "S3")]);

        var state = await reader.ReadRawStateAsync("g", Ct);

        state.Should().NotBeNull();
        state!.Ep.Should().Be(4);
        state.State.Should().Be("S3");
    }

    [Fact]
    public async Task A_raw_peer_state_without_an_identity_is_unreadable_evidence_not_a_raw_exception()
    {
        var source = Substitute.For<IDatabase>();
        var reader = Reader([new ScriptedPrimary(First)], RecordSide.Src, out _, source: source);
        source.HashGetAllAsync(Arg.Any<RedisKey>(), CommandFlags.DemandMaster).Returns([new HashEntry("st", "S3")]);

        var read = () => reader.ReadRawStateAsync("g", Ct);

        await read.Should().ThrowAsync<InstanceEvidenceException>().WithMessage("raw_peer_state_unreadable");
    }

    [Theory]
    [InlineData("timeout")]
    [InlineData("command")]
    [InlineData("server")]
    [InlineData("replica")]
    [InlineData("no_run_id")]
    public async Task A_primary_generation_that_cannot_be_read_refuses_the_dependency_inventory(string kind)
    {
        var primary = new ScriptedPrimary(First)
        {
            Generation = _ => kind switch
            {
                "timeout" => throw new TimeoutException("no INFO"),
                "command" => throw new RedisCommandException("INFO is refused"),
                "server" => throw new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM"),
                "replica" => "role:slave\r\nrun_id:r\r\nmaster_replid:p\r\n",
                _ => "role:master\r\nmaster_replid:p\r\n",
            },
        };

        var read = () => Reader(primary, RecordSide.Src, out _).ReadDependenciesAsync(Budget, Ct);

        await read.Should().ThrowAsync<InstanceEvidenceException>().WithMessage("dependency_inventory_generation_unavailable");
    }

    [Fact]
    public async Task A_failed_generation_read_leaves_no_other_primary_read_in_flight()
    {
        var failing = new ScriptedPrimary(First) { Generation = _ => throw new TimeoutException("no INFO") };
        var other = new ScriptedPrimary(Second);

        var read = () => Reader([failing, other], RecordSide.Src, out _).ReadDependenciesAsync(Budget, Ct);

        await read.Should().ThrowAsync<InstanceEvidenceException>();
        other.GenerationReads.Should().Be(0);
    }

    private static Func<string, int, string> Sections(object? modules)
    {
        return (section, _) => section switch
        {
            "modules" => modules switch
            {
                string text => text,
                Exception error => throw error,
                _ => throw new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR unknown section"),
            },
            "keyspace" => "# Keyspace\r\n",
            _ => throw new NotSupportedException(section),
        };
    }

    private static Task<InstanceInventory> ReadAsync(ScriptedPrimary primary, RecordSide role = RecordSide.Src) =>
        Reader(primary, role, out _).ReadAsync(Budget, Ct);

    private static InstanceInventoryReader Reader(ScriptedPrimary primary, RecordSide role, out IDatabase raw) => Reader([primary], role, out raw);

    private static InstanceInventoryReader Reader(ScriptedPrimary[] primaries, RecordSide role, out IDatabase raw, InstanceKeyRegistration? registration = null, int hashCap = 0, int pageSize = InstanceInventoryReader.DefaultPageSize, IDatabase? source = null)
    {
        source ??= Substitute.For<IDatabase>();
        var sourceMux = Substitute.For<IConnectionMultiplexer>();
        source.Multiplexer.Returns(sourceMux);
        source.Database.Returns(0);
        raw = Substitute.For<IDatabase>();
        raw.Database.Returns(0);
        sourceMux.GetDatabase(0).Returns(raw);
        var destination = Substitute.For<IDatabase>();
        destination.Multiplexer.Returns(Substitute.For<IConnectionMultiplexer>());
        var views = MoveViews.Create(source, destination, string.Empty);
        var names = new MoveKeyNames(string.Empty, Library, cluster: false);
        var side = new InstanceSide(views, role, names, new SideCapabilities([], ScanMode.PerShard, false, [], []), [Library]);
        var topology = new ScriptedTopology(primaries);
        var time = new ManualTimeProvider();
        var scanner = new MasterScanner(() => primaries.Select(primary => primary.Server), topology, 0, string.Empty, time, TimeSpan.Zero, attempts: 1);
        return new InstanceInventoryReader(scanner, side, raw, registration ?? new InstanceKeyRegistration((_, _) => null), time, dependencyServers: () => [], hashCap: hashCap, pageSize: pageSize);
    }
}
