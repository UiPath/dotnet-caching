using System.Net;
using System.Text;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// An instance move on a shared server reads only the keys under each side's connector prefix; every other key is another application's.
public sealed class InstanceInventoryScopeTests
{
    private const string Library = "lib:";
    private const string AppPrefix = "app:";
    private const string Lock = "lib:s:redisstreamhealthmaintainer:lock2";
    private const string Group = "g";
    private const long Budget = InstanceForeignSourceKeyListing.DefaultForeignSourceKeyListingMaxBytes;

    private static readonly EndPoint First = new IPEndPoint(IPAddress.Parse("10.0.0.1"), 6379);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_shared_server_passes_with_no_pinned_count_or_digest_when_its_other_keys_lie_outside_the_prefix(bool source)
    {
        var primary = Shared(OtherApplications(200));

        var inventory = await ReadAsync(primary, source ? RecordSide.Src : RecordSide.Dst);

        inventory.Movable.Should().Be(1);
        inventory.Invalid.Should().Be(0);
        inventory.ForeignSourceKeys.Should().BeEmpty();
        new InstanceMoveGateSettings().MatchesForeignSourceKeys(inventory).Should().BeTrue();
        inventory.RedisTypes.Values.Sum().Should().Be(3, "a key of another application is not read, so not even its type is");
        primary.ScanPatterns.Should().Contain(AppPrefix + "*").And.NotContain("*");
    }

    [Fact]
    public async Task The_destination_is_empty_when_it_holds_only_another_applications_keys_and_the_streams_the_move_receives()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = OtherApplications(50);
        primary.Databases[0][AppPrefix + "lib:st:t1"] = "stream";

        var inventory = await ReadAsync(primary, RecordSide.Dst, receiving: new HashSet<string> { "lib:st:t1" });

        inventory.ForeignSourceKeys.Should().BeEmpty();
        InstanceMoveGates.DestinationNotEmpty(inventory, Group, allowStreams: true).Should().BeNull();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_destination_is_empty_when_it_holds_only_durability_probe_keys(bool cluster)
    {
        var names = new MoveKeyNames(string.Empty, Library, cluster);
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new()
        {
            [names.DurabilityProbe(Group, 5000)] = "string",
            [names.DurabilityProbe("other", 12000)] = "string",
            [names.DurabilityProbe("tokens", 1)] = "string",
        };

        var inventory = await ReadAsync(primary, RecordSide.Dst, connectorPrefix: string.Empty);

        InstanceMoveGates.DestinationNotEmpty(inventory, Group, allowStreams: false).Should().BeNull();
    }

    [Theory]
    [InlineData("lib:mg:durable:g", "hash")]
    [InlineData("lib:mg:durable:g=x", "string")]
    [InlineData("lib:mg:durable:", "string")]
    [InlineData("lib:mg:{not-a-slot-tag}:durable:g", "string")]
    public async Task A_key_that_only_resembles_a_durability_probe_key_still_counts(string name, string type)
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [name] = type };

        var inventory = await ReadAsync(primary, RecordSide.Dst, connectorPrefix: string.Empty);

        InstanceMoveGates.DestinationNotEmpty(inventory, Group, allowStreams: false).Should().NotBeNull();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_witness_checkpoint_of_the_group_counts_unless_the_step_that_writes_it_already_commits(bool cluster)
    {
        var names = new MoveKeyNames(string.Empty, Library, cluster);
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new()
        {
            [names.WitnessShardKey(Group, 5000, "checkpoint").ToString()] = "set",
            [names.WitnessShardKey(Group, 5000, "checkpoint-peer-dst").ToString()] = "set",
            [names.WitnessShardKey(Group, 5000, "checkpoint-retired-dst").ToString()] = "set",
        };

        var inventory = await ReadAsync(primary, RecordSide.Dst, connectorPrefix: string.Empty);

        InstanceMoveGates.DestinationNotEmpty(inventory, Group, allowStreams: false)!.Reason.Should().Be("standard_keys:3");
        InstanceMoveGates.DestinationNotEmpty(inventory, Group, allowStreams: false, allowCheckpoint: true).Should().BeNull();
        InstanceMoveGates.DestinationNotEmpty(inventory, "other", allowStreams: false, allowCheckpoint: true)!.Reason.Should().Be("standard_keys:3", "the checkpoint is another group's");
    }

    [Theory]
    [InlineData("state", "hash")]
    [InlineData("state:enrollment", "hash")]
    [InlineData("dry", "hash")]
    [InlineData("allowed", "hash")]
    [InlineData("lead", "string")]
    public async Task A_control_record_tagged_with_another_registered_group_is_left_out(string record, string type)
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [$"lib:mg:{{other}}:{record}"] = type };

        var inventory = await ReadAsync(primary, RecordSide.Dst, connectorPrefix: string.Empty);

        InstanceMoveGates.DestinationNotEmpty(inventory, Group, allowStreams: false, otherGroups: ["other"]).Should().BeNull();
        InstanceMoveGates.DestinationNotEmpty(inventory, Group, allowStreams: false, otherGroups: ["another"])!.Reason.Should().Be("standard_keys:1", "the group is not registered");
    }

    [Theory]
    [InlineData("unknown", "hash")]
    [InlineData("prog", "hash")]
    [InlineData("dry:rev", "hash")]
    [InlineData("lead", "hash")]
    [InlineData("state:enrollment", "string")]
    [InlineData("dry", "string")]
    [InlineData("allowed", "set")]
    public async Task A_record_of_another_registered_group_with_an_unknown_name_or_the_wrong_type_still_counts(string record, string type)
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [$"lib:mg:{{other}}:{record}"] = type };

        var inventory = await ReadAsync(primary, RecordSide.Dst, connectorPrefix: string.Empty);

        InstanceMoveGates.DestinationNotEmpty(inventory, Group, allowStreams: false, otherGroups: ["other"])!.Reason.Should().Be("standard_keys:1");
    }

    [Theory]
    [InlineData("ctl:g2", null)]
    [InlineData("{slot}:ctl:g2", null)]
    [InlineData("{not-a-slot}:ctl:g2", "standard_keys:1")]
    [InlineData("{other}:ctl:g2", "standard_keys:1")]
    public async Task A_slot_control_of_another_registered_group_is_left_out_only_under_no_tag_or_the_tag_of_a_slot(string record, string? reason)
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { ["lib:mg:" + record.Replace("{slot}", "{" + SlotTags.For(5000) + "}", StringComparison.Ordinal)] = "hash" };

        var inventory = await ReadAsync(primary, RecordSide.Dst, connectorPrefix: string.Empty);

        (InstanceMoveGates.DestinationNotEmpty(inventory, Group, allowStreams: false, otherGroups: ["g2"])?.Reason).Should().Be(reason);
    }

    [Fact]
    public async Task A_unit_record_of_a_key_move_is_not_read_as_a_record_of_a_group_whose_name_holds_the_unit()
    {
        var names = new MoveKeyNames(string.Empty, Library, cluster: false);
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new()
        {
            [names.UnitLease("a", "b").ToString()] = "string",
            [names.UnitCursor("a", "b", "fwd", 1).ToString()] = "string",
            [names.UnitPass("a", "b", "fwd", 1).ToString()] = "hash",
            [names.UnitPace("a", "b", "fwd", 1).ToString()] = "hash",
        };

        var inventory = await ReadAsync(primary, RecordSide.Dst, connectorPrefix: string.Empty);

        InstanceMoveGates.DestinationNotEmpty(inventory, Group, allowStreams: false, otherGroups: ["a", "a:b"])!.Reason.Should().Be("standard_keys:4");
    }

    [Theory]
    [InlineData("state", "hash")]
    [InlineData("lead", "string")]
    [InlineData("later", "hash")]
    public async Task A_record_that_names_the_group_after_a_slot_tag_still_counts(string record, string type)
    {
        var tag = SlotTags.For(5000);
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [$"lib:mg:{{{tag}}}:{record}:g2"] = type };

        var inventory = await ReadAsync(primary, RecordSide.Dst, connectorPrefix: string.Empty);

        InstanceMoveGates.DestinationNotEmpty(inventory, Group, allowStreams: false, otherGroups: [tag, "g2"])!.Reason.Should().Be("standard_keys:1");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_evidence_of_another_registered_group_still_counts_also_when_its_slot_tag_reads_like_that_group(bool cluster)
    {
        const int slot = 5000;
        var names = new MoveKeyNames(string.Empty, Library, cluster);
        var other = cluster ? SlotTags.For(slot) : "other";
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new()
        {
            [names.Control(other, slot).ToString()] = "hash",
            [names.WitnessIndex(other, slot).ToString()] = "set",
            [names.WitnessShardKey(other, slot, "checkpoint").ToString()] = "set",
            [names.WitnessRecords(RecordSide.Dst, other, "lib:c:k").Effect.Tokens.ToString()] = "set",
        };

        var inventory = await ReadAsync(primary, RecordSide.Dst, connectorPrefix: string.Empty);

        InstanceMoveGates.DestinationNotEmpty(inventory, Group, allowStreams: false, otherGroups: [other])!.Reason.Should().Be("standard_keys:3", "only the slot control is left out");
    }

    [Theory]
    [InlineData("lib:mg:witness:index:g")]
    [InlineData("lib:mg:witness-key:tokens:g")]
    [InlineData("lib:mg:witness:checkpoint")]
    public async Task A_record_that_only_resembles_a_witness_checkpoint_always_counts(string name)
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [name] = "set" };

        var inventory = await ReadAsync(primary, RecordSide.Dst, connectorPrefix: string.Empty);

        InstanceMoveGates.DestinationNotEmpty(inventory, Group, allowStreams: false, allowCheckpoint: true).Should().NotBeNull();
    }

    [Theory]
    [InlineData("bad group", 1)]
    [InlineData("bad/group", 1)]
    [InlineData("g", 201)]
    public async Task A_durability_probe_shaped_key_with_an_invalid_group_name_still_counts(string group, int repeats)
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { ["lib:mg:durable:" + string.Concat(Enumerable.Repeat(group, repeats))] = "string" };

        var inventory = await ReadAsync(primary, RecordSide.Dst, connectorPrefix: string.Empty);

        InstanceMoveGates.DestinationNotEmpty(inventory, Group, allowStreams: false).Should().NotBeNull();
    }

    [Fact]
    public async Task A_stray_key_under_the_prefix_still_blocks_the_source_and_the_pinned_count_and_digest_still_accept_it()
    {
        var primary = Shared(OtherApplications(10));
        primary.Databases[0][AppPrefix + "stray"] = "string";

        var inventory = await ReadAsync(primary, RecordSide.Src);

        inventory.ForeignSourceKeys.Should().Equal(Convert.ToHexString("app:stray"u8));
        new InstanceMoveGateSettings().MatchesForeignSourceKeys(inventory).Should().BeFalse();
        new InstanceMoveGateSettings(1, inventory.ForeignSourceKeyListingSha256).MatchesForeignSourceKeys(inventory).Should().BeTrue();
    }

    [Fact]
    public async Task A_stray_key_under_the_prefix_makes_the_destination_not_empty()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = OtherApplications(10);
        primary.Databases[0][AppPrefix + "stray"] = "string";

        var inventory = await ReadAsync(primary, RecordSide.Dst);

        InstanceMoveGates.DestinationNotEmpty(inventory, Group, allowStreams: true).Should().NotBeNull();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_key_that_is_allowed_by_its_exact_name_blocks_nothing_but_the_others_under_the_prefix_do(bool source)
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new()
        {
            [AppPrefix + "lib:router:inventory"] = "string",
            [AppPrefix + "lib:router:gate"] = "hash",
            [AppPrefix + "other:router:inventory"] = "string",
            [AppPrefix + "stray"] = "string",
        };
        var role = source ? RecordSide.Src : RecordSide.Dst;

        var inventory = await ReadAsync(primary, role, allowed: ["lib:router:inventory", "other:router:inventory"]);

        inventory.Invalid.Should().Be(1, "the allowed name no cache claims is left out, and its neighbour that is not allowed still blocks");
        inventory.ForeignSourceKeys.Should().Equal(Convert.ToHexString("app:stray"u8));
        (await ReadAsync(primary, role)).Invalid.Should().Be(2, "with nothing allowed the same keys block");
        (await ReadAsync(primary, role, allowed: ["lib:router:*"])).Invalid.Should().Be(2, "an allowed key is exact, so a glob names no key");
    }

    [Fact]
    public async Task An_allowed_key_never_hides_a_key_that_a_library_class_claims()
    {
        var primary = Shared([]);

        var inventory = await ReadAsync(primary, RecordSide.Src, allowed: ["lib:a", "lib:st:t1", "lib:caching:nodes"]);

        inventory.Movable.Should().Be(1);
        inventory.Streams.Should().Be(1);
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.NodeList).Should().Be(1);
    }

    [Fact]
    public async Task The_streams_node_list_and_maintainer_keys_of_the_library_under_the_prefix_block_nothing()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new()
        {
            [AppPrefix + "lib:st:items"] = "stream",
            [AppPrefix + "lib:caching:nodes"] = "hash",
            [AppPrefix + Lock] = "string",
            [AppPrefix + Quarantine("lib:st:items")] = "hash",
        };
        primary.StringValues[AppPrefix + Lock] = "urn:imr-x|" + new string('a', 32);
        primary.OwnerMarkers[AppPrefix + Quarantine("lib:st:items")] = RedisStreamHealthMaintainer.OwnerValue;

        var inventory = await ReadAsync(primary, RecordSide.Src, registration: Registration(destination: false, marker: true));

        inventory.Invalid.Should().Be(0);
        inventory.ForeignSourceKeys.Should().BeEmpty();
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.Maintainer).Should().Be(2);
        inventory.Streams.Should().Be(1);
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.NodeList).Should().Be(1);
    }

    [Fact]
    public async Task A_quarantine_shaped_hash_without_the_owner_marker_under_the_prefix_still_blocks()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [AppPrefix + Quarantine("lib:st:items")] = "hash" };

        var inventory = await ReadAsync(primary, RecordSide.Src, registration: Registration(destination: false, marker: true));

        inventory.Invalid.Should().Be(1);
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.Maintainer).Should().Be(0);
    }

    [Fact]
    public async Task A_hash_tagged_connector_prefix_scopes_the_scan_to_it()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new()
        {
            ["{app}:lib:a"] = "string",
            ["{app}:stray"] = "string",
            ["{other}:lib:a"] = "string",
            ["{other}:stray"] = "string",
            ["app:stray"] = "string",
        };

        var inventory = await ReadAsync(primary, RecordSide.Dst, connectorPrefix: "{app}:");

        inventory.Movable.Should().Be(1);
        inventory.ForeignSourceKeys.Should().Equal(Convert.ToHexString("{app}:stray"u8));
        primary.ScanPatterns.Should().Equal("{app}:*");
    }

    [Fact]
    public async Task The_form_that_wraps_the_prefix_in_a_hash_tag_is_scoped_blocks_and_is_allowed_like_the_plain_one()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new()
        {
            ["app:lib:a"] = "string",
            ["{app:stray}"] = "string",
            ["{app:router:inventory}"] = "string",
            ["{other:stray}"] = "string",
            ["{apple}"] = "string",
        };

        var strict = await ReadAsync(primary, RecordSide.Dst);
        var allowed = await ReadAsync(primary, RecordSide.Dst, allowed: ["router:inventory"]);

        strict.ForeignSourceKeys.Should().BeEquivalentTo(Convert.ToHexString("{app:stray}"u8), Convert.ToHexString("{app:router:inventory}"u8));
        allowed.ForeignSourceKeys.Should().Equal(Convert.ToHexString("{app:stray}"u8));
        primary.ScanPatterns.Should().Contain([AppPrefix + "*", "{" + AppPrefix + "*"]);
    }

    [Fact]
    public async Task The_source_reads_the_move_state_records_under_its_prefix_only()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new()
        {
            [AppPrefix + Library + "mg:{g}:state"] = "hash",
            [Library + "mg:{h}:state"] = "hash",
        };

        var inventory = await ReadAsync(primary, RecordSide.Src);

        inventory.StateGroups.Should().Equal("g");
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.Control).Should().Be(1);
        inventory.ForeignSourceKeys.Should().BeEmpty("a record outside the prefix is another application's");
    }

    [Fact]
    public async Task The_destination_does_not_read_the_move_state_records_that_lie_outside_its_prefix()
    {
        var inventory = await ReadAsync(OutsideState(), RecordSide.Dst);

        inventory.StateGroups.Should().BeEmpty();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_side_with_no_connector_prefix_keeps_the_whole_instance_behaviour(bool source)
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { ["lib:a"] = "string", ["other:1"] = "string", ["other:2"] = "hash", ["other:3"] = "string", ["{other}:1"] = "set", ["{other}:2"] = "string" };
        var role = source ? RecordSide.Src : RecordSide.Dst;

        var inventory = await ReadAsync(primary, role, connectorPrefix: string.Empty);
        var allowed = await ReadAsync(primary, role, connectorPrefix: string.Empty, allowed: ["other:1", "other:2", "other:3", "{other}:1", "{other}:2"]);

        inventory.ForeignSourceKeys.Should().HaveCount(5, "the whole instance is read and every key outside the owned prefix is foreign");
        allowed.ForeignSourceKeys.Should().BeEmpty("with no prefix an allowed key is the whole key");
        primary.ScanPatterns.Should().OnlyContain(pattern => pattern == "*");
    }

    [Fact]
    public void An_allowed_key_that_is_empty_is_refused_by_the_settings()
    {
        new InstanceMoveGateSettings(AllowedSourceKeys: ["a:x"], AllowedDestinationKeys: ["b"]).ForeignSourceListingIsValid.Should().BeTrue();
        new InstanceMoveGateSettings(AllowedSourceKeys: ["a:x", " "]).ForeignSourceListingIsValid.Should().BeFalse();
        new InstanceMoveGateSettings(AllowedDestinationKeys: [string.Empty]).ForeignSourceListingIsValid.Should().BeFalse();
    }

    [Fact]
    public async Task An_allowed_key_never_hides_a_library_record_of_the_wrong_type_or_another_applications_claim()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new()
        {
            [AppPrefix + "lib:st:items"] = "string",
            [AppPrefix + "lib:mx:{other}"] = "hash",
            [AppPrefix + "lib:caching:nodes2"] = "hash",
        };

        var inventory = await ReadAsync(primary, RecordSide.Dst, allowed: ["lib:st:items", "lib:mx:{other}", "lib:caching:nodes2"], claimKey: "lib:mx:{mine}");

        inventory.Invalid.Should().Be(2, "a stream name holding a string and a claim of another move are library records, which no allowed key can hide");
    }

    [Fact]
    public async Task The_destination_inventory_counts_the_modes_as_library_keys()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new()
        {
            [AppPrefix + "lib:mx:{mine}:replicas:src"] = "string",
            [AppPrefix + "lib:mx:{mine}:replicas:dst"] = "string",
        };

        var inventory = await ReadAsync(primary, RecordSide.Dst, claimKey: "lib:mx:{mine}");

        inventory.Invalid.Should().Be(0);
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task The_mark_of_a_server_is_a_library_key_that_blocks_no_start(bool source, bool tagged)
    {
        var prefix = tagged ? "{app}:" : AppPrefix;
        var names = new MoveKeyNames(prefix, Library, cluster: tagged);
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [names.Mark.Prepend(prefix)] = "hash" };

        var inventory = await ReadAsync(primary, source ? RecordSide.Src : RecordSide.Dst, connectorPrefix: prefix, claimKey: source ? null : "lib:mx:{mine}");

        inventory.Invalid.Should().Be(0);
        inventory.ForeignSourceKeys.Should().BeEmpty();
        inventory.UnclaimedLeftovers.Count.Should().Be(0);
        inventory.Classes.Should().ContainSingle().Which.Should().Be(new KeyValuePair<InstanceKeyClass, long>(InstanceKeyClass.Claim, 1));
        InstanceMoveGates.DestinationNotEmpty(inventory, Group, allowStreams: false).Should().BeNull();
    }

    [Theory]
    [InlineData("lib:mg:mark", "string")]
    [InlineData("lib:mg:mark2", "hash")]
    [InlineData("lib:mg:{mark}:x", "hash")]
    public async Task A_key_that_only_resembles_the_mark_still_counts(string name, string type)
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [AppPrefix + name] = type };

        var inventory = await ReadAsync(primary, RecordSide.Dst, claimKey: "lib:mx:{mine}");

        InstanceMoveGates.DestinationNotEmpty(inventory, Group, allowStreams: false).Should().NotBeNull();
    }

    [Fact]
    public async Task An_allowed_key_is_compared_by_bytes_so_a_key_that_is_not_utf8_is_never_taken_for_it()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [(byte[])[.. System.Text.Encoding.UTF8.GetBytes(AppPrefix + "tmp:"), 0xFF]] = "string" };

        var inventory = await ReadAsync(primary, RecordSide.Dst, allowed: ["tmp:\uFFFD", "tmp:"]);

        inventory.ForeignSourceKeys.Should().HaveCount(1);
    }

    [Fact]
    public async Task A_started_moves_inventory_leaves_out_the_stored_keys_and_not_the_keys_this_nodes_settings_allow()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [AppPrefix + "keep-stored"] = "string", [AppPrefix + "keep-settings"] = "string" };
        var stored = InstanceAllowedKeys.FromEncoded(1, ("v1:" + Convert.ToHexString("app:keep-stored"u8), "v1:"));

        var inventory = await ReadAsync(primary, RecordSide.Src, allowed: ["keep-settings"], stored: stored);

        inventory.ForeignSourceKeys.Should().Equal(Convert.ToHexString("app:keep-settings"u8));
        (await ReadAsync(primary, RecordSide.Src, allowed: ["keep-settings"])).ForeignSourceKeys.Should().Equal(Convert.ToHexString("app:keep-stored"u8));
    }
    [Fact]
    public async Task The_hash_tagged_scan_reads_only_a_key_whose_tag_wraps_the_whole_key()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { ["{app:other}:data"] = "string", ["{app:stray}"] = "string", ["{app:x}y}"] = "string" };

        var inventory = await ReadAsync(primary, RecordSide.Dst);

        inventory.ForeignSourceKeys.Should().Equal(Convert.ToHexString("{app:stray}"u8));
    }

    [Fact]
    public async Task The_source_validates_the_move_records_under_its_prefix()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new()
        {
            [AppPrefix + "lib:mg:{bad group}:state"] = "hash",
            [AppPrefix + "lib:mg:{ok}:state"] = "hash",
            [AppPrefix + "lib:mg:{ok}:dry"] = "hash",
            [AppPrefix + "lib:mg:{ok}:allowed"] = "hash",
            [AppPrefix + "lib:mg:{odd}:state"] = "string",
        };

        var inventory = await ReadAsync(primary, RecordSide.Src);

        inventory.ForeignSourceKeys.Should().BeEmpty("the records of the move are its control records");
        inventory.Invalid.Should().Be(2, "a malformed group name and a state of the wrong type conflict with the move");
        inventory.StateGroups.Should().Equal("ok");
    }

    [Fact]
    public async Task A_name_a_cache_claims_is_never_unclaimed_whatever_type_is_stored_there()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [AppPrefix + "lib:c"] = "list" };
        var registration = new InstanceKeyRegistration((_, _) => null, CacheClaims: (key, type) => key == "lib:c" && type == RedisType.String);

        var inventory = await ReadAsync(primary, RecordSide.Dst, allowed: ["lib:c"], registration: registration);

        inventory.Invalid.Should().Be(1, "a list at the destination key of a string cache is a collision, which no allowed key may hide");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_populated_registered_set_under_a_suffix_layout_is_a_set_and_does_not_block_the_inventory(bool source)
    {
        var composer = KeyComposer.From(new KeyLayout('.', KeyPlacement.Suffix, "app.s"));
        string[] affixes = [".app.s", ".app.se"];
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [AppPrefix + "orders:1.app.s"] = "string", [AppPrefix + "queue:1.app.se"] = "set" };
        var sets = new[] { RegisteredTraitsTests.Cache("queue") with { Kind = KeyMoveKind.Set, InPlacePattern = "queue:*.app.se", StandardPattern = "n:queue:*.app.se" } };
        var role = source ? RecordSide.Src : RecordSide.Dst;
        static string? Owner(string key, RedisType type) => key.EndsWith(".app.s", StringComparison.Ordinal) && KeyInventory.KindOf(type) is not null ? "a" : null;

        var blocked = await ReadAsync(primary, role, registration: new InstanceKeyRegistration(Owner), composer: composer, affixes: affixes);
        var classified = await ReadAsync(primary, role, registration: new InstanceKeyRegistration(Owner, SetPatterns: InstanceMoveHost.SetPatternsOf(sets, composer)), composer: composer, affixes: affixes);

        blocked.Invalid.Should().Be(1, "without the set's patterns the set key counts as data of a type no cache owns");
        classified.Invalid.Should().Be(0);
        classified.Sets.Should().Be(1);
        classified.Movable.Should().Be(1);
    }

    [Fact]
    public async Task A_key_that_matches_a_set_scan_pattern_is_that_set_only_when_its_key_map_and_ownership_predicate_agree()
    {
        var composer = KeyComposer.From(new KeyLayout('.', KeyPlacement.Suffix, "app.s"));
        string[] affixes = [".app.s", ".app.se"];
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new()
        {
            [AppPrefix + "queue:1.app.se"] = "set",
            [AppPrefix + "queue:unparsed.app.se"] = "set",
            [AppPrefix + "queue:excluded.app.se"] = "set",
            [AppPrefix + "queue:3"] = "set",
        };
        var set = RegisteredTraitsTests.Cache("queue") with
        {
            Kind = KeyMoveKind.Set,
            InPlacePattern = "queue:*",
            StandardPattern = "n:queue:*",
            ParseInPlace = key => key.StartsWith("queue:", StringComparison.Ordinal) && !key.Contains("unparsed", StringComparison.Ordinal) ? key[6..] : null,
            OwnsInPlace = key => !key.Contains("excluded", StringComparison.Ordinal),
        };
        static string? Owner(string key, RedisType type) => key.EndsWith(".app.s", StringComparison.Ordinal) && KeyInventory.KindOf(type) is not null ? "a" : null;

        // The pattern alone, as before, takes all four for sets.
        var patternOnly = await ReadAsync(primary, RecordSide.Src, registration: new InstanceKeyRegistration(Owner, SetPatterns: InstanceMoveHost.SetPatternsOf([set], composer)), composer: composer, affixes: affixes);
        var confirmed = await ReadAsync(primary, RecordSide.Src, registration: new InstanceKeyRegistration(Owner, SetPatterns: InstanceMoveHost.SetPatternsOf([set], composer), SetOwned: key => InstanceKeyRegistration.OwnedBySet([set], key)), composer: composer, affixes: affixes);

        patternOnly.Sets.Should().Be(4);
        confirmed.Sets.Should().Be(2, "the real set key and the key outside the affixes that its parser maps are sets");
        confirmed.Invalid.Should().Be(2, "a name under the data's affix that the set's key map or ownership predicate refuses is no set, and no cache owns it");
        confirmed.ForeignSourceKeys.Should().BeEmpty();
    }

    [Fact]
    public async Task A_key_outside_the_prefix_layout_that_matches_a_set_scan_pattern_but_not_its_key_map_is_foreign()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [AppPrefix + "queue:ok"] = "set", [AppPrefix + "queue:other"] = "set" };
        var set = RegisteredTraitsTests.Cache("queue") with
        {
            Kind = KeyMoveKind.Set,
            InPlacePattern = "queue:*",
            StandardPattern = "n:queue:*",
            ParseInPlace = key => key == "queue:ok" ? "ok" : null,
        };
        var registration = new InstanceKeyRegistration((_, _) => null, SetPatterns: [set.InPlacePattern, set.StandardPattern], SetOwned: key => InstanceKeyRegistration.OwnedBySet([set], key));

        var inventory = await ReadAsync(primary, RecordSide.Src, registration: registration);

        inventory.Sets.Should().Be(1);
        inventory.ForeignSourceKeys.Should().Equal(Convert.ToHexString("app:queue:other"u8));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_lock_of_the_applications_maintainer_is_a_library_name_on_a_source_and_a_near_miss_is_foreign(bool destination)
    {
        var keys = RouterServiceCollectionExtensions.MaintainerKeysOf(new RedisCacheOptions(), new CacheOptions { KeyNamespace = "ns" }, scopeToNamespace: false);
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [AppPrefix + keys.LockKey] = "string", [AppPrefix + keys.LockKey.Replace("lock2", "lock3", StringComparison.Ordinal)] = "string" };
        primary.StringValues[AppPrefix + keys.LockKey] = "urn:imr-x|" + new string('a', 32);
        var registration = new InstanceKeyRegistration((_, _) => null, ApplicationMaintainer: keys);

        var inventory = await ReadAsync(primary, destination ? RecordSide.Dst : RecordSide.Src, registration: registration);

        keys.LockKey.Should().Be("ns:s:redisstreamhealthmaintainer:lock2");
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.ForeignSource).Should().Be(destination ? 2 : 1, "only a source takes the application's maintainer lock for a library name; the near miss never");
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.Maintainer).Should().Be(destination ? 0 : 1);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_quarantine_hash_of_the_applications_maintainer_is_a_library_name_on_a_source_and_blocks_no_start(bool destination)
    {
        var keys = RouterServiceCollectionExtensions.MaintainerKeysOf(new RedisCacheOptions(), new CacheOptions { KeyNamespace = "ns" }, scopeToNamespace: false, (prefix, stream) => (prefix + stream).StartsWith(AppPrefix + "ns:st:", StringComparison.Ordinal));
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new()
        {
            [AppPrefix + keys.QuarantineKeyOf("ns:st:router:items")] = "hash",
            [AppPrefix + keys.QuarantineKeyOf("ns:st:router:items").TrimEnd('$')] = "hash",
            [AppPrefix + keys.QuarantineKeyOf("other:st:items")] = "hash",
            [AppPrefix + keys.QuarantineKeyOf("ns:st:router:orders")] = "string",
        };
        var registration = new InstanceKeyRegistration((_, _) => null, ApplicationMaintainer: keys);

        var inventory = await ReadAsync(primary, destination ? RecordSide.Dst : RecordSide.Src, registration: registration);

        inventory.Classes.GetValueOrDefault(InstanceKeyClass.Maintainer).Should().Be(destination ? 0 : 1);
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.ForeignSource).Should().Be(destination ? 4 : 3, "a near miss, a stream the maintainer does not scan and a key that is no hash keep their class");
    }

    [Fact]
    public void An_allowance_may_name_a_quarantine_hash_of_the_applications_maintainer()
    {
        var keys = RouterServiceCollectionExtensions.MaintainerKeysOf(new RedisCacheOptions(), new CacheOptions { KeyNamespace = "ns" }, scopeToNamespace: false);
        var registration = new InstanceKeyRegistration((_, _) => null, ApplicationMaintainer: keys);

        registration.AllowedKeyRefusal(SideOf(RecordSide.Src, AppPrefix), keys.QuarantineKeyOf("ns:st:router:items")).Should().BeNull("settings that allowed the hash before it was recognized stay valid");
    }

    [Theory]
    [InlineData("string", "a node id")]
    [InlineData("string", null)]
    [InlineData("hash", null)]
    public async Task A_key_at_the_applications_maintainer_lock_name_that_holds_no_lease_keeps_its_classification_and_can_be_allowed(string type, string? value)
    {
        var keys = RouterServiceCollectionExtensions.MaintainerKeysOf(new RedisCacheOptions(), new CacheOptions { KeyNamespace = "ns" }, scopeToNamespace: false);
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [AppPrefix + keys.LockKey] = type };
        if (value is not null)
        {
            primary.StringValues[AppPrefix + keys.LockKey] = value;
        }

        var registration = new InstanceKeyRegistration((_, _) => null, ApplicationMaintainer: keys);

        var inventory = await ReadAsync(primary, RecordSide.Src, registration: registration);
        var allowed = await ReadAsync(primary, RecordSide.Src, registration: registration, allowed: [keys.LockKey]);

        inventory.Classes.GetValueOrDefault(InstanceKeyClass.Maintainer).Should().Be(0);
        inventory.Invalid.Should().Be(0, "another application's key is no conflict of the move because it has the name");
        inventory.ForeignSourceKeys.Should().Equal(Convert.ToHexString(Encoding.UTF8.GetBytes(AppPrefix + keys.LockKey)));
        allowed.ForeignSourceKeys.Should().BeEmpty("the allowed keys can name it");
        registration.AllowedKeyRefusal(SideOf(RecordSide.Src, AppPrefix), keys.LockKey).Should().BeNull("the name alone refuses no allowance");
    }

    [Fact]
    public void The_mover_and_canary_scan_skips_the_applications_maintainer_keys_on_a_source_and_keeps_a_key_a_cache_claims()
    {
        var keys = RouterServiceCollectionExtensions.MaintainerKeysOf(new RedisCacheOptions(), new CacheOptions { KeyNamespace = "ns" }, scopeToNamespace: false);
        var source = SideOf(RecordSide.Src, AppPrefix, applicationMaintainer: keys, affixes: ["ns:"]);
        var claiming = SideOf(RecordSide.Src, AppPrefix, applicationMaintainer: keys, affixes: ["ns:"], claimed: (key, _) => key == keys.LockKey);
        var plain = SideOf(RecordSide.Src, AppPrefix, affixes: ["ns:"]);
        var destination = SideOf(RecordSide.Dst, AppPrefix, applicationMaintainer: keys, affixes: ["ns:"]);

        source.TryGetOwnedLogicalKey(AppPrefix + keys.LockKey, out _).Should().BeFalse("a broad scan of the source never selects the lock");
        source.TryGetOwnedLogicalKey(AppPrefix + keys.QuarantineKeyOf("ns:st:items"), out _).Should().BeFalse("nor a quarantine hash");
        plain.TryGetOwnedLogicalKey(AppPrefix + keys.QuarantineKeyOf("ns:st:items"), out _).Should().BeTrue();
        destination.TryGetOwnedLogicalKey(AppPrefix + keys.QuarantineKeyOf("ns:st:items"), out _).Should().BeTrue();
        source.TryGetOwnedLogicalKey(AppPrefix + "ns:s:other", out _).Should().BeTrue();
        claiming.TryGetOwnedLogicalKey(AppPrefix + keys.LockKey, out _).Should().BeTrue("a cache that claims the name keeps it as data");
        plain.TryGetOwnedLogicalKey(AppPrefix + keys.LockKey, out _).Should().BeTrue();
        destination.TryGetOwnedLogicalKey(AppPrefix + keys.LockKey, out _).Should().BeTrue("only a source carries the application's lock");
    }

    [Fact]
    public async Task A_set_whose_key_map_throws_is_not_proved_to_own_the_key()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [AppPrefix + "queue:ok"] = "set", [AppPrefix + "queue:boom"] = "set" };
        var set = RegisteredTraitsTests.Cache("queue") with
        {
            Kind = KeyMoveKind.Set,
            InPlacePattern = "queue:*",
            StandardPattern = "n:queue:*",
            ParseInPlace = key => key == "queue:boom" ? throw new InvalidOperationException("no") : key == "queue:ok" ? "ok" : null,
        };

        InstanceKeyRegistration.OwnedBySet([set], "queue:boom").Should().BeFalse("a throw is no proof");
        InstanceKeyRegistration.ClaimedBySet([set], "queue:boom").Should().BeTrue("it still protects a cache's claim");
        var registration = new InstanceKeyRegistration(
            (_, _) => null,
            SetPatterns: [set.InPlacePattern, set.StandardPattern],
            SetOwned: key => InstanceKeyRegistration.OwnedBySet([set], key),
            SetUnreadable: key => InstanceKeyRegistration.UnreadableBySet([set], key));

        var inventory = await ReadAsync(primary, RecordSide.Src, registration: registration);

        inventory.Sets.Should().Be(1);
        inventory.Invalid.Should().Be(1, "the set drain fails on the same key, so the move must not start");
        inventory.ForeignSourceKeys.Should().BeEmpty("a foreign key the operator could approve would let the move start and fail at the close");
    }

    [Theory]
    [InlineData("queue:boom")]
    [InlineData("n:queue:boom")]
    public async Task A_set_on_the_destination_that_a_key_map_fails_on_refuses_the_start(string key)
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [AppPrefix + key] = "set" };
        var set = RegisteredTraitsTests.Cache("queue") with
        {
            Kind = KeyMoveKind.Set,
            InPlacePattern = "queue:*",
            StandardPattern = "n:queue:*",
            ParseInPlace = _ => throw new InvalidOperationException("no"),
            ParseStandard = _ => throw new InvalidOperationException("no"),
        };
        var registration = new InstanceKeyRegistration(
            (_, _) => null,
            SetPatterns: [set.InPlacePattern, set.StandardPattern],
            SetOwned: name => InstanceKeyRegistration.OwnedBySet([set], name),
            SetUnreadable: name => InstanceKeyRegistration.UnreadableBySet([set], name));

        var inventory = await ReadAsync(primary, RecordSide.Dst, registration: registration);

        InstanceMoveGates.DestinationNotEmpty(inventory, "g1", allowStreams: false).Should().NotBeNull();
    }

    [Fact]
    public async Task A_prefix_layout_registers_no_set_patterns_and_reads_its_sets_as_before()
    {
        var composer = KeyComposer.From(new KeyLayout(':', KeyPlacement.Prefix, "app:s"));
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [AppPrefix + "lib:a"] = "string", [AppPrefix + "lib:queue:1"] = "set", [AppPrefix + "app:se:queue:1"] = "set" };
        var sets = new[] { RegisteredTraitsTests.Cache("queue") with { Kind = KeyMoveKind.Set, InPlacePattern = "lib:queue:*", StandardPattern = "app:se:queue:*" } };
        var plain = new InstanceKeyRegistration((key, type) => key.StartsWith("lib:a", StringComparison.Ordinal) && KeyInventory.KindOf(type) is not null ? "a" : null);
        var placed = plain with { SetPatterns = InstanceMoveHost.SetPatternsOf(sets, composer) };

        InstanceMoveHost.SetPatternsOf(sets, composer).Should().BeNull();
        InstanceMoveHost.SetPatternsOf(sets, null).Should().BeNull();
        var before = await ReadAsync(primary, RecordSide.Src, registration: plain, composer: composer);
        var after = await ReadAsync(primary, RecordSide.Src, registration: placed, composer: composer);

        (after.Movable, after.Invalid, after.Sets, after.ForeignSourceKeys.Count).Should().Be((before.Movable, before.Invalid, before.Sets, before.ForeignSourceKeys.Count));
    }

    [Fact]
    public async Task An_enrollment_record_name_outside_the_prefix_is_not_read_on_the_source()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { ["lib:mg:{g}:state:enrollment"] = "hash" };

        var inventory = await ReadAsync(primary, RecordSide.Src);

        inventory.ForeignSourceKeys.Should().BeEmpty();
        inventory.Invalid.Should().Be(0);
    }

    [Fact]
    public async Task An_allowed_key_a_set_cache_takes_in_place_outside_the_library_prefix_still_blocks_while_the_same_name_with_no_such_cache_does_not()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [AppPrefix + "l:sets:k1"] = "set" };
        var claiming = new InstanceKeyRegistration((_, _) => null, CacheClaims: (key, _) => key.StartsWith("l:sets:", StringComparison.Ordinal));
        var scanning = new InstanceKeyRegistration((_, _) => null, CacheScanPatterns: ["l:sets:*"]);

        var plain = await ReadAsync(primary, RecordSide.Dst, allowed: ["l:sets:k1"]);
        var claimed = await ReadAsync(primary, RecordSide.Dst, allowed: ["l:sets:k1"], registration: claiming);
        var scanned = await ReadAsync(primary, RecordSide.Dst, allowed: ["l:sets:k1"], registration: scanning);

        plain.ForeignSourceKeys.Should().BeEmpty("no cache could own the name, so the operator may leave it out");
        claimed.ForeignSourceKeys.Should().Equal(Convert.ToHexString("app:l:sets:k1"u8));
        scanned.ForeignSourceKeys.Should().Equal(Convert.ToHexString("app:l:sets:k1"u8));
    }

    [Theory]
    [InlineData("l:sets:k1", "cache_pattern")]
    [InlineData("lib:c", "cache_claim")]
    [InlineData("lib:h", "cache_claim")]
    [InlineData("lib:s", "cache_claim")]
    [InlineData("lib:caching:nodes", "library_name")]
    [InlineData("lib:st:t1", "library_name")]
    [InlineData("lib:mg:{g}:state", "library_name")]
    [InlineData("lib:mx:{g}", "library_name")]
    [InlineData(Lock, "library_name")]
    [InlineData("router:inventory", null)]
    [InlineData("lib:router:inventory", null)]
    public void The_start_refuses_an_allowed_key_a_cache_could_own_or_scan_or_that_the_library_names(string key, string? refusal)
    {
        var registration = Registration(destination: false, marker: true) with
        {
            CacheScanPatterns = ["l:sets:*"],
            CacheClaims = (name, type) => (name == "lib:c" && type == RedisType.String) || (name == "lib:h" && type == RedisType.Hash) || (name == "lib:s" && type == RedisType.Set),
        };

        registration.AllowedKeyRefusal(SideOf(RecordSide.Src, AppPrefix), key).Should().Be(refusal);
    }

    [Theory]
    [InlineData("lib:st:t1", true, "library_name")]
    [InlineData("lib:st:t1", false, null)]
    [InlineData("lib:mg:{g}:state", false, "library_name")]
    [InlineData("lib:caching:nodes", false, "library_name")]
    public void With_no_stack_writing_streams_an_operator_may_allow_a_stream_of_the_namespace_by_its_exact_name(string key, bool streamsWritten, string? refusal)
    {
        var registration = Registration(destination: false, marker: true) with { StreamNamesOwned = () => streamsWritten };

        registration.AllowedKeyRefusal(SideOf(RecordSide.Src, AppPrefix), key).Should().Be(refusal);
    }

    [Theory]
    [InlineData(true, 1, 0)]
    [InlineData(false, 0, 0)]
    public async Task An_allowed_stream_of_the_namespace_is_counted_only_when_a_stack_writes_streams(bool streamsWritten, int streams, int invalid)
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [AppPrefix + "lib:st:t1"] = "stream" };
        var registration = Registration(destination: false, marker: true) with { StreamNamesOwned = () => streamsWritten };

        var inventory = await ReadAsync(primary, RecordSide.Src, allowed: ["lib:st:t1"], registration: registration);

        inventory.Streams.Should().Be(streams);
        inventory.Invalid.Should().Be(invalid);
        inventory.ForeignSourceKeys.Should().BeEmpty();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_key_under_an_allowed_prefix_is_left_out_only_when_it_is_foreign_or_a_name_no_cache_claims(bool stored)
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new()
        {
            [AppPrefix + "lib:units:1"] = "string",
            ["{" + AppPrefix + "lib:units:2}"] = "string",
            [AppPrefix + "lib:{units:3}"] = "hash",
            [AppPrefix + "other:units:4"] = "string",
            [AppPrefix + "lib:a:units:5"] = "string",
            [AppPrefix + "lib:st:units"] = "stream",
            [AppPrefix + "lib:unitsx"] = "string",
        };
        string[] prefixes = ["lib:units:", "lib:{units:", "other:units:", "lib:a:units:", "lib:st:"];
        var record = InstanceAllowedKeys.FromEncoded(1, InstanceAllowedKeys.Encode(new InstanceMoveGateSettings { AllowedKeyPrefixes = prefixes }, SideOf(RecordSide.Src, AppPrefix), SideOf(RecordSide.Dst, AppPrefix)));

        var inventory = stored ? await ReadAsync(primary, RecordSide.Src, stored: record) : await ReadAsync(primary, RecordSide.Src, prefixes: prefixes);

        inventory.Movable.Should().Be(1, "a key a cache owns counts under any prefix");
        inventory.Streams.Should().Be(1, "a stream of the library counts under any prefix");
        inventory.Invalid.Should().Be(1, "a key outside every prefix still counts");
        inventory.ForeignSourceKeys.Should().BeEmpty("the foreign key under a prefix is left out");
    }

    [Fact]
    public async Task A_started_moves_inventory_leaves_out_the_stored_prefixes_and_not_the_ones_this_nodes_settings_give()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [AppPrefix + "keep-stored:1"] = "string", [AppPrefix + "keep-settings:1"] = "string" };
        var record = InstanceAllowedKeys.FromEncoded(1, ("v2:|" + Convert.ToHexString("keep-stored:"u8), "v1:"));

        var inventory = await ReadAsync(primary, RecordSide.Src, prefixes: ["keep-settings:"], stored: record);

        inventory.ForeignSourceKeys.Should().Equal(Convert.ToHexString("app:keep-settings:1"u8));
    }

    [Theory]
    [InlineData("l:sets:", "cache_pattern")]
    [InlineData("l:", "cache_pattern")]
    [InlineData("l:sets:k1:", "cache_pattern")]
    [InlineData("lib:c", "cache_claim")]
    [InlineData("lib:caching:", "library_name")]
    [InlineData("lib:caching:nodes:x", "library_name")]
    [InlineData("lib:st:", "library_name")]
    [InlineData("lib:mg:", "library_name")]
    [InlineData("lib:mx:", "library_name")]
    [InlineData("mg:", "library_name")]
    [InlineData("lib:s:", "library_name")]
    [InlineData("lib:h:caching:", "library_name")]
    [InlineData("lib:", "library_name")]
    [InlineData("lib:units:", null)]
    [InlineData("lib:{units:", null)]
    [InlineData("router:", null)]
    public void The_start_refuses_a_prefix_whose_text_starts_or_is_started_by_a_cache_pattern_a_claim_or_a_library_name(string prefix, string? refusal)
    {
        var registration = Registration(destination: false, marker: true) with
        {
            CacheScanPatterns = ["l:sets:*"],
            CacheClaims = (name, type) => name == "lib:c" && type == RedisType.String,
        };

        registration.AllowedPrefixRefusal(SideOf(RecordSide.Src, AppPrefix), prefix).Should().Be(refusal);
    }

    internal static InstanceSide SideOf(RecordSide role, string connectorPrefix, IDatabase? raw = null, KeyComposer? composer = null, IReadOnlyList<string>? affixes = null, MaintainerKeys? applicationMaintainer = null, Func<string, RedisType, bool>? claimed = null)
    {
        var source = Substitute.For<IDatabase>();
        var sourceMux = Substitute.For<IConnectionMultiplexer>();
        source.Multiplexer.Returns(sourceMux);
        source.Database.Returns(0);
        if (raw is not null)
        {
            sourceMux.GetDatabase(0).Returns(raw);
        }

        var destination = Substitute.For<IDatabase>();
        destination.Multiplexer.Returns(Substitute.For<IConnectionMultiplexer>());
        var views = MoveViews.Create(source, destination, connectorPrefix, connectorPrefix);
        var names = new MoveKeyNames(connectorPrefix, Library, cluster: false);
        return new InstanceSide(
            views,
            role,
            names,
            new SideCapabilities([], ScanMode.PerShard, false, [], []),
            affixes ?? [Library],
            claimedByCache: claimed,
            composer: composer,
            applicationMaintainer: applicationMaintainer);
    }

    internal static Task<InstanceInventory> ReadAsync(
        ScriptedPrimary primary, RecordSide role, string connectorPrefix = AppPrefix, IReadOnlyList<string>? allowed = null, InstanceKeyRegistration? registration = null, IReadOnlySet<string>? receiving = null, string? claimKey = null, InstanceAllowedKeys? stored = null, IReadOnlyList<string>? prefixes = null, KeyComposer? composer = null, IReadOnlyList<string>? affixes = null)
    {
        var raw = Substitute.For<IDatabase>();
        raw.Database.Returns(0);
        var side = SideOf(role, connectorPrefix, raw, composer, affixes);
        var time = new ManualTimeProvider();
        var scanner = new MasterScanner(() => [primary.Server], new ScriptedTopology(primary), 0, string.Empty, time, TimeSpan.Zero, attempts: 1);
        registration ??= Registration(role == RecordSide.Dst);
        var reader = new InstanceInventoryReader(scanner, side, raw, registration, time, dependencyServers: () => [], destinationClaimKey: claimKey, receivingStreamKeys: receiving, allowedKeys: allowed, allowedPrefixes: InstanceAllowedKeys.PrefixesOf(prefixes));
        return stored is null ? reader.ReadAsync(Budget, Ct) : reader.ReadStoredAsync(Budget, stored, role, Ct);
    }

    private static string Quarantine(string stream) => "lib:h:caching:meta:stream$" + stream + "$";

    private static Dictionary<RedisKey, string> OtherApplications(int count)
    {
        var keys = new Dictionary<RedisKey, string> { ["lib:a"] = "string", ["{app}:x"] = "string" };
        for (var i = 0; i < count; i++)
        {
            keys[$"other:{i}"] = i % 3 == 0 ? "hash" : "string";
            keys[$"{{other}}:{i}"] = "set";
        }

        return keys;
    }

    // One owned data key, one stream and the node list under the prefix, with the other applications' keys beside them.
    private static ScriptedPrimary Shared(Dictionary<RedisKey, string> others)
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new(others)
        {
            [AppPrefix + "lib:a"] = "string",
            [AppPrefix + "lib:st:t1"] = "stream",
            [AppPrefix + "lib:caching:nodes"] = "hash",
        };
        return primary;
    }

    private static ScriptedPrimary OutsideState()
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { ["lib:mg:{g}:state"] = "hash", [AppPrefix + "lib:a"] = "string" };
        return primary;
    }

    private static InstanceKeyRegistration Registration(bool destination, bool marker = false)
    {
        var maintainer = new MaintainerKeys(Lock, Quarantine) { RequiresOwnerMarker = marker };
        return new InstanceKeyRegistration(
            (key, type) => key.StartsWith("lib:a", StringComparison.Ordinal) && KeyInventory.KindOf(type) is not null ? "a" : null,
            StreamPatterns: ["lib:st:*"],
            NodeListKey: "lib:caching:nodes",
            SourceMaintainer: destination ? null : maintainer,
            DestinationMaintainer: destination ? maintainer : null);
    }
}
