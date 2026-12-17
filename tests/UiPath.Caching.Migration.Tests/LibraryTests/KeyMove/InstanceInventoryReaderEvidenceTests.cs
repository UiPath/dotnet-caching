using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed class InstanceInventoryReaderEvidenceTests
{
    private const string Library = "lib:";
    private const long Budget = InstanceForeignSourceKeyListing.DefaultForeignSourceKeyListingMaxBytes;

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

    [Fact]
    public async Task A_module_header_without_modules_passes_the_native_type_check()
    {
        var primary = new ScriptedPrimary(First) { Info = Sections(modules: "# Modules\r\n") };

        var inventory = await ReadAsync(primary);

        inventory.Movable.Should().Be(0);
    }

    [Theory]
    [InlineData("server")]
    [InlineData("command")]
    [InlineData("timeout")]
    public async Task A_server_that_cannot_answer_the_modules_section_is_checked_with_an_empty_module_list(string failure)
    {
        Exception error = failure switch
        {
            "server" => new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR unknown section"),
            "command" => new RedisCommandException("INFO modules is refused"),
            _ => new TimeoutException("no INFO"),
        };
        var primary = new ScriptedPrimary(First) { Info = Sections(modules: error) };

        var inventory = await ReadAsync(primary);

        inventory.Movable.Should().Be(0);
    }

    [Theory]
    [InlineData("listed")]
    [InlineData("info_timeout")]
    [InlineData("list_refused")]
    [InlineData("list_timeout")]
    [InlineData("auth")]
    public async Task A_module_state_that_cannot_be_verified_refuses_the_inventory(string scenario)
    {
        var primary = new ScriptedPrimary(First)
        {
            Info = Sections(modules: scenario switch
            {
                "listed" => "# Modules\r\nmodule:name=search,ver=20000\r\n",
                "info_timeout" => new TimeoutException("no INFO"),
                "auth" => new RedisServerException(RedisErrorKind.None, CommandFlags.None, "WRONGPASS invalid username-password pair"),
                _ => new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR unknown section"),
            }),
            Modules = () => scenario switch
            {
                "list_refused" or "auth" => throw new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR unknown command 'MODULE'"),
                "list_timeout" or "info_timeout" => throw new TimeoutException("no MODULE LIST"),
                _ => [RedisResult.Create((RedisValue)"search")],
            },
        };

        var read = () => ReadAsync(primary);

        await read.Should().ThrowAsync<InstanceEvidenceException>().WithMessage("inventory_native_types_unverified");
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
    public async Task A_raw_peer_state_is_read_from_the_physical_state_key()
    {
        var reader = Reader(new ScriptedPrimary(First), RecordSide.Src, out var raw);
        raw.HashGetAllAsync($"{Library}mg:{{g}}:state", CommandFlags.DemandMaster)
            .Returns([new HashEntry("ep", "4"), new HashEntry("id", "mover"), new HashEntry("st", "S3")]);

        var state = await reader.ReadRawStateAsync("g", Ct);

        state.Should().NotBeNull();
        state!.Ep.Should().Be(4);
        state.State.Should().Be("S3");
    }

    [Fact]
    public async Task A_raw_peer_state_without_an_identity_is_unreadable_evidence_not_a_raw_exception()
    {
        var reader = Reader(new ScriptedPrimary(First), RecordSide.Src, out var raw);
        raw.HashGetAllAsync(Arg.Any<RedisKey>(), CommandFlags.DemandMaster).Returns([new HashEntry("st", "S3")]);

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

    private static InstanceInventoryReader Reader(ScriptedPrimary[] primaries, RecordSide role, out IDatabase raw, InstanceKeyRegistration? registration = null, int hashCap = 0, int pageSize = InstanceInventoryReader.DefaultPageSize)
    {
        var source = Substitute.For<IDatabase>();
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
